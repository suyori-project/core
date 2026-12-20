//! Search concurrently, merge identities, then check each source and analyst
//! once per batch. Arrival order must never decide provenance or score.
use super::super::helpers::{protocol_name, safe_label};
use super::super::metadata;
use super::batch;
use super::merge::{self, Release};
use super::{Candidates, Refs, ReleaseRoute};
use crate::registry::{PluginCallError, PluginRegistry};
use crate::state::CoreState;
use futures_util::{StreamExt, stream};
use std::collections::HashMap;
use suyori_config::RankingProfileConfig;
use suyori_contracts::suyori::common::v1::{CacheProgress, CacheState};
use suyori_contracts::suyori::plugin::v1::{
    AnalyzeCandidatesRequest, AvailabilityState, CandidateAvailability, CandidateSignal,
    CheckAvailabilityRequest, GetSourceCapabilitiesRequest, IndexerPluginServiceClient,
    ReleaseCandidate, ReleaseIntelligencePluginServiceClient, SearchByIdsRequest,
    SourceCapabilities, SourcePluginServiceClient,
};
use suyori_domain::playback::{CandidateAvailabilityState, CandidateInput, IntelSignal};

const FAN_OUT: usize = 8;

pub(in crate::api::playback) async fn remote(
    state: &CoreState,
    refs: &Refs,
    ranking: &RankingProfileConfig,
    prewarm: bool,
) -> Candidates {
    let mut results = Candidates::default();
    if !ranking.allowed_protocols.is_empty()
        && ranking
            .allowed_protocols
            .iter()
            .all(|p| p == "storage_path")
    {
        return results;
    }

    let plugins = &state.plugins;
    let mut searches = stream::iter(plugins.by_category("indexer"))
        .map(|plugin| async move {
            let pid = &plugin.config.id;
            let timeout = ranking
                .indexer_budgets
                .get(pid)
                .map(|budget| budget.timeout_ms);
            let found = plugins
                .search_guarded(pid, timeout, |cfg| async move {
                    let http = PluginRegistry::http_client_for(&cfg)?;
                    let client = IndexerPluginServiceClient::new(http, cfg);
                    let resp = client
                        .search_by_ids(SearchByIdsRequest {
                            media: Some(refs.indexer.clone()).into(),
                            search_title: refs.search_title.clone(),
                            episode: refs.episode.clone().into(),
                            include_season_packs: true,
                            max_results: 50,
                            ..Default::default()
                        })
                        .await
                        .map_err(|_| "indexer search failed".to_string())?;
                    Ok(resp.into_view().to_owned_message().candidates)
                })
                .await;
            (pid.clone(), found)
        })
        .buffer_unordered(FAN_OUT)
        .collect::<Vec<_>>()
        .await;
    searches.sort_by(|a, b| a.0.cmp(&b.0));
    let mut found = Vec::new();
    for (id, items) in searches {
        match items {
            Ok(items) => found.push((id, items)),
            Err(_) => results.reject("indexer_search", &id, "indexer unavailable"),
        }
    }
    let mut releases = merge::merge(found, ranking, &mut results);
    for release in &mut releases {
        release
            .parsed
            .estimate(release.candidate.size_bytes, refs.sizing);
        metadata::publish(&mut release.candidate, &release.parsed);
    }
    if releases.is_empty() {
        return results;
    }
    let candidates = merge::availability(&releases);
    let budget = batch::budget(refs);
    let mut offset = 0;
    while offset < candidates.len() {
        let count = batch::count(&candidates[offset..], budget);
        if count == 0 {
            results.reject(
                "guardrail",
                &releases[offset].option("indexer"),
                "candidate exceeds plugin request limit",
            );
            offset += 1;
            continue;
        }
        let end = offset + count;
        observe(
            plugins,
            refs,
            &candidates[offset..end],
            &releases[offset..end],
            prewarm,
            &mut results,
        )
        .await;
        offset = end;
    }
    results
}

async fn observe(
    plugins: &PluginRegistry,
    refs: &Refs,
    input: &[ReleaseCandidate],
    releases: &[Release],
    prewarm: bool,
    results: &mut Candidates,
) {
    let sources = stream::iter(plugins.by_category("source"))
        .map(|plugin| async move {
            let id = &plugin.config.id;
            let result = check(plugins, id, refs, input, prewarm).await;
            (id.clone(), result)
        })
        .buffer_unordered(FAN_OUT)
        .collect::<Vec<_>>();
    let analysts = stream::iter(plugins.by_category("release_intelligence"))
        .map(|plugin| async move {
            let id = &plugin.config.id;
            let result = plugins
                .execute_guarded(id, |cfg| async move {
                    let http = PluginRegistry::http_client_for(&cfg)?;
                    let client = ReleaseIntelligencePluginServiceClient::new(http, cfg);
                    let resp = client
                        .analyze_candidates(AnalyzeCandidatesRequest {
                            media: Some(refs.media.clone()).into(),
                            episode: refs.episode.clone().into(),
                            candidates: batch::analysis(input),
                            ..Default::default()
                        })
                        .await
                        .map_err(|_| "release intelligence failed".to_string())?;
                    Ok(resp.into_view().to_owned_message().signals)
                })
                .await;
            (id.clone(), result)
        })
        .buffer_unordered(FAN_OUT)
        .collect::<Vec<_>>();
    let (mut checked, mut analyzed) = tokio::join!(sources, analysts);
    checked.sort_by(|a, b| a.0.cmp(&b.0));
    analyzed.sort_by(|a, b| a.0.cmp(&b.0));

    let mut signals: HashMap<String, Vec<CandidateSignal>> = HashMap::new();
    for (id, response) in analyzed {
        match response {
            Ok(items) => {
                for signal in items {
                    signals
                        .entry(signal.candidate_id.clone())
                        .or_default()
                        .push(signal);
                }
            }
            Err(_) => results.reject(
                "release_intelligence",
                &id,
                "intelligence plugin unavailable",
            ),
        }
    }
    for (source, response) in checked {
        let Ok((availability, acquire, capabilities)) = response else {
            results.reject(
                "check_availability",
                &source,
                "source availability unavailable",
            );
            continue;
        };
        if acquire {
            results.acquisition_sources.insert(source.clone());
        }
        let mut by_id: HashMap<String, CandidateAvailability> = HashMap::new();
        for mut item in availability {
            if by_id.contains_key(&item.candidate_id) {
                // Conflicting rows cannot identify a unique selected file.
                item.matched_file_names.clear();
            }
            by_id.insert(item.candidate_id.clone(), item);
        }
        for (candidate, release) in input.iter().zip(releases) {
            let Some(item) = by_id.remove(&candidate.candidate_id) else {
                continue;
            };
            let state = match item.state.as_known() {
                Some(AvailabilityState::AVAILABILITY_STATE_INSTANT_CACHED) => {
                    CandidateAvailabilityState::InstantCached
                }
                Some(AvailabilityState::AVAILABILITY_STATE_ON_DEMAND_STREAMABLE) => {
                    CandidateAvailabilityState::OnDemandStreamable
                }
                Some(AvailabilityState::AVAILABILITY_STATE_UNCACHED_DOWNLOAD_REQUIRED)
                    if !prewarm || acquire =>
                {
                    CandidateAvailabilityState::UncachedDownloadRequired
                }
                _ => CandidateAvailabilityState::Unavailable,
            };
            if state == CandidateAvailabilityState::UncachedDownloadRequired
                && capabilities
                    .as_ref()
                    .is_some_and(|caps| super::super::source::can_acquire(caps, candidate))
            {
                results.async_options.insert(release.option(&source));
            }
            let hints = signals
                .get(&candidate.candidate_id)
                .map(Vec::as_slice)
                .unwrap_or_default();
            results.add(&source, release, state, hints, item);
        }
    }
}

async fn check(
    plugins: &PluginRegistry,
    source: &str,
    refs: &Refs,
    batch: &[ReleaseCandidate],
    prewarm: bool,
) -> Result<(Vec<CandidateAvailability>, bool, Option<SourceCapabilities>), PluginCallError> {
    plugins
        .execute_guarded(source, |cfg| async move {
            let http = PluginRegistry::http_client_for(&cfg)?;
            let client = SourcePluginServiceClient::new(http, cfg);
            let mut candidates = batch.to_vec();
            let mut acquire = false;
            if prewarm {
                let caps = client
                    .get_source_capabilities(GetSourceCapabilitiesRequest::default())
                    .await
                    .map_err(|_| "source capability query failed".to_owned())?
                    .into_view()
                    .to_owned_message()
                    .capabilities;
                if !caps.supports_prewarm {
                    return Ok((Vec::new(), false, None));
                }
                acquire = caps.supports_uncached_acquisition;
                candidates.retain(|c| caps.supported_protocols.contains(&c.protocol));
                if candidates.is_empty() {
                    return Ok((Vec::new(), false, None));
                }
            }
            let resp = client
                .check_availability(CheckAvailabilityRequest {
                    candidates,
                    episode: refs.episode.clone().into(),
                    ..Default::default()
                })
                .await
                .map_err(|_| "source availability failed".to_string())?;
            let items = resp.into_view().to_owned_message().items;
            let caps = if !prewarm
                && items.iter().any(|item| {
                    item.state.as_known()
                        == Some(AvailabilityState::AVAILABILITY_STATE_UNCACHED_DOWNLOAD_REQUIRED)
                }) {
                // A failed capability lookup cannot authorize acquisition or
                // hide the source's other, immediately playable results.
                client
                    .get_source_capabilities(GetSourceCapabilitiesRequest::default())
                    .await
                    .ok()
                    .and_then(|r| r.into_view().to_owned_message().capabilities.into_option())
            } else {
                None
            };
            Ok((items, acquire, caps))
        })
        .await
}

impl Candidates {
    fn add(
        &mut self,
        source: &str,
        release: &Release,
        availability: CandidateAvailabilityState,
        signals: &[CandidateSignal],
        observation: CandidateAvailability,
    ) {
        let key = release.option(source);
        let candidate = &release.candidate;
        self.inputs.push(CandidateInput {
            candidate_id: key.clone(),
            title: safe_label(&candidate.title),
            parsed: Some(release.parsed.clone()),
            protocol: protocol_name(candidate.protocol).into(),
            size_bytes: candidate.size_bytes,
            availability,
            source_plugin_id: source.to_owned(),
        });
        for signal in signals {
            self.signals.push(IntelSignal {
                pack_id: signal.metadata.get("pack_id").cloned(),
                candidate_id: key.clone(),
                signal_key: signal.signal_key.clone(),
                score_delta_hint: signal.score_delta_hint,
                badges: signal
                    .badges
                    .iter()
                    .map(|b| safe_label(b))
                    .filter(|b| !b.is_empty())
                    .collect(),
            });
        }
        let matched_file = super::super::enrichment::matched_file(&observation);
        if let Some(hint) = observation
            .cache_progress
            .into_option()
            .filter(valid_progress)
        {
            self.progress.insert(key.clone(), hint);
        }
        self.releases.insert(
            key,
            ReleaseRoute {
                source: source.to_owned(),
                indexer: release.indexer.clone(),
                matched_file,
                candidate: candidate.clone(),
            },
        );
    }
}

pub(in crate::api::playback) fn valid_progress(progress: &CacheProgress) -> bool {
    if progress.progress_percent.is_some_and(|p| p > 100) {
        return false;
    }
    match progress.state.as_known() {
        Some(CacheState::CACHE_STATE_QUEUED | CacheState::CACHE_STATE_CACHING) => {
            progress.retry_after_seconds > 0
        }
        Some(CacheState::CACHE_STATE_READY | CacheState::CACHE_STATE_FAILED) => {
            progress.retry_after_seconds == 0
        }
        _ => false,
    }
}
