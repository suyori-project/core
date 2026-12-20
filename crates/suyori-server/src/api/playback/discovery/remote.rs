//! Indexers use separate identifier namespaces. Keep availability and intelligence
//! comparisons within one indexer, then rank all eligible source pairs together.

use super::super::helpers::{option_id, protocol_name, safe_label};
use super::{Candidates, Refs, ReleaseRoute, allows};
use crate::registry::PluginRegistry;
use crate::state::CoreState;
use std::collections::{HashMap, HashSet};
use suyori_config::RankingProfileConfig;
use suyori_contracts::buffa::MessageField;
use suyori_contracts::suyori::plugin::v1::{
    AnalyzeCandidatesRequest, AvailabilityState, CheckAvailabilityRequest,
    GetSourceCapabilitiesRequest, IndexerPluginServiceClient, ReleaseCandidate,
    ReleaseIntelligencePluginServiceClient, SearchByIdsRequest, SourcePluginServiceClient,
};
use suyori_domain::playback::{CandidateAvailabilityState, CandidateInput, IntelSignal};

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
    for indexer in state.plugins.by_category("indexer") {
        let pid = indexer.config.id.clone();
        let media_ref = refs.indexer.clone();
        let ep_clone = refs.episode.clone();
        if let Ok(mut found) = state
            .plugins
            .execute_guarded(&pid, |cfg| async move {
                let http = PluginRegistry::http_client_for(&cfg)?;
                let client = IndexerPluginServiceClient::new(http, cfg);
                let resp = client
                    .search_by_ids(SearchByIdsRequest {
                        media: MessageField::some(media_ref),
                        search_title: refs.search_title.clone(),
                        episode: ep_clone.map(MessageField::some).unwrap_or_default(),
                        include_season_packs: true,
                        max_results: 50,
                        ..Default::default()
                    })
                    .await
                    .map_err(|_| "indexer search failed".to_string())?;
                Ok(resp.into_view().to_owned_message().candidates)
            })
            .await
        {
            let mut seen = HashSet::new();
            found.retain(|c| {
                let eligible = !c.candidate_id.trim().is_empty()
                    && allows(ranking, protocol_name(c.protocol))
                    && ranking
                        .max_size_bytes
                        .is_none_or(|limit| c.size_bytes > 0 && c.size_bytes <= limit)
                    && seen.insert(c.candidate_id.clone());
                if !eligible {
                    results.reject(
                        "guardrail",
                        &option_id("indexer", &pid, &c.candidate_id),
                        "protocol, size or candidate identity rejected",
                    );
                }
                eligible
            });
            if !found.is_empty() {
                add_releases(state, refs, &pid, found, prewarm, &mut results).await;
            }
        } else {
            results.reject("indexer_search", &pid, "indexer unavailable");
        }
    }
    results
}

async fn add_releases(
    state: &CoreState,
    refs: &Refs,
    indexer: &str,
    indexed_candidates: Vec<ReleaseCandidate>,
    prewarm: bool,
    results: &mut Candidates,
) {
    let mut release_candidates = HashMap::new();
    for source_plugin in state.plugins.by_category("source") {
        let spid = source_plugin.config.id.clone();
        let mut cands_clone = for_analysis(&indexed_candidates);
        let ep_clone = refs.episode.clone();
        if let Ok((avails, acquire)) = state
            .plugins
            .execute_guarded(&spid, |cfg| async move {
                let http = PluginRegistry::http_client_for(&cfg)?;
                let client = SourcePluginServiceClient::new(http, cfg);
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
                        return Ok((Vec::new(), false));
                    }
                    acquire = caps.supports_uncached_acquisition;
                    cands_clone.retain(|c| caps.supported_protocols.contains(&c.protocol));
                    if cands_clone.is_empty() {
                        return Ok((Vec::new(), false));
                    }
                }
                let allowed: HashSet<_> =
                    cands_clone.iter().map(|c| c.candidate_id.clone()).collect();
                let resp = client
                    .check_availability(CheckAvailabilityRequest {
                        candidates: cands_clone,
                        episode: ep_clone.map(MessageField::some).unwrap_or_default(),
                        ..Default::default()
                    })
                    .await
                    .map_err(|_| "source availability failed".to_string())?;
                let mut items = resp.into_view().to_owned_message().items;
                items.retain(|item| allowed.contains(&item.candidate_id));
                Ok((items, acquire))
            })
            .await
        {
            if acquire {
                results.acquisition_sources.insert(spid.clone());
            }
            let avail_map: HashMap<String, AvailabilityState> = avails
                .into_iter()
                .map(|a| {
                    (
                        a.candidate_id,
                        a.state
                            .as_known()
                            .unwrap_or(AvailabilityState::AVAILABILITY_STATE_UNAVAILABLE),
                    )
                })
                .collect();
            for cand in &indexed_candidates {
                let state_enum = avail_map
                    .get(&cand.candidate_id)
                    .copied()
                    .unwrap_or(AvailabilityState::AVAILABILITY_STATE_UNAVAILABLE);
                let mapped_avail = match state_enum {
                    AvailabilityState::AVAILABILITY_STATE_INSTANT_CACHED => {
                        CandidateAvailabilityState::InstantCached
                    }
                    AvailabilityState::AVAILABILITY_STATE_ON_DEMAND_STREAMABLE => {
                        CandidateAvailabilityState::OnDemandStreamable
                    }
                    AvailabilityState::AVAILABILITY_STATE_UNCACHED_DOWNLOAD_REQUIRED
                        if !prewarm || acquire =>
                    {
                        CandidateAvailabilityState::UncachedDownloadRequired
                    }
                    _ => CandidateAvailabilityState::Unavailable,
                };
                let key = option_id(&format!("source:{indexer}"), &spid, &cand.candidate_id);
                results.inputs.push(CandidateInput {
                    candidate_id: key.clone(),
                    title: safe_label(&cand.title),
                    protocol: protocol_name(cand.protocol).into(),
                    size_bytes: cand.size_bytes,
                    availability: mapped_avail,
                    source_plugin_id: spid.clone(),
                });
                release_candidates.insert(
                    key,
                    ReleaseRoute {
                        source: spid.clone(),
                        indexer: indexer.to_owned(),
                        candidate: cand.clone(),
                    },
                );
            }
        } else {
            results.reject(
                "check_availability",
                &spid,
                "source availability unavailable",
            );
        }
    }

    // Intelligence signals refer to IDs within this indexer only.
    for intel in state.plugins.by_category("release_intelligence") {
        let ipid = intel.config.id.clone();
        let cands_clone = for_analysis(&indexed_candidates);
        let media_ref = refs.media.clone();
        let ep_clone = refs.episode.clone();
        if let Ok(sigs) = state
            .plugins
            .execute_guarded(&ipid, |cfg| async move {
                let http = PluginRegistry::http_client_for(&cfg)?;
                let client = ReleaseIntelligencePluginServiceClient::new(http, cfg);
                let resp = client
                    .analyze_candidates(AnalyzeCandidatesRequest {
                        media: MessageField::some(media_ref),
                        episode: ep_clone.map(MessageField::some).unwrap_or_default(),
                        candidates: cands_clone,
                        ..Default::default()
                    })
                    .await
                    .map_err(|_| "release intelligence failed".to_string())?;
                Ok(resp.into_view().to_owned_message().signals)
            })
            .await
        {
            for s in sigs {
                for (key, route) in &release_candidates {
                    if route.candidate.candidate_id == s.candidate_id {
                        results.signals.push(IntelSignal {
                            pack_id: s.metadata.get("pack_id").cloned(),
                            candidate_id: key.clone(),
                            signal_key: s.signal_key.clone(),
                            score_delta_hint: s.score_delta_hint,
                            badges: s
                                .badges
                                .iter()
                                .map(|b| safe_label(b))
                                .filter(|b| !b.is_empty())
                                .collect(),
                        });
                    }
                }
            }
        } else {
            results.reject(
                "release_intelligence",
                &ipid,
                "intelligence plugin unavailable",
            );
        }
    }
    results.releases.extend(release_candidates);
}

/// These handles belong exclusively to the originating indexer. Neither
/// availability checks nor release analysis need an upstream download URI.
fn for_analysis(candidates: &[ReleaseCandidate]) -> Vec<ReleaseCandidate> {
    use suyori_contracts::suyori::plugin::v1::ReleaseProtocol;
    let mut visible = candidates.to_vec();
    for candidate in &mut visible {
        if candidate.protocol.as_known() != Some(ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT) {
            candidate.payload_uri.clear();
        }
    }
    visible
}
