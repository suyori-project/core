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
    CheckAvailabilityRequest, GetIndexerCapabilitiesRequest, GetSourceCapabilitiesRequest,
    IndexerCapabilities, IndexerPluginServiceClient, ReleaseCandidate,
    ReleaseIntelligencePluginServiceClient, SearchByIdsRequest, SourceCapabilities,
    SourcePluginServiceClient,
};
use suyori_domain::playback::{
    CandidateAvailabilityState, CandidateInput, IntelSignal, evaluate_release_match,
};

const FAN_OUT: usize = 8;
const OBSERVE_CONCURRENCY: usize = 4;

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
            let cached_caps = plugins.cached_indexer_capabilities(pid).await;
            let need_caps = cached_caps.is_none();
            let found = plugins
                .search_guarded(pid, timeout, |cfg| async move {
                    let search_http = PluginRegistry::http_client_for(&cfg)?;
                    let search_client = IndexerPluginServiceClient::new(search_http, cfg.clone());
                    let search_req = SearchByIdsRequest {
                        media: Some(refs.indexer.clone()).into(),
                        search_title: refs.search_title.clone(),
                        episode: refs.episode.clone().into(),
                        include_season_packs: true,
                        max_results: 100,
                        ..Default::default()
                    };
                    if need_caps {
                        let caps_http = PluginRegistry::http_client_for(&cfg).ok();
                        let search_fut = async {
                            search_client
                                .search_by_ids(search_req)
                                .await
                                .map_err(|_| "indexer search failed".to_string())
                                .map(|resp| resp.into_view().to_owned_message().candidates)
                        };
                        let caps_fut = async {
                            let http = caps_http?;
                            let caps_client = IndexerPluginServiceClient::new(http, cfg);
                            tokio::time::timeout(
                                std::time::Duration::from_millis(750),
                                caps_client.get_indexer_capabilities(
                                    GetIndexerCapabilitiesRequest::default(),
                                ),
                            )
                            .await
                            .ok()?
                            .ok()
                            .and_then(|resp| {
                                resp.into_view()
                                    .to_owned_message()
                                    .capabilities
                                    .into_option()
                            })
                        };
                        let (candidates, fetched_caps) = tokio::join!(search_fut, caps_fut);
                        Ok((candidates?, fetched_caps))
                    } else {
                        let resp = search_client
                            .search_by_ids(search_req)
                            .await
                            .map_err(|_| "indexer search failed".to_string())?;
                        Ok((resp.into_view().to_owned_message().candidates, cached_caps))
                    }
                })
                .await;
            if let Ok((_, Some(caps))) = &found
                && need_caps
            {
                plugins.store_indexer_capabilities(pid, caps.clone()).await;
            }
            (pid.clone(), found)
        })
        .buffer_unordered(FAN_OUT)
        .collect::<Vec<_>>()
        .await;
    searches.sort_by(|a, b| a.0.cmp(&b.0));
    let mut found = Vec::new();
    for (id, items) in searches {
        match items {
            Ok((items, caps)) => {
                let id_scoped = indexer_supports_media_id(caps.as_ref(), refs);
                found.push((id, items, id_scoped));
            }
            Err(_) => results.reject("indexer_search", &id, "indexer unavailable"),
        }
    }
    let mut releases = merge::merge(found, ranking, &mut results);
    releases.retain(|release| {
        match evaluate_release_match(
            &refs.match_target,
            &release.candidate.title,
            &release.parsed,
            release.id_scoped,
        ) {
            Ok(()) => true,
            Err(reason) => {
                results.reject("release_match", &release.option("indexer"), &reason);
                false
            }
        }
    });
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
    let batches = plan_batches(&candidates, &releases, budget, &mut results);

    let candidates_ref = candidates.as_slice();
    let releases_ref = releases.as_slice();
    let mut observed = stream::iter(batches.into_iter().enumerate())
        .map(|(index, range)| async move {
            let batch_results = observe(
                plugins,
                refs,
                &candidates_ref[range.clone()],
                &releases_ref[range],
                prewarm,
            )
            .await;
            (index, batch_results)
        })
        .buffer_unordered(OBSERVE_CONCURRENCY)
        .collect::<Vec<_>>()
        .await;
    observed.sort_by_key(|(index, _)| *index);
    for (_, batch_results) in observed {
        results.merge_batch(batch_results);
    }
    results
}

fn indexer_supports_media_id(caps: Option<&IndexerCapabilities>, refs: &Refs) -> bool {
    caps.is_some_and(|c| {
        c.supported_id_providers.iter().any(|provider| {
            refs.media
                .external_ids
                .iter()
                .any(|ext| ext.provider.eq_ignore_ascii_case(provider))
        })
    })
}

fn plan_batches(
    candidates: &[ReleaseCandidate],
    releases: &[Release],
    budget: usize,
    results: &mut Candidates,
) -> Vec<std::ops::Range<usize>> {
    let mut batches = Vec::new();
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
        batches.push(offset..end);
        offset = end;
    }
    batches
}

async fn observe(
    plugins: &PluginRegistry,
    refs: &Refs,
    input: &[ReleaseCandidate],
    releases: &[Release],
    prewarm: bool,
) -> Candidates {
    let mut results = Candidates::default();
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
    results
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
    fn merge_batch(&mut self, mut other: Candidates) {
        self.progress.extend(other.progress);
        self.inputs.append(&mut other.inputs);
        self.signals.append(&mut other.signals);
        self.diagnostics.append(&mut other.diagnostics);
        self.acquisition_sources.extend(other.acquisition_sources);
        self.async_options.extend(other.async_options);
        self.releases.extend(other.releases);
    }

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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::CoreSecrets;
    use crate::state::LoadedPresentation;
    use std::sync::Arc;
    use std::time::Duration;
    use suyori_config::ServerConfig;
    use suyori_contracts::buffa::{EnumValue, MessageField};
    use suyori_contracts::connectrpc::{
        ConnectError, Encodable, RequestContext, Response, Router, Server, ServiceRequest,
        ServiceResult,
    };
    use suyori_contracts::suyori::plugin::v1::{
        AnalyzeCandidatesResponse, CheckAvailabilityResponse, FetchReleasePayloadRequest,
        FetchReleasePayloadResponse, FetchRulePackRequest, FetchRulePackResponse,
        GetIndexerCapabilitiesRequest, GetIndexerCapabilitiesResponse,
        GetReleaseIntelligenceCapabilitiesRequest, GetReleaseIntelligenceCapabilitiesResponse,
        GetSourceCapabilitiesResponse, IndexerCapabilities, IndexerPluginService,
        IndexerPluginServiceExt, ListRulePacksRequest, ListRulePacksResponse,
        PrewarmCandidateRequest, PrewarmCandidateResponse, ReleaseIntelligencePluginService,
        ReleaseIntelligencePluginServiceExt, ReleaseProtocol, ReleaseSourceSessionRequest,
        ReleaseSourceSessionResponse, ResolveStreamRequest, ResolveStreamResponse,
        SearchByIdsResponse, SourcePluginService, SourcePluginServiceExt,
    };
    use suyori_domain::media::{
        AnimeFormat, CanonicalEpisode, CanonicalMedia, EpisodeKind, MediaDomain, ReleaseStatus,
    };
    use time::OffsetDateTime;
    use tokio::sync::{Barrier, Notify, oneshot};
    use uuid::Uuid;

    struct StaticIndexer {
        candidates: Vec<ReleaseCandidate>,
    }

    impl IndexerPluginService for StaticIndexer {
        async fn get_indexer_capabilities<'a>(
            &'a self,
            _: RequestContext,
            _: ServiceRequest<'_, GetIndexerCapabilitiesRequest>,
        ) -> ServiceResult<impl Encodable<GetIndexerCapabilitiesResponse> + Send + use<'a>>
        {
            Ok(Response::new(GetIndexerCapabilitiesResponse {
                capabilities: MessageField::some(IndexerCapabilities {
                    supported_protocols: vec![EnumValue::from(
                        ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT,
                    )],
                    ..Default::default()
                }),
                ..Default::default()
            }))
        }

        async fn search_by_ids<'a>(
            &'a self,
            _: RequestContext,
            _: ServiceRequest<'_, SearchByIdsRequest>,
        ) -> ServiceResult<impl Encodable<SearchByIdsResponse> + Send + use<'a>> {
            Ok(Response::new(SearchByIdsResponse {
                candidates: self.candidates.clone(),
                ..Default::default()
            }))
        }

        async fn fetch_release_payload<'a>(
            &'a self,
            _: RequestContext,
            _: ServiceRequest<'_, FetchReleasePayloadRequest>,
        ) -> ServiceResult<impl Encodable<FetchReleasePayloadResponse> + Send + use<'a>> {
            Ok(Response::new(FetchReleasePayloadResponse::default()))
        }
    }

    struct ConcurrentBatchObserver {
        source_barrier: Arc<Barrier>,
        intel_barrier: Arc<Barrier>,
        batch2_done: Arc<Notify>,
        batch1_done: Arc<Notify>,
        intel_batch2_done: Arc<Notify>,
        intel_batch1_done: Arc<Notify>,
        first_batch_first_id: String,
        second_batch_first_id: String,
        fail_source_on_first_id: Option<String>,
        fail_intel_on_first_id: Option<String>,
    }

    impl ConcurrentBatchObserver {
        fn batch_index(&self, batch: &[ReleaseCandidate]) -> usize {
            match batch.first().map(|c| c.candidate_id.as_str()) {
                Some(id) if id == self.first_batch_first_id => 0,
                Some(id) if id == self.second_batch_first_id => 1,
                _ => 2,
            }
        }
    }

    impl SourcePluginService for ConcurrentBatchObserver {
        async fn get_source_capabilities<'a>(
            &'a self,
            _: RequestContext,
            _: ServiceRequest<'_, GetSourceCapabilitiesRequest>,
        ) -> ServiceResult<impl Encodable<GetSourceCapabilitiesResponse> + Send + use<'a>> {
            Ok(Response::new(GetSourceCapabilitiesResponse {
                capabilities: MessageField::some(SourceCapabilities {
                    supported_protocols: vec![EnumValue::from(
                        ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT,
                    )],
                    supports_instant_cache_check: true,
                    ..Default::default()
                }),
                ..Default::default()
            }))
        }

        async fn check_availability<'a>(
            &'a self,
            _: RequestContext,
            req: ServiceRequest<'_, CheckAvailabilityRequest>,
        ) -> ServiceResult<impl Encodable<CheckAvailabilityResponse> + Send + use<'a>> {
            let candidates = req.to_owned_message().candidates;
            let batch_idx = self.batch_index(&candidates);
            let first_id = candidates.first().map(|c| c.candidate_id.clone());

            // Pre-register reverse-order release waiters before crossing the concurrency barrier.
            let wait_b2 = self.batch2_done.notified();
            let wait_b1 = self.batch1_done.notified();
            tokio::pin!(wait_b2);
            tokio::pin!(wait_b1);
            wait_b2.as_mut().enable();
            wait_b1.as_mut().enable();

            // All 3 batches MUST arrive concurrently to cross this barrier.
            self.source_barrier.wait().await;

            // Complete in strictly reverse order: batch 2 -> batch 1 -> batch 0.
            match batch_idx {
                2 => {
                    self.batch2_done.notify_waiters();
                }
                1 => {
                    wait_b2.await;
                    self.batch1_done.notify_waiters();
                }
                _ => {
                    wait_b1.await;
                }
            }

            if self.fail_source_on_first_id.as_deref() == first_id.as_deref() {
                return Err(ConnectError::unavailable("simulated batch source failure"));
            }

            let items = candidates
                .into_iter()
                .map(|c| CandidateAvailability {
                    candidate_id: c.candidate_id,
                    state: EnumValue::from(AvailabilityState::AVAILABILITY_STATE_INSTANT_CACHED),
                    ..Default::default()
                })
                .collect();
            Ok(Response::new(CheckAvailabilityResponse {
                items,
                ..Default::default()
            }))
        }

        async fn resolve_stream<'a>(
            &'a self,
            _: RequestContext,
            _: ServiceRequest<'_, ResolveStreamRequest>,
        ) -> ServiceResult<impl Encodable<ResolveStreamResponse> + Send + use<'a>> {
            Ok(Response::new(ResolveStreamResponse::default()))
        }

        async fn release_source_session<'a>(
            &'a self,
            _: RequestContext,
            _: ServiceRequest<'_, ReleaseSourceSessionRequest>,
        ) -> ServiceResult<impl Encodable<ReleaseSourceSessionResponse> + Send + use<'a>> {
            Ok(Response::new(ReleaseSourceSessionResponse::default()))
        }

        async fn prewarm_candidate<'a>(
            &'a self,
            _: RequestContext,
            _: ServiceRequest<'_, PrewarmCandidateRequest>,
        ) -> ServiceResult<impl Encodable<PrewarmCandidateResponse> + Send + use<'a>> {
            Ok(Response::new(PrewarmCandidateResponse::default()))
        }
    }

    impl ReleaseIntelligencePluginService for ConcurrentBatchObserver {
        async fn get_release_intelligence_capabilities<'a>(
            &'a self,
            _: RequestContext,
            _: ServiceRequest<'_, GetReleaseIntelligenceCapabilitiesRequest>,
        ) -> ServiceResult<
            impl Encodable<GetReleaseIntelligenceCapabilitiesResponse> + Send + use<'a>,
        > {
            Ok(Response::new(
                GetReleaseIntelligenceCapabilitiesResponse::default(),
            ))
        }

        async fn analyze_candidates<'a>(
            &'a self,
            _: RequestContext,
            req: ServiceRequest<'_, AnalyzeCandidatesRequest>,
        ) -> ServiceResult<impl Encodable<AnalyzeCandidatesResponse> + Send + use<'a>> {
            let candidates = req.to_owned_message().candidates;
            let batch_idx = self.batch_index(&candidates);
            let first_id = candidates.first().map(|c| c.candidate_id.clone());

            let wait_b2 = self.intel_batch2_done.notified();
            let wait_b1 = self.intel_batch1_done.notified();
            tokio::pin!(wait_b2);
            tokio::pin!(wait_b1);
            wait_b2.as_mut().enable();
            wait_b1.as_mut().enable();

            self.intel_barrier.wait().await;

            match batch_idx {
                2 => {
                    self.intel_batch2_done.notify_waiters();
                }
                1 => {
                    wait_b2.await;
                    self.intel_batch1_done.notify_waiters();
                }
                _ => {
                    wait_b1.await;
                }
            }

            if self.fail_intel_on_first_id.as_deref() == first_id.as_deref() {
                return Err(ConnectError::unavailable("simulated batch intel failure"));
            }

            let signals = candidates
                .into_iter()
                .map(|c| CandidateSignal {
                    candidate_id: c.candidate_id.clone(),
                    signal_key: format!("sig-{}", c.candidate_id),
                    score_delta_hint: 5,
                    badges: vec!["Concurrent".into()],
                    ..Default::default()
                })
                .collect();
            Ok(Response::new(AnalyzeCandidatesResponse {
                signals,
                ..Default::default()
            }))
        }

        async fn list_rule_packs<'a>(
            &'a self,
            _: RequestContext,
            _: ServiceRequest<'_, ListRulePacksRequest>,
        ) -> ServiceResult<impl Encodable<ListRulePacksResponse> + Send + use<'a>> {
            Ok(Response::new(ListRulePacksResponse::default()))
        }

        async fn fetch_rule_pack<'a>(
            &'a self,
            _: RequestContext,
            _: ServiceRequest<'_, FetchRulePackRequest>,
        ) -> ServiceResult<impl Encodable<FetchRulePackResponse> + Send + use<'a>> {
            Ok(Response::new(FetchRulePackResponse::default()))
        }
    }

    async fn spawn_router(
        router: Router,
    ) -> (
        std::net::SocketAddr,
        oneshot::Sender<()>,
        tokio::task::JoinHandle<()>,
    ) {
        let bound = Server::bind("127.0.0.1:0".parse::<std::net::SocketAddr>().unwrap())
            .await
            .expect("bind test server");
        let addr = bound.local_addr().unwrap();
        let (tx, rx) = oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            let _ = bound
                .serve_with_graceful_shutdown(router, async {
                    let _ = rx.await;
                })
                .await;
        });
        (addr, tx, handle)
    }

    fn sample_refs() -> Refs {
        let media_id = Uuid::now_v7();
        let media = CanonicalMedia {
            canonical_id: media_id,
            domain: MediaDomain::Anime,
            anime_format: Some(AnimeFormat::Tv),
            release_status: ReleaseStatus::Finished,
            primary_title: "Batch Ordering Series".into(),
            titles: vec![],
            synopses: vec![],
            release_year: Some(2025),
            started_at: None,
            ended_at: None,
            backdrop_url: None,
            next_airing_episode: None,
            next_airing_at: None,
            total_episodes: Some(12),
            runtime_seconds: Some(1440),
            genres: vec![],
            tags: vec![],
            studios: vec![],
            community_score: None,
            artwork: vec![],
            is_adult: false,
            franchise_root_id: None,
            external_ids: vec![],
            relations: vec![],
            updated_at: OffsetDateTime::now_utc(),
        };
        let ep = CanonicalEpisode {
            canonical_episode_id: Uuid::now_v7(),
            canonical_media_id: media_id,
            kind: EpisodeKind::Regular,
            season_number: Some(1),
            episode_number: 1,
            absolute_number: Some(1),
            titles: vec![],
            still_url: None,
            is_filler: None,
            is_recap: None,
            external_ids: vec![],
            aired_at: None,
            runtime_seconds: Some(1440),
        };
        Refs::new(
            &media,
            Some(&ep),
            std::slice::from_ref(&ep),
            &suyori_domain::media::numbering::Numbering::default(),
        )
    }

    #[tokio::test]
    async fn remote_observes_multiple_batches_concurrently_with_deterministic_order() {
        let ranking = RankingProfileConfig {
            allowed_protocols: vec!["http_direct".into()],
            ..Default::default()
        };

        // 5 indexers x 50 unique candidates = 250 releases -> 3 batches (100, 100, 50).
        let mut found_for_expected = Vec::new();
        let mut indexer_servers = Vec::new();
        let mut plugins_yaml = String::from(
            r#"
  - id: mock_identity
    endpoint: "http://127.0.0.1:1"
    categories: ["identity"]
"#,
        );

        for idx in 0..5 {
            let pid = format!("idx_{idx}");
            let candidates: Vec<ReleaseCandidate> = (0..50)
                .map(|n| {
                    let global = idx * 50 + n;
                    ReleaseCandidate {
                        candidate_id: format!("cand-{global:03}"),
                        title: format!("Batch Ordering E01 Release {global:03} 1080p H264 AAC.mp4"),
                        indexer_name: pid.clone(),
                        protocol: EnumValue::from(ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT),
                        payload_uri: format!("https://origin.example.test/{global:03}.mp4"),
                        content_identity: Some(format!("id-{global:03}")),
                        size_bytes: 500_000_000,
                        ..Default::default()
                    }
                })
                .collect();
            found_for_expected.push((pid.clone(), candidates.clone(), false));
            let router = Arc::new(StaticIndexer { candidates }).register(Router::new());
            let (addr, tx, handle) = spawn_router(router).await;
            indexer_servers.push((tx, handle));
            plugins_yaml.push_str(&format!(
                r#"
  - id: {pid}
    endpoint: "http://{addr}"
    categories: ["indexer"]
    timeout_ms: 5000
"#
            ));
        }

        // Compute the exact expected deterministic merge order and batch boundaries.
        let expected_releases =
            merge::merge(found_for_expected, &ranking, &mut Candidates::default());
        assert_eq!(expected_releases.len(), 250);
        let expected_avail = merge::availability(&expected_releases);
        let first_batch_first_id = expected_avail[0].candidate_id.clone();
        let second_batch_first_id = expected_avail[100].candidate_id.clone();

        // Fail intel on batch 0 and fail source on batch 1 (and complete batches in reverse
        // order: batch 2 -> batch 1 -> batch 0) to prove both true concurrency and deterministic
        // ascending-batch ordering for candidates, signals, and diagnostics.
        let observer = Arc::new(ConcurrentBatchObserver {
            source_barrier: Arc::new(Barrier::new(3)),
            intel_barrier: Arc::new(Barrier::new(3)),
            batch2_done: Arc::new(Notify::new()),
            batch1_done: Arc::new(Notify::new()),
            intel_batch2_done: Arc::new(Notify::new()),
            intel_batch1_done: Arc::new(Notify::new()),
            first_batch_first_id: first_batch_first_id.clone(),
            second_batch_first_id: second_batch_first_id.clone(),
            fail_source_on_first_id: Some(second_batch_first_id.clone()),
            fail_intel_on_first_id: Some(first_batch_first_id.clone()),
        });
        let obs_router = SourcePluginServiceExt::register(
            observer.clone(),
            ReleaseIntelligencePluginServiceExt::register(observer, Router::new()),
        );
        let (obs_addr, obs_tx, obs_handle) = spawn_router(obs_router).await;
        plugins_yaml.push_str(&format!(
            r#"
  - id: obs_source
    endpoint: "http://{obs_addr}"
    categories: ["source"]
    timeout_ms: 5000
    max_concurrency: 8
    circuit_breaker: {{ failure_threshold: 25, cooldown_seconds: 5 }}
  - id: obs_intel
    endpoint: "http://{obs_addr}"
    categories: ["release_intelligence"]
    timeout_ms: 5000
    max_concurrency: 8
    circuit_breaker: {{ failure_threshold: 25, cooldown_seconds: 5 }}
"#
        ));

        let yaml = format!(
            r#"
apiVersion: suyori.io/v1
kind: ServerConfig
server:
  public_listen: "127.0.0.1:0"
  ops_listen: "127.0.0.1:0"
  ha_mode: false
  cookie_secure: false
database:
  postgres:
    dsn_file: "file:///run/secrets/pg-dsn"
security:
  token_encryption_key_file: "file:///run/secrets/token-kek"
  session_signing_key_file: "file:///run/secrets/session-key"
infrastructure:
  event_bus: {{ backend: in_memory }}
  client_transport: {{ backend: websocket }}
  distributed_cache: {{ backend: in_memory }}
  presence_store: {{ backend: in_memory }}
  outbox_queue: {{ backend: postgres }}
  lease_coordinator: {{ backend: in_memory }}
identity:
  default_provider_plugin_id: mock_identity
  rbac:
    roles:
      owner:
        ops_read: true
    group_mappings:
      owners: [owner]
plugins:
{plugins_yaml}
"#
        );
        let cfg = ServerConfig::from_yaml_str(&yaml).expect("valid config");
        let state =
            CoreState::new_in_memory(cfg, LoadedPresentation::default(), CoreSecrets::default())
                .expect("in-memory state");
        let refs = sample_refs();

        let results = tokio::time::timeout(
            Duration::from_secs(10),
            remote(&state, &refs, &ranking, false),
        )
        .await
        .expect("all 3 batches must execute concurrently to cross the 3-way barrier");

        // Batch 0 (100 items) and Batch 2 (50 items) succeeded on obs_source; Batch 1 failed.
        let expected_input_ids: Vec<String> = expected_releases[0..100]
            .iter()
            .chain(expected_releases[200..250].iter())
            .map(|r| r.option("obs_source"))
            .collect();
        let actual_input_ids: Vec<String> = results
            .inputs
            .iter()
            .map(|c| c.candidate_id.clone())
            .collect();
        assert_eq!(
            actual_input_ids, expected_input_ids,
            "candidates must preserve ascending batch order despite reverse completion order"
        );

        // Batch 0 intel failed, Batch 1 source failed, Batch 2 both succeeded -> 50 signals from batch 2.
        let expected_signal_ids: Vec<String> = expected_releases[200..250]
            .iter()
            .map(|r| r.option("obs_source"))
            .collect();
        let actual_signal_ids: Vec<String> = results
            .signals
            .iter()
            .map(|s| s.candidate_id.clone())
            .collect();
        assert_eq!(actual_signal_ids, expected_signal_ids);

        // Diagnostics MUST appear in ascending batch order:
        // Batch 0's release_intelligence rejection BEFORE Batch 1's check_availability rejection,
        // even though Batch 1 finished before Batch 0 in wall-clock time!
        let diag_steps: Vec<(&str, &str)> = results
            .diagnostics
            .iter()
            .map(|d| (d.step.as_str(), d.candidate_id.as_str()))
            .collect();
        assert_eq!(
            diag_steps,
            vec![
                ("release_intelligence", "obs_intel"),
                ("check_availability", "obs_source"),
            ],
            "diagnostics must be merged in ascending batch-index order"
        );

        let _ = obs_tx.send(());
        let _ = obs_handle.await;
        for (tx, handle) in indexer_servers {
            let _ = tx.send(());
            let _ = handle.await;
        }
    }

    #[test]
    fn plan_batches_rejects_oversized_candidates_in_deterministic_order() {
        use suyori_contracts::buffa::Message;

        let ranking = RankingProfileConfig {
            allowed_protocols: vec!["http_direct".into()],
            ..Default::default()
        };
        let make = |id: &str, title: String| ReleaseCandidate {
            candidate_id: id.into(),
            title,
            protocol: EnumValue::from(ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT),
            content_identity: Some(id.into()),
            ..Default::default()
        };
        let small_a = make("a", "small-a".into());
        let oversized_b = make("b", "X".repeat(400));
        let small_c = make("c", "small-c".into());
        let small_d = make("d", "small-d".into());
        let oversized_e = make("e", "Y".repeat(400));
        let small_f = make("f", "small-f".into());

        let mut results = Candidates::default();
        let releases = merge::merge(
            vec![(
                "idx".into(),
                vec![small_a, oversized_b, small_c, small_d, oversized_e, small_f],
                false,
            )],
            &ranking,
            &mut results,
        );
        let avail = merge::availability(&releases);
        let small_encoded = avail
            .iter()
            .filter(|c| c.title.len() < 100)
            .map(|c| c.try_encoded_len().unwrap() as usize + 6)
            .max()
            .unwrap();
        // Fit up to 2 small candidates per batch, while every 400-byte title exceeds the budget.
        let budget = small_encoded * 2;

        let expected_rejected: Vec<String> = releases
            .iter()
            .enumerate()
            .filter(|(_, r)| r.candidate.title.len() >= 100)
            .map(|(_, r)| r.option("indexer"))
            .collect();
        assert_eq!(expected_rejected.len(), 2);

        let batches = plan_batches(&avail, &releases, budget, &mut results);
        let covered: usize = batches.iter().map(|r| r.len()).sum();
        assert_eq!(covered, 4, "all 4 non-oversized candidates must be batched");
        for range in &batches {
            assert!(!range.is_empty() && range.len() <= 2);
            for item in &avail[range.clone()] {
                assert!(item.title.len() < 100);
            }
        }
        let rejected_ids: Vec<String> = results
            .diagnostics
            .iter()
            .filter(|d| d.step == "guardrail")
            .map(|d| d.candidate_id.clone())
            .collect();
        assert_eq!(
            rejected_ids, expected_rejected,
            "oversized single candidates must be rejected in deterministic ascending index order"
        );
    }
}
