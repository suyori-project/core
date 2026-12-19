//! Storage and source discovery. Signed URLs are requested only for the selected item.
use std::collections::HashMap;

use super::helpers::{
    match_sidecar_subtitles, match_storage_videos, option_id, protocol_name, safe_label,
};
use crate::api::conversions::episode_to_proto;
use crate::ops::to_proto_domain;
use crate::registry::PluginRegistry;
use crate::state::CoreState;
use suyori_contracts::buffa::{EnumValue, MessageField};
use suyori_contracts::suyori::common::v1::{CanonicalRef, EpisodeRef, ExternalId, PageRequest};
use suyori_contracts::suyori::plugin::v1::{
    AnalyzeCandidatesRequest, AvailabilityState, CheckAvailabilityRequest,
    GetStorageCapabilitiesRequest, IndexerPluginServiceClient, ListStorageItemsRequest,
    ReleaseCandidate, ReleaseIntelligencePluginServiceClient, SearchByIdsRequest,
    SourcePluginServiceClient, StorageItem, StoragePluginServiceClient,
};
use suyori_domain::media::{CanonicalEpisode, CanonicalMedia};
use suyori_domain::playback::{CandidateAvailabilityState, CandidateInput, IntelSignal};

pub(super) struct Refs {
    pub media: CanonicalRef,
    pub episode: Option<EpisodeRef>,
    indexer: CanonicalRef,
}

impl Refs {
    pub fn new(media: &CanonicalMedia, episode: Option<&CanonicalEpisode>) -> Self {
        let ext_ids_proto: Vec<ExternalId> = media
            .external_ids
            .iter()
            .map(|e| ExternalId {
                provider: e.provider.clone(),
                domain: EnumValue::from(to_proto_domain(e.domain)),
                value: e.value.clone(),
                confidence: e.confidence,
                ..Default::default()
            })
            .collect();
        let canonical_ref_proto = CanonicalRef {
            canonical_id: media.canonical_id.to_string(),
            domain: EnumValue::from(to_proto_domain(media.domain)),
            external_ids: ext_ids_proto.clone(),
            ..Default::default()
        };
        let indexer_ref_proto = build_indexer_canonical_ref(media, &ext_ids_proto);
        Self {
            media: canonical_ref_proto,
            indexer: indexer_ref_proto,
            episode: episode.and_then(|e| episode_to_proto(e).episode_ref.into_option()),
        }
    }
}

pub(super) struct StorageMatch {
    pub video: StorageItem,
    pub sidecars: Vec<StorageItem>,
    pub supports_range: bool,
}

#[derive(Default)]
pub(super) struct Candidates {
    pub inputs: Vec<CandidateInput>,
    pub signals: Vec<IntelSignal>,
    pub storage: HashMap<String, StorageMatch>,
    pub releases: HashMap<String, (String, ReleaseCandidate)>,
}

pub(super) async fn discover(
    state: &CoreState,
    media: &CanonicalMedia,
    episode: Option<&CanonicalEpisode>,
    refs: &Refs,
) -> Candidates {
    let mut results = remote(state, refs).await;
    for storage in state.plugins.by_category("storage") {
        let pid = &storage.config.id;
        let items = state
            .plugins
            .execute_guarded(pid, |config| async move {
                let http = PluginRegistry::http_client_for(&config)?;
                let client = StoragePluginServiceClient::new(http, config);
                let caps = client
                    .get_storage_capabilities(GetStorageCapabilitiesRequest::default())
                    .await
                    .map_err(|_| "storage capabilities failed".to_string())?
                    .into_view()
                    .to_owned_message()
                    .capabilities;
                if !caps.supports_direct_url {
                    return Ok((false, Vec::new()));
                }
                let mut all = Vec::new();
                let mut token = String::new();
                for _ in 0..100 {
                    let page = client
                        .list_storage_items(ListStorageItemsRequest {
                            page: Some(PageRequest {
                                page_size: 250,
                                page_token: token.clone(),
                                ..Default::default()
                            })
                            .into(),
                            ..Default::default()
                        })
                        .await
                        .map_err(|_| "storage listing failed".to_string())?
                        .into_view()
                        .to_owned_message();
                    all.extend(page.items);
                    if page.page.next_page_token.is_empty() || page.page.next_page_token == token {
                        break;
                    }
                    token = page.page.next_page_token.clone();
                }
                Ok((caps.supports_byte_range, all))
            })
            .await;
        let Ok((supports_range, items)) = items else {
            continue;
        };
        for video in match_storage_videos(&items, media, episode) {
            let id = option_id("storage", pid, &video.item_id);
            let sidecars = match_sidecar_subtitles(&items, &video.path);
            results.inputs.push(CandidateInput {
                candidate_id: id.clone(),
                title: safe_label(&video.path),
                protocol: "storage_path".into(),
                size_bytes: video.size_bytes,
                availability: CandidateAvailabilityState::InstantCached,
                source_plugin_id: pid.clone(),
            });
            results.storage.insert(
                id,
                StorageMatch {
                    video,
                    sidecars,
                    supports_range,
                },
            );
        }
    }
    results
}

pub(super) async fn remote(state: &CoreState, refs: &Refs) -> Candidates {
    let mut candidates = Vec::new();
    let mut release_candidates = HashMap::new();
    let mut indexed_candidates: Vec<ReleaseCandidate> = Vec::new();
    for indexer in state.plugins.by_category("indexer") {
        let pid = indexer.config.id.clone();
        let media_ref = refs.indexer.clone();
        let ep_clone = refs.episode.clone();
        if let Ok(found) = state
            .plugins
            .execute_guarded(&pid, |cfg| async move {
                let http = PluginRegistry::http_client_for(&cfg)?;
                let client = IndexerPluginServiceClient::new(http, cfg);
                let resp = client
                    .search_by_ids(SearchByIdsRequest {
                        media: MessageField::some(media_ref),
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
            indexed_candidates.extend(found);
        }
    }

    if !indexed_candidates.is_empty() {
        for source_plugin in state.plugins.by_category("source") {
            let spid = source_plugin.config.id.clone();
            let cands_clone = indexed_candidates.clone();
            let ep_clone = refs.episode.clone();
            if let Ok(avails) = state
                .plugins
                .execute_guarded(&spid, |cfg| async move {
                    let http = PluginRegistry::http_client_for(&cfg)?;
                    let client = SourcePluginServiceClient::new(http, cfg);
                    let resp = client
                        .check_availability(CheckAvailabilityRequest {
                            candidates: cands_clone,
                            episode: ep_clone.map(MessageField::some).unwrap_or_default(),
                            ..Default::default()
                        })
                        .await
                        .map_err(|_| "source availability failed".to_string())?;
                    Ok(resp.into_view().to_owned_message().items)
                })
                .await
            {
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
                        AvailabilityState::AVAILABILITY_STATE_UNCACHED_DOWNLOAD_REQUIRED => {
                            CandidateAvailabilityState::UncachedDownloadRequired
                        }
                        _ => CandidateAvailabilityState::Unavailable,
                    };
                    let key = option_id("source", &spid, &cand.candidate_id);
                    candidates.push(CandidateInput {
                        candidate_id: key.clone(),
                        title: safe_label(&cand.title),
                        protocol: protocol_name(cand.protocol).into(),
                        size_bytes: cand.size_bytes,
                        availability: mapped_avail,
                        source_plugin_id: spid.clone(),
                    });
                    release_candidates.insert(key, (spid.clone(), cand.clone()));
                }
            }
        }
    }

    // 3. Collect release intelligence signals (best-effort).
    let mut intel_signals: Vec<IntelSignal> = Vec::new();
    if !indexed_candidates.is_empty() {
        for intel in state.plugins.by_category("release_intelligence") {
            let ipid = intel.config.id.clone();
            let cands_clone = indexed_candidates.clone();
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
                    for (key, (_, candidate)) in &release_candidates {
                        if candidate.candidate_id == s.candidate_id {
                            intel_signals.push(IntelSignal {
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
            }
        }
    }

    Candidates {
        inputs: candidates,
        signals: intel_signals,
        releases: release_candidates,
        ..Default::default()
    }
}

pub(super) fn build_indexer_canonical_ref(
    media: &CanonicalMedia,
    ext_ids_proto: &[ExternalId],
) -> CanonicalRef {
    let mut external_ids = ext_ids_proto.to_vec();
    if !media.primary_title.trim().is_empty() && !external_ids.iter().any(|e| e.provider == "title")
    {
        external_ids.push(ExternalId {
            provider: "title".into(),
            domain: EnumValue::from(to_proto_domain(media.domain)),
            value: media.primary_title.clone(),
            confidence: 1.0,
            ..Default::default()
        });
    }
    CanonicalRef {
        canonical_id: media.canonical_id.to_string(),
        domain: EnumValue::from(to_proto_domain(media.domain)),
        external_ids,
        ..Default::default()
    }
}
