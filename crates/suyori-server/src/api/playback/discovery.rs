//! Storage and source discovery. Signed URLs are requested only for the selected item.
mod remote;
pub(super) use remote::remote;
use std::collections::{HashMap, HashSet};
use suyori_config::RankingProfileConfig;

use super::helpers::{match_sidecar_subtitles, match_storage_videos, option_id, safe_label};
use crate::api::conversions::episode_to_proto;
use crate::ops::to_proto_domain;
use crate::registry::PluginRegistry;
use crate::state::CoreState;
use suyori_contracts::buffa::EnumValue;
use suyori_contracts::suyori::common::v1::{CanonicalRef, EpisodeRef, ExternalId, PageRequest};
use suyori_contracts::suyori::plugin::v1::{
    GetStorageCapabilitiesRequest, ListStorageItemsRequest, ReleaseCandidate, StorageItem,
    StoragePluginServiceClient,
};
use suyori_domain::media::{CanonicalEpisode, CanonicalMedia};
use suyori_domain::playback::{
    CandidateAvailabilityState, CandidateInput, FallbackDecisionRecord, IntelSignal,
};

pub(super) struct Refs {
    pub media: CanonicalRef,
    pub episode: Option<EpisodeRef>,
    indexer: CanonicalRef,
    search_title: String,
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
            search_title: media.primary_title.trim().to_owned(),
            episode: episode.and_then(|e| episode_to_proto(e).episode_ref.into_option()),
        }
    }
}

pub(super) struct StorageMatch {
    pub video: StorageItem,
    pub sidecars: Vec<StorageItem>,
    pub supports_range: bool,
}

/// The payload handle is scoped to the returning indexer, even if another
/// indexer uses the same local release ID.
pub(super) struct ReleaseRoute {
    pub source: String,
    pub indexer: String,
    pub candidate: ReleaseCandidate,
}

#[derive(Default)]
pub(super) struct Candidates {
    pub inputs: Vec<CandidateInput>,
    pub signals: Vec<IntelSignal>,
    pub diagnostics: Vec<FallbackDecisionRecord>,
    pub acquisition_sources: HashSet<String>,
    pub storage: HashMap<String, StorageMatch>,
    pub releases: HashMap<String, ReleaseRoute>,
}

pub(super) async fn discover(
    state: &CoreState,
    media: &CanonicalMedia,
    episode: Option<&CanonicalEpisode>,
    refs: &Refs,
    ranking: &RankingProfileConfig,
) -> Candidates {
    let mut results = remote(state, refs, ranking, false).await;
    if !allows(ranking, "storage_path") {
        return results;
    }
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
            results.reject("storage_listing", pid, "storage listing unavailable");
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

fn allows(ranking: &RankingProfileConfig, protocol: &str) -> bool {
    protocol != "unknown"
        && (ranking.allowed_protocols.is_empty()
            || ranking
                .allowed_protocols
                .iter()
                .any(|name| name == protocol))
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

impl Candidates {
    fn reject(&mut self, step: &str, id: &str, reason: &str) {
        self.diagnostics.push(FallbackDecisionRecord {
            step: step.into(),
            candidate_id: id.to_owned(),
            outcome: "rejected".into(),
            reason: reason.into(),
        });
    }
}
