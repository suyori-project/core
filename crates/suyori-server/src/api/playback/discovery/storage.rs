//! List each eligible storage endpoint once. Signing is a separate playback action.
use super::matcher::Matcher;
use super::{Candidates, StorageMatch, allows};
use crate::api::playback::helpers::{match_sidecar_subtitles, option_id, safe_label};
use crate::ops::to_proto_domain;
use crate::registry::PluginRegistry;
use crate::state::CoreState;
use std::collections::HashSet;
use suyori_config::RankingProfileConfig;
use suyori_contracts::connectrpc::client::ClientConfig;
use suyori_contracts::suyori::common::v1::PageRequest;
use suyori_contracts::suyori::plugin::v1::{
    GetStorageCapabilitiesRequest, ListStorageItemsRequest, StorageItem, StoragePluginServiceClient,
};
use suyori_domain::media::{CanonicalEpisode, CanonicalMedia};
use suyori_domain::playback::{
    CandidateAvailabilityState, CandidateInput, EpisodeContext, parse_release_title,
};
use uuid::Uuid;

pub(in crate::api::playback) enum Intent {
    Inventory,
    Playback(Option<Uuid>),
}

impl Candidates {
    pub(in crate::api::playback) async fn discover_storage(
        &mut self,
        state: &CoreState,
        media: &CanonicalMedia,
        episodes: &[CanonicalEpisode],
        ranking: &RankingProfileConfig,
        intent: Intent,
    ) {
        if !allows(ranking, "storage_path") {
            return;
        }
        let matcher = Matcher::new(media, episodes);
        for storage in state.plugins.by_category("storage") {
            let status = storage.status_record().await;
            let supported = &status.manifest.supported_domains;
            if !supported.is_empty() && !supported.contains(&to_proto_domain(media.domain).into()) {
                continue;
            }
            let pid = &storage.config.id;
            let Ok((supports_range, hash_algorithms, items)) =
                state.plugins.execute_guarded(pid, list).await
            else {
                self.reject("storage_listing", pid, "storage listing unavailable");
                continue;
            };
            for video in &items {
                let Some(target) = matcher.identify(&video.path) else {
                    continue;
                };
                let episode_id = target.episode();
                let sidecars = match intent {
                    Intent::Playback(id) if episode_id != id => continue,
                    Intent::Playback(_) => match_sidecar_subtitles(&items, &video.path),
                    Intent::Inventory => Vec::new(),
                };
                let id = option_id("storage", pid, &video.item_id);
                let title = safe_label(&video.path);
                let mut parsed = parse_release_title(&title);
                let episode = episodes
                    .iter()
                    .find(|ep| Some(ep.canonical_episode_id) == episode_id);
                parsed.estimate(
                    video.size_bytes,
                    EpisodeContext::new(media, episode, episodes),
                );
                self.inputs.push(CandidateInput {
                    candidate_id: id.clone(),
                    title,
                    parsed: Some(parsed),
                    protocol: "storage_path".into(),
                    size_bytes: video.size_bytes,
                    availability: CandidateAvailabilityState::InstantCached,
                    source_plugin_id: pid.clone(),
                });
                self.storage.insert(
                    id,
                    StorageMatch {
                        video: video.clone(),
                        episode_id,
                        sidecars,
                        supports_range,
                        hash_algorithms: hash_algorithms.clone(),
                    },
                );
            }
        }
    }
}

// A repeated cursor, duplicate identifier or truncated walk cannot provide a
// complete inventory. Fail this endpoint before publishing any of its files.
async fn list(config: ClientConfig) -> Result<(bool, Vec<String>, Vec<StorageItem>), String> {
    let http = PluginRegistry::http_client_for(&config)?;
    let client = StoragePluginServiceClient::new(http, config);
    let caps = client
        .get_storage_capabilities(GetStorageCapabilitiesRequest::default())
        .await
        .map_err(|_| "storage capabilities failed")?
        .into_view()
        .to_owned_message()
        .capabilities;
    if !caps.supports_direct_url {
        return Ok((false, Vec::new(), Vec::new()));
    }
    const PAGE_SIZE: u32 = 250;
    let mut all = Vec::new();
    let mut cursors = HashSet::new();
    let mut ids = HashSet::new();
    let mut token = String::new();
    for _ in 0..100 {
        let page = client
            .list_storage_items(ListStorageItemsRequest {
                page: Some(PageRequest {
                    page_size: PAGE_SIZE,
                    page_token: token,
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })
            .await
            .map_err(|_| "storage listing failed")?
            .into_view()
            .to_owned_message();
        if page.items.len() > PAGE_SIZE as usize
            || page
                .items
                .iter()
                .any(|item| item.item_id.trim().is_empty() || !ids.insert(item.item_id.clone()))
        {
            return Err("invalid storage page".into());
        }
        all.extend(page.items);
        token = page.page.next_page_token.clone();
        if token.is_empty() {
            if page
                .page
                .total_size
                .is_some_and(|total| total != all.len() as u64)
            {
                return Err("incomplete storage listing".into());
            }
            let mut hash_algorithms = Vec::new();
            if caps.supports_file_hashing {
                for name in &caps.hash_algorithms {
                    let normalized = name.trim().to_ascii_lowercase();
                    if !normalized.is_empty() && !hash_algorithms.contains(&normalized) {
                        hash_algorithms.push(normalized);
                    }
                }
            }
            return Ok((caps.supports_byte_range, hash_algorithms, all));
        }
        if !cursors.insert(token.clone()) {
            break;
        }
    }
    Err("incomplete storage listing".into())
}
