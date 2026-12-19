//! Fill missing titles on detail reads. Batch sync never fans out per show.

use std::collections::HashMap;
use std::time::Duration;

use suyori_config::InfraBackendKind;
use suyori_contracts::suyori::common::v1::ExternalId;
use suyori_contracts::suyori::plugin::v1::{
    GetEpisodesMetadataRequest, GetMetadataCapabilitiesRequest, MetadataPluginServiceClient,
};
use suyori_domain::media::{CanonicalEpisode, CanonicalMedia, MediaDomain};
use suyori_infra::{DistributedCache, postgres::PostgresCache};

use crate::api::conversions::{deterministic_episode_uuid, proto_episode_to_canonical};
use crate::ops::to_proto_domain;
use crate::registry::PluginRegistry;
use crate::state::CoreState;

pub(super) async fn enrich(
    state: &CoreState,
    media: &CanonicalMedia,
    episodes: &mut Vec<CanonicalEpisode>,
) {
    if media.domain == MediaDomain::Movie
        || media.external_ids.is_empty()
        || (!episodes.is_empty() && episodes.iter().all(|ep| !ep.titles.is_empty()))
    {
        return;
    }
    let cfg = &state.effective_config.config;
    let key = format!("episode-titles:{}", media.canonical_id);
    let cache = state
        .store
        .pg_pool()
        .filter(|_| cfg.infrastructure.distributed_cache.backend == InfraBackendKind::Postgres)
        .map(|pool| PostgresCache::new(pool.clone()));
    if let Some(cache) = &cache
        && matches!(cache.get(&key).await, Ok(Some(_)))
    {
        return;
    }

    let mut plugins = state.plugins.by_category("metadata");
    if let Some(order) = cfg
        .metadata
        .domain_precedence
        .get(media.domain.as_str())
        .and_then(|m| m.get("episodes"))
    {
        plugins.sort_by_key(|p| {
            order
                .iter()
                .position(|id| id == &p.config.id)
                .unwrap_or(usize::MAX)
        });
    }

    let mut updates = Vec::new();
    let mut success = false;
    for plugin in plugins {
        let Ok(fetched) = fetch(state, media, &plugin.config.id).await else {
            continue;
        };
        success = true;
        if episodes.is_empty() {
            episodes.extend(fetched);
            updates.extend(episodes.iter().cloned());
        } else {
            let slots: HashMap<_, _> = fetched
                .into_iter()
                .filter(|e| !e.titles.is_empty())
                .map(|e| (slot(media.domain, &e), e))
                .collect();
            for episode in episodes.iter_mut().filter(|e| e.titles.is_empty()) {
                if let Some(matched) = slots.get(&slot(media.domain, episode)) {
                    episode.titles.clone_from(&matched.titles);
                    updates.push(episode.clone());
                }
            }
        }
        if !episodes.is_empty() && episodes.iter().all(|ep| !ep.titles.is_empty()) {
            break;
        }
    }
    if !updates.is_empty() {
        // Only one row per ID even when a second provider filled a partial first response.
        let mut by_id = HashMap::new();
        for ep in updates {
            by_id.insert(ep.canonical_episode_id, ep);
        }
        let changes: Vec<_> = by_id.into_values().collect();
        if state
            .store
            .cache_episode_titles(media.canonical_id, &changes)
            .await
            .is_err()
        {
            tracing::warn!("failed to cache missing episode titles");
            return;
        }
    }
    // Bound repeat lookups for incomplete provider catalogs. Failures remain retryable.
    if success && let Some(cache) = cache {
        let ttl = Duration::from_secs(cfg.metadata.cache_ttl_seconds.clamp(1, 86400));
        let _ = cache.set(&key, vec![], ttl, Duration::ZERO).await;
    }
}

fn slot(
    domain: MediaDomain,
    ep: &CanonicalEpisode,
) -> (suyori_domain::media::EpisodeKind, Option<u32>, u32) {
    let season = match domain {
        MediaDomain::Anime => Some(ep.season_number.unwrap_or(1)),
        _ => ep.season_number,
    };
    (ep.kind, season, ep.episode_number)
}

async fn fetch(
    state: &CoreState,
    media: &CanonicalMedia,
    plugin: &str,
) -> Result<Vec<CanonicalEpisode>, ()> {
    let domain = to_proto_domain(media.domain);
    let ids: Vec<_> = media
        .external_ids
        .iter()
        .filter(|id| id.domain == media.domain)
        .map(|id| ExternalId {
            provider: id.provider.clone(),
            value: id.value.clone(),
            domain: domain.into(),
            confidence: id.confidence,
            source_plugin_id: id.source_plugin_id.clone(),
            ..Default::default()
        })
        .collect();

    let rows = state
        .plugins
        .execute_guarded(plugin, |config| async move {
            let http = PluginRegistry::http_client_for(&config)?;
            let client = MetadataPluginServiceClient::new(http, config);
            let caps = client
                .get_metadata_capabilities(GetMetadataCapabilitiesRequest::default())
                .await
                .map_err(|_| "metadata capabilities unavailable".to_string())?
                .into_view()
                .to_owned_message()
                .capabilities;
            if !caps.supports_episodes || !caps.supported_domains.contains(&domain.into()) {
                return Ok(None);
            }
            let Some(id) = ids.into_iter().find(|id| {
                caps.supported_id_providers
                    .iter()
                    .any(|p| p.eq_ignore_ascii_case(&id.provider))
            }) else {
                return Ok(None);
            };
            let response = client
                .get_episodes_metadata(GetEpisodesMetadataRequest {
                    external_id: Some(id).into(),
                    preferred_languages: vec!["en".into(), "ja".into()],
                    ..Default::default()
                })
                .await
                .map_err(|_| "episode metadata unavailable".to_string())?;
            Ok(Some(response.into_view().to_owned_message().episodes))
        })
        .await
        .map_err(|_| ())?
        .ok_or(())?;

    let mut result = Vec::new();
    for raw in rows {
        if raw.episode_ref.episode_number == 0 || raw.episode_ref.episode_number > i32::MAX as u32 {
            continue;
        }
        let mut ep = proto_episode_to_canonical(media.canonical_id, &raw);
        ep.canonical_episode_id = deterministic_episode_uuid(
            media.canonical_id,
            ep.kind,
            ep.season_number,
            ep.episode_number,
        );
        ep.titles.retain(|title| !title.value.trim().is_empty());
        result.push(ep);
    }
    Ok(result)
}
