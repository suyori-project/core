//! Hydrate detailed episodes lazily in policy order. Never fan out a bulk import per title.

use std::time::Duration;

use suyori_contracts::suyori::common::v1::ExternalId;
use suyori_contracts::suyori::plugin::v1::{
    GetEpisodesMetadataRequest, GetMetadataCapabilitiesRequest, MetadataPluginServiceClient,
};
use suyori_domain::media::{
    CanonicalEpisode, CanonicalMedia, EpisodeKind, MediaDomain,
    numbering::{Coordinate, Numbering, ProviderId},
};
use suyori_infra::DistributedCache;

use crate::api::conversions::{deterministic_episode_uuid, proto_episode_to_canonical};
use crate::ops::to_proto_domain;
use crate::registry::PluginRegistry;
use crate::state::CoreState;

pub(crate) async fn enrich(
    state: &CoreState,
    media: &CanonicalMedia,
    episodes: &mut Vec<CanonicalEpisode>,
) {
    if media.domain == MediaDomain::Movie || media.external_ids.is_empty() {
        return;
    }
    let cfg = &state.effective_config.config.metadata;
    let order = cfg
        .domain_precedence
        .get(media.domain.as_str())
        .and_then(|m| m.get("episodes"))
        .map(Vec::as_slice)
        .unwrap_or_default();
    let mut plugins = state.plugins.by_category("metadata");
    plugins.sort_by_key(|p| {
        order
            .iter()
            .position(|pid| pid == &p.config.id)
            .unwrap_or(usize::MAX)
    });
    let ordered: Vec<_> = plugins.iter().map(|p| p.config.id.clone()).collect();
    if ordered.is_empty() {
        return;
    }
    let key = format!(
        "episode-metadata:v2:{}:{}",
        media.canonical_id,
        ordered.join(",")
    );
    if matches!(state.cache.get(&key).await, Ok(Some(_))) {
        return;
    }

    let Ok(numbering) = state.store.numbering(media.canonical_id).await else {
        tracing::warn!("episode numbering unavailable");
        return;
    };
    let mut batches = Vec::new();
    let mut retry = false;
    for pid in &ordered {
        match fetch(state, media, pid, &numbering).await {
            Ok(items) if !items.is_empty() => batches.push((pid.clone(), items)),
            Err(()) => retry |= order.contains(pid),
            _ => {}
        }
    }
    if !batches.is_empty() {
        let Ok(updated) = state
            .store
            .cache_episode_metadata(media, &ordered, batches)
            .await
        else {
            tracing::warn!("failed to cache episode metadata");
            return;
        };
        *episodes = updated;
        let seconds = if retry {
            5
        } else {
            cfg.cache_ttl_seconds.clamp(1, 86400)
        };
        let _ = state
            .cache
            .set(&key, vec![], Duration::from_secs(seconds), Duration::ZERO)
            .await;
    }
}

async fn fetch(
    state: &CoreState,
    media: &CanonicalMedia,
    plugin: &str,
    numbering: &Numbering,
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

    let (native, rows) = state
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
            let ordered_providers = crate::api::sync_runtime::ordered_metadata_id_providers(&caps);
            let Some(id) = ordered_providers
                .iter()
                .find_map(|p| ids.iter().find(|id| p.eq_ignore_ascii_case(&id.provider)))
            else {
                return Ok(None);
            };
            let native_id = crate::api::sync_runtime::metadata_native_provider(&caps)
                .and_then(|native_provider| {
                    ids.iter()
                        .find(|ext| ext.provider.eq_ignore_ascii_case(&native_provider))
                })
                .unwrap_or(id);
            let native = ProviderId::new(&native_id.provider, &native_id.value);
            let response = client
                .get_episodes_metadata(GetEpisodesMetadataRequest {
                    external_id: Some(id.clone()).into(),
                    preferred_languages: vec!["en".into(), "ja".into()],
                    ..Default::default()
                })
                .await
                .map_err(|_| "episode metadata unavailable".to_string())?;
            Ok(Some((
                native,
                response.into_view().to_owned_message().episodes,
            )))
        })
        .await
        .map_err(|_| ())?
        .ok_or(())?;

    let mut result = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for raw in rows {
        let Some(ep_num) = raw.episode_ref.episode_number else {
            continue;
        };
        if ep_num > i32::MAX as u32 {
            continue;
        }
        let mut ep = proto_episode_to_canonical(media.canonical_id, &raw, media.domain, plugin);
        if ep.season_number.is_some_and(|s| s > i32::MAX as u32) {
            continue;
        }
        if ep.kind == EpisodeKind::Regular {
            let Some(position) = numbering.to_canonical(
                &native,
                Coordinate {
                    season: ep.season_number,
                    number: ep.episode_number,
                },
            ) else {
                continue;
            };
            ep.episode_number = position.number;
            ep.season_number = position.season;
            if media.domain == MediaDomain::Anime {
                ep.season_number = Some(1);
                ep.absolute_number = Some(position.number);
            } else if ep.season_number.is_none() {
                // A hierarchical row cannot be identified by an episode count.
                continue;
            }
        }
        ep.canonical_episode_id = deterministic_episode_uuid(
            media.canonical_id,
            ep.kind,
            ep.season_number,
            ep.episode_number,
        );
        ep.titles.retain(|title| !title.value.trim().is_empty());
        if seen.insert(ep.canonical_episode_id) {
            result.push(ep);
        }
    }
    Ok(result)
}
