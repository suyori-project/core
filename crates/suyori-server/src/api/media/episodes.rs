//! Hydrate detailed episodes lazily in policy order. Never fan out a bulk import per title.

use std::collections::HashMap;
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
    let complete = !episodes.is_empty() && episodes.iter().all(|ep| !ep.titles.is_empty());
    if ordered.is_empty() || (complete && order.is_empty()) {
        return;
    }
    let key = format!(
        "episode-titles:{}:{}",
        media.canonical_id,
        ordered.join(",")
    );
    if matches!(state.cache.get(&key).await, Ok(Some(_))) {
        return;
    }

    let Ok(mut origins) = state.store.episode_origins(media.canonical_id).await else {
        tracing::warn!("episode provenance unavailable");
        return;
    };
    // Existing titles without a recorded provider are never overwritten.
    let needs_upgrade = |origins: &HashMap<_, _>, preferred: &[String]| {
        origins.values().any(|origin| preferred.contains(origin))
    };
    if complete && !needs_upgrade(&origins, &ordered[1..]) {
        return;
    }
    let Ok(numbering) = state.store.numbering(media.canonical_id).await else {
        tracing::warn!("episode numbering unavailable");
        return;
    };
    let mut success = false;
    let mut retry = false;
    for (idx, pid) in ordered.iter().enumerate() {
        let lower = &ordered[idx + 1..];
        if !episodes.is_empty()
            && episodes.iter().all(|ep| !ep.titles.is_empty())
            && !needs_upgrade(&origins, lower)
        {
            break;
        }
        let Ok(fetched) = fetch(state, media, pid, &numbering).await else {
            retry |= order.contains(pid);
            continue;
        };
        if fetched.is_empty() {
            continue;
        }
        let mut updated = Vec::new();
        let mut slots: HashMap<_, _> = episodes
            .iter()
            .enumerate()
            .map(|(i, e)| (slot(media.domain, e), i))
            .collect();
        for mut incoming in fetched {
            let position = slot(media.domain, &incoming);
            if let Some(index) = slots.get(&position) {
                let ep = &mut episodes[*index];
                if incoming.titles.is_empty()
                    || (!ep.titles.is_empty()
                        && !origins
                            .get(&ep.canonical_episode_id)
                            .is_some_and(|source| lower.contains(source)))
                {
                    continue;
                }
                ep.titles = std::mem::take(&mut incoming.titles);
                ep.aired_at = incoming.aired_at.or(ep.aired_at);
                ep.runtime_seconds = incoming.runtime_seconds.or(ep.runtime_seconds);
                updated.push(ep.clone());
            } else if !success {
                // A tracker import may contain only watched rows. The first
                // responding provider supplies the missing structural slots.
                slots.insert(position, episodes.len());
                updated.push(incoming.clone());
                episodes.push(incoming);
            }
        }
        success = true;
        if !updated.is_empty() {
            if state
                .store
                .cache_episode_titles(media.canonical_id, &updated, pid, lower)
                .await
                .is_err()
            {
                tracing::warn!("failed to cache episode metadata");
                return;
            }
            for ep in updated {
                origins.insert(ep.canonical_episode_id, pid.clone());
            }
        }
    }
    if success {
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
            let Some(id) = caps
                .supported_id_providers
                .iter()
                .find_map(|p| ids.iter().find(|id| p.eq_ignore_ascii_case(&id.provider)))
            else {
                return Ok(None);
            };
            let native = ProviderId::new(&id.provider, &id.value);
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
        if raw.episode_ref.episode_number == 0 || raw.episode_ref.episode_number > i32::MAX as u32 {
            continue;
        }
        let mut ep = proto_episode_to_canonical(media.canonical_id, &raw);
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
