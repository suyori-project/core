//! Canonical media metadata ingestion (batched + single-item) and placeholder healing.

use std::collections::{HashMap, HashSet};

use suyori_contracts::buffa::{EnumValue, MessageField};
use suyori_contracts::suyori::common::v1::{ExternalId, MediaDomain as ProtoMediaDomain};
use suyori_contracts::suyori::plugin::v1::{
    GetEpisodesMetadataRequest, GetMediaMetadataRequest, MappingPluginServiceClient,
    MediaMetadata as ProtoMediaMetadata, MetadataPluginServiceClient, ResolveIdsRequest,
};
use suyori_domain::media::{
    CanonicalEpisode, CanonicalMedia, EpisodeKind, ExternalId as DomainExternalId, MediaDomain,
    ReleaseStatus,
};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::ops::to_proto_domain;
use crate::registry::PluginRegistry;
use crate::state::CoreState;

use super::super::conversions::{
    deterministic_episode_uuid, proto_episode_to_canonical, proto_metadata_to_canonical,
};
use super::ingest_rpc::{enrich_pending_with_mappers, fetch_pending_metadata_batches};

pub(super) const METADATA_BATCH_SIZE: usize = 50;
const MAX_SYNTHESIZED_EPISODES: u32 = 2000;

pub(super) struct PendingIngest {
    pub(super) key: (String, String),
    pub(super) primary_ext: ExternalId,
    pub(super) existing_id: Option<Uuid>,
    pub(super) all_ext_ids: Vec<ExternalId>,
    pub(super) resolved_id: Option<Uuid>,
    pub(super) fetched_meta: Option<(String, ProtoMediaMetadata)>,
}

/// Resolve a batch of external IDs to canonical media UUIDs, healing placeholder records and
/// querying configured metadata plugins via `BatchGetMediaMetadata` in chunks of up to 50.
pub async fn resolve_or_ingest_media_batch(
    state: &CoreState,
    domain: MediaDomain,
    ext_ids: &[ExternalId],
) -> Result<HashMap<(String, String), Uuid>, String> {
    let mut resolved: HashMap<(String, String), Uuid> = HashMap::new();
    if ext_ids.is_empty() {
        return Ok(resolved);
    }

    let mut seen_keys: HashSet<(String, String)> = HashSet::new();
    let mut pending: Vec<PendingIngest> = Vec::new();

    for ext_id in ext_ids {
        let provider = ext_id.provider.to_ascii_lowercase();
        let key = (provider.clone(), ext_id.value.clone());
        if !seen_keys.insert(key.clone()) {
            continue;
        }
        let normalized_ext = ensure_ext_id_domain(ext_id, domain);

        if let Some(existing) = state
            .store
            .find_media_by_external_id(&provider, domain, &ext_id.value)
            .await?
        {
            match state.store.get_media(existing).await? {
                Some(existing_media)
                    if is_placeholder_media(&existing_media, &provider, &ext_id.value) =>
                {
                    let mut all_ext_ids = vec![normalized_ext.clone()];
                    merge_stored_external_ids(&mut all_ext_ids, &existing_media);
                    pending.push(PendingIngest {
                        key,
                        primary_ext: normalized_ext,
                        existing_id: Some(existing),
                        all_ext_ids,
                        resolved_id: None,
                        fetched_meta: None,
                    });
                }
                Some(_) => {
                    resolved.insert(key, existing);
                }
                None => {
                    pending.push(PendingIngest {
                        key,
                        primary_ext: normalized_ext.clone(),
                        existing_id: Some(existing),
                        all_ext_ids: vec![normalized_ext],
                        resolved_id: None,
                        fetched_meta: None,
                    });
                }
            }
        } else {
            pending.push(PendingIngest {
                key,
                primary_ext: normalized_ext.clone(),
                existing_id: None,
                all_ext_ids: vec![normalized_ext],
                resolved_id: None,
                fetched_meta: None,
            });
        }
    }

    if pending.is_empty() {
        return Ok(resolved);
    }

    // 1. Enrich missing/placeholder external IDs through configured `mapping` plugins (best-effort).
    enrich_pending_with_mappers(state, domain, &mut pending, &mut resolved).await?;

    // 2. Fetch canonical metadata in batches from configured `metadata` plugins (best-effort).
    fetch_pending_metadata_batches(state, domain, &mut pending).await;

    // 3. Persist resolved metadata (synthesizing numbered episodes when empty) or placeholder fallback.
    let mut batch_ext_to_canonical: HashMap<(String, String), Uuid> = HashMap::new();
    for item in pending {
        if let Some(cid) = item.resolved_id {
            resolved.insert(item.key, cid);
            continue;
        }

        if item.existing_id.is_none()
            && let Some(&already_cid) = item.all_ext_ids.iter().find_map(|ext| {
                batch_ext_to_canonical.get(&(ext.provider.to_ascii_lowercase(), ext.value.clone()))
            })
        {
            resolved.insert(item.key, already_cid);
            continue;
        }

        let canonical_id = item.existing_id.unwrap_or_else(Uuid::now_v7);
        let (final_media, episodes) = if let Some((pid, meta)) = item.fetched_meta {
            let mut m = proto_metadata_to_canonical(canonical_id, &meta, &pid);
            normalize_canonical_domain(&mut m, domain);
            merge_proto_external_ids(&mut m, &item.all_ext_ids, domain, &pid);

            let episodes = match m.total_episodes {
                Some(total) if total > 0 && total <= MAX_SYNTHESIZED_EPISODES => {
                    let has_existing = if item.existing_id.is_some() {
                        !state
                            .store
                            .list_episodes(canonical_id)
                            .await
                            .unwrap_or_default()
                            .is_empty()
                    } else {
                        false
                    };
                    if has_existing {
                        Vec::new()
                    } else {
                        synthesize_regular_episodes(canonical_id, total, m.runtime_seconds)
                    }
                }
                _ => Vec::new(),
            };
            (m, episodes)
        } else {
            let m =
                build_placeholder_media(canonical_id, domain, &item.primary_ext, &item.all_ext_ids);
            (m, Vec::new())
        };

        for ext in &final_media.external_ids {
            batch_ext_to_canonical.insert(
                (ext.provider.to_ascii_lowercase(), ext.value.clone()),
                canonical_id,
            );
        }
        batch_ext_to_canonical.insert(item.key.clone(), canonical_id);

        state
            .store
            .upsert_canonical_media(final_media, episodes)
            .await?;
        resolved.insert(item.key, canonical_id);
    }

    Ok(resolved)
}

/// Resolve an external ID to an existing canonical media UUID or ingest fresh metadata + episodes.
pub async fn resolve_or_ingest_media(
    state: &CoreState,
    domain: MediaDomain,
    ext_id: &ExternalId,
) -> Result<Uuid, String> {
    let provider = ext_id.provider.to_ascii_lowercase();
    let normalized_ext = ensure_ext_id_domain(ext_id, domain);
    let mut existing_placeholder_id: Option<Uuid> = None;
    let mut all_ext_ids = vec![normalized_ext.clone()];

    if let Some(existing) = state
        .store
        .find_media_by_external_id(&provider, domain, &ext_id.value)
        .await?
    {
        match state.store.get_media(existing).await? {
            Some(existing_media)
                if is_placeholder_media(&existing_media, &provider, &ext_id.value) =>
            {
                existing_placeholder_id = Some(existing);
                merge_stored_external_ids(&mut all_ext_ids, &existing_media);
            }
            Some(_) => return Ok(existing),
            None => {
                existing_placeholder_id = Some(existing);
            }
        }
    }

    // 1. Enrich external IDs through configured `mapping` plugins (best-effort).
    for mapper in state.plugins.by_category("mapping") {
        let pid = mapper.config.id.clone();
        let query_id = normalized_ext.clone();
        if let Ok(resolved) = state
            .plugins
            .execute_guarded(&pid, |cfg| async move {
                let http = PluginRegistry::http_client_for(&cfg)?;
                let client = MappingPluginServiceClient::new(http, cfg);
                let resp = client
                    .resolve_ids(ResolveIdsRequest {
                        source: MessageField::some(query_id),
                        ..Default::default()
                    })
                    .await
                    .map_err(|e| e.to_string())?;
                Ok(resp
                    .into_view()
                    .to_owned_message()
                    .result
                    .into_option()
                    .map(|r| r.resolved)
                    .unwrap_or_default())
            })
            .await
        {
            for r in resolved {
                let r_provider = r.provider.to_ascii_lowercase();
                if let Ok(Some(existing)) = state
                    .store
                    .find_media_by_external_id(&r_provider, domain, &r.value)
                    .await
                    && existing_placeholder_id != Some(existing)
                {
                    match state.store.get_media(existing).await? {
                        Some(existing_media)
                            if is_placeholder_media(&existing_media, &r_provider, &r.value) =>
                        {
                            existing_placeholder_id.get_or_insert(existing);
                        }
                        Some(_) => return Ok(existing),
                        None => {}
                    }
                }
                push_unique_ext_id(&mut all_ext_ids, ensure_ext_id_domain(&r, domain));
            }
        }
    }

    let canonical_id = existing_placeholder_id.unwrap_or_else(Uuid::now_v7);
    let mut canonical: Option<CanonicalMedia> = None;
    let mut episodes: Vec<CanonicalEpisode> = Vec::new();

    // 2. Fetch canonical metadata & episodes from configured `metadata` plugins (best-effort).
    'meta_ingest: for meta_plugin in state.plugins.by_category("metadata") {
        let pid = meta_plugin.config.id.clone();
        for ext_candidate in &all_ext_ids {
            let ext_for_meta = ext_candidate.clone();
            if let Ok(Some(meta)) = state
                .plugins
                .execute_guarded(&pid, |cfg| async move {
                    let http = PluginRegistry::http_client_for(&cfg)?;
                    let client = MetadataPluginServiceClient::new(http, cfg);
                    let resp = client
                        .get_media_metadata(GetMediaMetadataRequest {
                            external_id: MessageField::some(ext_for_meta),
                            preferred_languages: vec!["en".into(), "ja".into()],
                            ..Default::default()
                        })
                        .await
                        .map_err(|e| e.to_string())?;
                    Ok(resp.into_view().to_owned_message().metadata.into_option())
                })
                .await
            {
                let mut m = proto_metadata_to_canonical(canonical_id, &meta, &pid);
                normalize_canonical_domain(&mut m, domain);
                merge_proto_external_ids(&mut m, &all_ext_ids, domain, &pid);
                canonical = Some(m);

                let ext_for_eps = ext_candidate.clone();
                if let Ok(ep_list) = state
                    .plugins
                    .execute_guarded(&pid, |cfg| async move {
                        let http = PluginRegistry::http_client_for(&cfg)?;
                        let client = MetadataPluginServiceClient::new(http, cfg);
                        let resp = client
                            .get_episodes_metadata(GetEpisodesMetadataRequest {
                                external_id: MessageField::some(ext_for_eps),
                                preferred_languages: vec!["en".into(), "ja".into()],
                                ..Default::default()
                            })
                            .await
                            .map_err(|e| e.to_string())?;
                        Ok(resp.into_view().to_owned_message().episodes)
                    })
                    .await
                {
                    episodes = ep_list
                        .iter()
                        .map(|ep| proto_episode_to_canonical(canonical_id, ep))
                        .collect();
                }
                break 'meta_ingest;
            }
        }
    }

    // 3. Fallback minimal canonical record if metadata plugins are offline (availability resilience).
    let final_media = canonical.unwrap_or_else(|| {
        build_placeholder_media(canonical_id, domain, &normalized_ext, &all_ext_ids)
    });

    state
        .store
        .upsert_canonical_media(final_media, episodes)
        .await?;
    Ok(canonical_id)
}

pub(super) fn is_placeholder_media(media: &CanonicalMedia, provider: &str, value: &str) -> bool {
    if !media.artwork.is_empty() || !media.synopses.is_empty() {
        return false;
    }
    if media
        .primary_title
        .eq_ignore_ascii_case(&format!("{provider}:{value}"))
    {
        return true;
    }
    media.external_ids.iter().any(|e| {
        media
            .primary_title
            .eq_ignore_ascii_case(&format!("{}:{}", e.provider, e.value))
    })
}

fn synthesize_regular_episodes(
    canonical_media_id: Uuid,
    total_episodes: u32,
    runtime_seconds: Option<u32>,
) -> Vec<CanonicalEpisode> {
    (1..=total_episodes)
        .map(|n| CanonicalEpisode {
            canonical_episode_id: deterministic_episode_uuid(
                canonical_media_id,
                EpisodeKind::Regular,
                Some(1),
                n,
            ),
            canonical_media_id,
            kind: EpisodeKind::Regular,
            season_number: Some(1),
            episode_number: n,
            absolute_number: Some(n),
            titles: Vec::new(),
            aired_at: None,
            runtime_seconds,
        })
        .collect()
}

fn build_placeholder_media(
    canonical_id: Uuid,
    domain: MediaDomain,
    primary_ext: &ExternalId,
    all_ext_ids: &[ExternalId],
) -> CanonicalMedia {
    CanonicalMedia {
        canonical_id,
        domain,
        anime_format: None,
        release_status: ReleaseStatus::Unknown,
        primary_title: format!("{}:{}", primary_ext.provider, primary_ext.value),
        titles: Vec::new(),
        synopses: Vec::new(),
        release_year: None,
        started_at: None,
        ended_at: None,
        total_episodes: None,
        runtime_seconds: None,
        genres: Vec::new(),
        tags: Vec::new(),
        studios: Vec::new(),
        community_score: None,
        artwork: Vec::new(),
        is_adult: false,
        franchise_root_id: None,
        external_ids: all_ext_ids
            .iter()
            .map(|e| DomainExternalId {
                provider: e.provider.to_ascii_lowercase(),
                domain,
                value: e.value.clone(),
                confidence: 1.0,
                source_plugin_id: "library_sync".into(),
            })
            .collect(),
        relations: Vec::new(),
        updated_at: OffsetDateTime::now_utc(),
    }
}

fn normalize_canonical_domain(media: &mut CanonicalMedia, domain: MediaDomain) {
    media.domain = domain;
    if domain != MediaDomain::Anime {
        media.anime_format = None;
    }
    for ext in &mut media.external_ids {
        ext.domain = domain;
    }
}

fn merge_proto_external_ids(
    media: &mut CanonicalMedia,
    all_ext_ids: &[ExternalId],
    domain: MediaDomain,
    source_plugin_id: &str,
) {
    for ext in all_ext_ids {
        if !media
            .external_ids
            .iter()
            .any(|e| e.provider.eq_ignore_ascii_case(&ext.provider) && e.value == ext.value)
        {
            media.external_ids.push(DomainExternalId {
                provider: ext.provider.to_ascii_lowercase(),
                domain,
                value: ext.value.clone(),
                confidence: if ext.confidence > 0.0 {
                    ext.confidence
                } else {
                    1.0
                },
                source_plugin_id: source_plugin_id.to_owned(),
            });
        }
    }
}

fn merge_stored_external_ids(target: &mut Vec<ExternalId>, media: &CanonicalMedia) {
    for ext in &media.external_ids {
        push_unique_ext_id(
            target,
            ExternalId {
                provider: ext.provider.clone(),
                domain: EnumValue::from(to_proto_domain(ext.domain)),
                value: ext.value.clone(),
                confidence: ext.confidence,
                ..Default::default()
            },
        );
    }
}

pub(super) fn push_unique_ext_id(list: &mut Vec<ExternalId>, candidate: ExternalId) {
    if !list
        .iter()
        .any(|e| e.provider.eq_ignore_ascii_case(&candidate.provider) && e.value == candidate.value)
    {
        list.push(candidate);
    }
}

pub(super) fn ensure_ext_id_domain(ext: &ExternalId, domain: MediaDomain) -> ExternalId {
    let mut cloned = ext.clone();
    if matches!(
        cloned.domain.as_known(),
        None | Some(ProtoMediaDomain::MEDIA_DOMAIN_UNSPECIFIED)
    ) {
        cloned.domain = EnumValue::from(to_proto_domain(domain));
    }
    cloned
}

#[cfg(test)]
mod tests {
    use super::*;
    use suyori_domain::media::{Artwork, LocalizedText};

    fn sample_placeholder(provider: &str, value: &str) -> CanonicalMedia {
        let primary = ExternalId {
            provider: provider.into(),
            domain: EnumValue::from(to_proto_domain(MediaDomain::Anime)),
            value: value.into(),
            confidence: 1.0,
            ..Default::default()
        };
        build_placeholder_media(
            Uuid::now_v7(),
            MediaDomain::Anime,
            &primary,
            std::slice::from_ref(&primary),
        )
    }

    #[test]
    fn placeholder_detection_identifies_minimal_fallback_only() {
        let placeholder = sample_placeholder("anilist", "154587");
        assert!(is_placeholder_media(&placeholder, "anilist", "154587"));
        assert!(is_placeholder_media(&placeholder, "AniList", "154587"));

        let mut with_title = placeholder.clone();
        with_title.primary_title = "Frieren: Beyond Journey's End".into();
        assert!(!is_placeholder_media(&with_title, "anilist", "154587"));

        let mut with_artwork = placeholder.clone();
        with_artwork.artwork.push(Artwork {
            kind: "poster".into(),
            url: "https://img.example.invalid/poster.jpg".into(),
            width: Some(460),
            height: Some(650),
            language: "en".into(),
            source_plugin_id: "metadata_mock".into(),
        });
        assert!(!is_placeholder_media(&with_artwork, "anilist", "154587"));

        let mut with_synopsis = placeholder;
        with_synopsis.synopses.push(LocalizedText {
            language: "en".into(),
            value: "A journey after the demon king falls.".into(),
        });
        assert!(!is_placeholder_media(&with_synopsis, "anilist", "154587"));
    }

    #[test]
    fn synthesize_regular_episodes_generates_deterministic_numbered_entries() {
        let media_id = Uuid::now_v7();
        let eps_a = synthesize_regular_episodes(media_id, 3, Some(1440));
        let eps_b = synthesize_regular_episodes(media_id, 3, Some(1440));

        assert_eq!(eps_a.len(), 3);
        assert_eq!(eps_a, eps_b);
        for (idx, ep) in eps_a.iter().enumerate() {
            let n = (idx + 1) as u32;
            assert_eq!(ep.canonical_media_id, media_id);
            assert_eq!(ep.kind, EpisodeKind::Regular);
            assert_eq!(ep.season_number, Some(1));
            assert_eq!(ep.episode_number, n);
            assert_eq!(ep.absolute_number, Some(n));
            assert_eq!(ep.runtime_seconds, Some(1440));
        }
    }
}
