//! Canonical media metadata ingestion (batched + single-item) and placeholder healing.

use std::collections::{HashMap, HashSet};

use suyori_contracts::buffa::EnumValue;
use suyori_contracts::suyori::common::v1::{ExternalId, MediaDomain as ProtoMediaDomain};
use suyori_contracts::suyori::plugin::v1::MediaMetadata as ProtoMediaMetadata;
use suyori_domain::media::{
    CanonicalEpisode, CanonicalMedia, EpisodeKind, ExternalId as DomainExternalId, MediaDomain,
    ReleaseStatus,
};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::ops::to_proto_domain;
mod single;
pub use single::resolve_or_ingest_media;
#[cfg(test)]
mod tests;
use crate::state::CoreState;

use super::super::conversions::{
    deterministic_episode_uuid, proto_domain_to_domain, proto_metadata_to_canonical,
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
    ingest_batch(state, domain, ext_ids, false).await
}

/// Discovery never substitutes a provider ID for missing title metadata.
pub(crate) async fn hydrate_catalog(
    state: &CoreState,
    domain: MediaDomain,
    ext_ids: &[ExternalId],
) -> Result<Vec<Uuid>, String> {
    let resolved = ingest_batch(state, domain, ext_ids, true).await?;
    let mut ids = Vec::new();
    let mut seen = HashSet::new();
    for ext in ext_ids {
        let id = *resolved
            .get(&(ext.provider.to_ascii_lowercase(), ext.value.clone()))
            .ok_or("missing catalog metadata")?;
        if seen.insert(id) {
            ids.push(id)
        }
    }
    Ok(ids)
}

pub(super) fn in_domain(id: &ExternalId, domain: MediaDomain) -> bool {
    proto_domain_to_domain(id.domain) == Some(domain)
        && !id.provider.trim().is_empty()
        && !id.value.trim().is_empty()
}

pub(crate) fn valid_metadata(meta: &ProtoMediaMetadata, domain: MediaDomain) -> bool {
    proto_domain_to_domain(meta.domain) == Some(domain)
        && !meta.external_ids.is_empty()
        && meta.external_ids.iter().all(|id| in_domain(id, domain))
        && meta
            .titles
            .iter()
            .any(|title| !title.value.trim().is_empty())
}

async fn ingest_batch(
    state: &CoreState,
    domain: MediaDomain,
    ext_ids: &[ExternalId],
    catalog: bool,
) -> Result<HashMap<(String, String), Uuid>, String> {
    let mut resolved: HashMap<(String, String), Uuid> = HashMap::new();
    if ext_ids.is_empty() {
        return Ok(resolved);
    }

    let mut seen_keys: HashSet<(String, String)> = HashSet::new();
    let mut pending: Vec<PendingIngest> = Vec::new();

    for ext_id in ext_ids {
        if !in_domain(ext_id, domain) {
            return Err("invalid identifier domain".into());
        }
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
        let (final_media, episodes) = if let Some((pid, meta)) =
            item.fetched_meta.filter(|(_, m)| valid_metadata(m, domain))
        {
            let mut m = proto_metadata_to_canonical(canonical_id, &meta, &pid);
            normalize_canonical_domain(&mut m, domain);
            merge_proto_external_ids(&mut m, &item.all_ext_ids, domain, &pid);

            let episodes = match m.total_episodes {
                Some(total)
                    if !catalog
                        && domain == MediaDomain::Anime
                        && total > 0
                        && total <= MAX_SYNTHESIZED_EPISODES =>
                {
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
        } else if catalog {
            return Err("incomplete catalog metadata".into());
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
