//! One batched ingestion path for tracker deltas, catalog pages, search and individual lookups.

use std::collections::{BTreeMap, HashMap, HashSet};

use suyori_contracts::buffa::EnumValue;
use suyori_contracts::suyori::common::v1::ExternalId;
use suyori_contracts::suyori::plugin::v1::MediaMetadata as ProtoMediaMetadata;
use suyori_domain::media::{
    CanonicalEpisode, CanonicalMedia, EpisodeKind, ExternalId as DomainExternalId, MediaDomain,
    ReleaseStatus,
    numbering::{EpisodeOffset, ProviderId},
};
use time::OffsetDateTime;
use uuid::Uuid;

use super::super::conversions::{deterministic_episode_uuid, proto_domain_to_domain};
use super::ingest_rpc::{enrich_pending_with_mappers, fetch_pending_metadata_batches};
use crate::ops::to_proto_domain;
use crate::state::CoreState;
use crate::store::media_pg::{MetadataRecord, Source};

mod identity;
pub(super) use identity::push_unique_ext_id;
use identity::*;
mod merge;
pub(super) use merge::source;
mod single;
pub use single::resolve_or_ingest_media;
#[cfg(test)]
mod tests;

pub(super) const METADATA_BATCH_SIZE: usize = 50;
const MAX_SYNTHESIZED_EPISODES: u32 = 2000;
type Key = (String, String);
type Resolved = HashMap<Key, Uuid>;
type Hit = (String, ProtoMediaMetadata);

pub(super) fn key(id: &ExternalId) -> Key {
    (id.provider.to_ascii_lowercase(), id.value.clone())
}
pub(super) fn provider_id(id: &ExternalId) -> ProviderId {
    ProviderId::new(&id.provider, &id.value)
}

pub(super) struct PendingIngest {
    pub(super) primary_ext: ExternalId,
    pub(super) all_ext_ids: Vec<ExternalId>,
    pub(super) rules: Vec<EpisodeOffset>,
    pub(super) blocked: HashSet<ProviderId>,
    pub(super) sources: BTreeMap<String, Source>,
    pub(super) plugin_native_providers: BTreeMap<String, String>,
    pub(super) incomplete: bool,
    current: Option<CanonicalMedia>,
    previous: Option<MetadataRecord>,
    hit: Option<Hit>,
}

impl PendingIngest {
    pub(super) fn new(primary_ext: ExternalId, hit: Option<Hit>) -> Self {
        let mut all_ext_ids = vec![primary_ext.clone()];
        if let Some((pid, meta)) = &hit {
            for mut id in meta.external_ids.clone() {
                id.source_plugin_id.clone_from(pid);
                push_unique_ext_id(&mut all_ext_ids, id);
            }
        }
        Self {
            primary_ext,
            all_ext_ids,
            hit,
            current: None,
            previous: None,
            rules: Vec::new(),
            blocked: HashSet::new(),
            sources: BTreeMap::new(),
            plugin_native_providers: BTreeMap::new(),
            incomplete: false,
        }
    }

    async fn lookup(&mut self, state: &CoreState, domain: MediaDomain) -> Result<(), String> {
        let mut found = self.current.as_ref().map(|m| m.canonical_id);
        for ext in &self.all_ext_ids {
            if self.blocked.contains(&provider_id(ext)) {
                continue;
            }
            if let Some(id) = state
                .store
                .find_media_by_external_id(&ext.provider.to_ascii_lowercase(), domain, &ext.value)
                .await?
            {
                if found.is_some_and(|old| old != id) {
                    return Err("ambiguous canonical identifiers".into());
                }
                found = Some(id);
            }
        }
        if let Some(id) = found
            && self.current.is_none()
        {
            let media = state
                .store
                .get_media(id)
                .await?
                .filter(|m| m.domain == domain)
                .ok_or("invalid canonical media")?;
            merge_stored_external_ids(&mut self.all_ext_ids, &media);
            self.previous = state.store.metadata_record(id).await?;
            self.current = Some(media);
        }
        Ok(())
    }
    fn fresh(&self, config_key: &str) -> Option<Uuid> {
        let current = self.current.as_ref()?;
        let record = self.previous.as_ref()?;
        (record.config_key == config_key
            && record.refresh_after > OffsetDateTime::now_utc()
            && !is_placeholder_media(current, &self.primary_ext.provider, &self.primary_ext.value)
            && self.all_ext_ids.iter().all(|id| {
                current.external_ids.iter().any(|ext| {
                    ext.provider.eq_ignore_ascii_case(&id.provider) && ext.value == id.value
                })
            }))
        .then_some(current.canonical_id)
    }
}

/// Bulk sync never requests one episode list per imported title.
pub async fn resolve_or_ingest_media_batch(
    state: &CoreState,
    domain: MediaDomain,
    ext_ids: &[ExternalId],
) -> Result<HashMap<(String, String), Uuid>, String> {
    ingest_batch(state, domain, ext_ids, false, HashMap::new()).await
}

pub(crate) async fn hydrate_search(
    state: &CoreState,
    domain: MediaDomain,
    hits: Vec<Hit>,
) -> Result<Vec<Uuid>, String> {
    let mut fallback = HashMap::new();
    let mut ids = Vec::new();
    for (pid, hit) in hits {
        if !valid_metadata(&hit, domain) {
            continue;
        }
        let Some(primary) = hit.external_ids.first() else {
            continue;
        };
        let mut primary = primary.clone();
        primary.source_plugin_id.clone_from(&pid);
        fallback.entry(key(&primary)).or_insert((pid, hit));
        ids.push(primary);
    }
    ordered(
        &ids,
        ingest_batch(state, domain, &ids, true, fallback).await?,
    )
}

/// Discovery never substitutes a provider ID for missing title metadata.
pub(crate) async fn hydrate_catalog(
    state: &CoreState,
    domain: MediaDomain,
    ext_ids: &[ExternalId],
) -> Result<Vec<Uuid>, String> {
    ordered(
        ext_ids,
        ingest_batch(state, domain, ext_ids, true, HashMap::new()).await?,
    )
}

fn ordered(ext_ids: &[ExternalId], resolved: Resolved) -> Result<Vec<Uuid>, String> {
    let mut ids = Vec::new();
    let mut seen = HashSet::new();
    for ext in ext_ids {
        let id = *resolved.get(&key(ext)).ok_or("missing catalog metadata")?;
        if seen.insert(id) {
            ids.push(id);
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
    discovery: bool,
    mut hits: HashMap<Key, Hit>,
) -> Result<Resolved, String> {
    let mut resolved = Resolved::new();
    if ext_ids.is_empty() {
        return Ok(resolved);
    }
    let config_key = merge::config_key(state)?;
    let mut pending = Vec::new();
    let mut seen = HashSet::new();
    for id in ext_ids {
        if !in_domain(id, domain) {
            return Err("invalid identifier domain".into());
        }
        let k = key(id);
        if !seen.insert(k.clone()) {
            continue;
        }
        let mut item = PendingIngest::new(id.clone(), hits.remove(&k));
        item.lookup(state, domain).await?;
        if let Some(id) = item.fresh(&config_key) {
            resolved.insert(k, id);
        } else {
            pending.push(item);
        }
    }
    if pending.is_empty() {
        return Ok(resolved);
    }
    enrich_pending_with_mappers(state, domain, &mut pending).await;
    for item in &mut pending {
        if item.current.is_none() && item.all_ext_ids.len() > 1 {
            item.lookup(state, domain).await?;
        }
    }
    fetch_pending_metadata_batches(state, domain, &mut pending).await;
    for item in pending {
        let k = key(&item.primary_ext);
        let id = merge::commit(state, domain, item, discovery, &config_key).await?;
        resolved.insert(k, id);
    }
    Ok(resolved)
}
