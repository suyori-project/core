//! Probe observations live separately from indexer discovery. A rotating
//! signed URL or device change must not change the identity of a release.
use super::{Candidates, Facts, Probe, Refs};
use crate::{state::CoreState, store::ProfileRecord};
use sha2::{Digest, Sha256};
use std::{collections::HashMap, time::Duration};
use suyori_config::RankingProfileConfig;
use suyori_domain::playback::CandidateInput;
use suyori_infra::{CacheFreshness, DistributedCache, LeaseCoordinator};
use tokio::time::{sleep, timeout};
use uuid::Uuid;

pub(super) fn key(
    state: &CoreState,
    user: Uuid,
    profile: Uuid,
    refs: &Refs,
    candidates: &Candidates,
    candidate: &CandidateInput,
) -> Option<String> {
    let id = &candidate.candidate_id;
    let version = candidates.storage.get(id).map(|s| {
        let item = &s.video;
        (
            item.size_bytes,
            item.modified_at.as_option().map(|v| (v.seconds, v.nanos)),
        )
    });
    let route = candidates.releases.get(id);
    if version.is_none() && route.is_none() {
        return None;
    }
    // The option ID already binds the storage item or merged release to
    // its source. Include path-independent edition, pack and file details.
    let source = state.plugins.get(&candidate.source_plugin_id).ok()?;
    let scope = serde_json::to_vec(&(
        user,
        profile,
        &refs.media.canonical_id,
        refs.media.domain,
        refs.episode.as_ref().map(|e| &e.canonical_episode_id),
        &candidate.source_plugin_id,
        &source.config.endpoint,
        id,
        &candidate.protocol,
        candidate.size_bytes,
        &candidate.title,
        version,
        route.and_then(|r| r.matched_file.as_ref()),
    ))
    .ok()?;
    Some(format!(
        "playback:probe:v1:{}",
        hex::encode(Sha256::digest(scope))
    ))
}

fn open(state: &CoreState, key: &str, encrypted: &[u8]) -> Option<Facts> {
    if encrypted.len() > 16 * 1024 {
        return None;
    }
    let (nonce, ciphertext) = encrypted.split_at_checked(12)?;
    let data = state
        .secrets
        .cipher
        .decrypt(ciphertext, nonce, key.as_bytes())
        .ok()?;
    serde_json::from_slice(&data).ok()
}

async fn store(state: &CoreState, key: &str, facts: &Facts, ttl: Duration) -> Option<()> {
    let data = serde_json::to_vec(facts).ok()?;
    let (encrypted, mut payload) = state.secrets.cipher.encrypt(&data, key.as_bytes()).ok()?;
    payload.extend_from_slice(&encrypted);
    state
        .cache
        .set(key, payload, ttl, Duration::ZERO)
        .await
        .ok()
}

pub(in crate::api::playback) async fn hydrate(
    state: &CoreState,
    profile: &ProfileRecord,
    refs: &Refs,
    ranking: &RankingProfileConfig,
    candidates: &mut Candidates,
) {
    if ranking.discovery_cache_ttl_seconds == 0
        || state.plugins.by_category("playback_transform").is_empty()
    {
        return;
    }
    let keys: HashMap<_, _> = candidates
        .inputs
        .iter()
        .enumerate()
        .filter_map(|(index, input)| {
            key(
                state,
                profile.user_id,
                profile.profile_id,
                refs,
                candidates,
                input,
            )
            .map(|key| (key, index))
        })
        .collect();
    let names: Vec<_> = keys.keys().cloned().collect();
    // Bound read work and latency even for a large combined catalog.
    let _ = timeout(Duration::from_millis(300), async {
        for batch in names.chunks(512) {
            let Ok(results) = state.cache.get_fresh(batch).await else {
                return;
            };
            for (key, data) in results {
                if let Some(&index) = keys.get(&key)
                    && let Some(facts) = open(state, &key, &data)
                    && let Some(release) = &mut candidates.inputs[index].parsed
                {
                    facts.apply(release, &ranking.exclude_tags);
                }
            }
        }
    })
    .await;
}

impl Probe<'_> {
    async fn read(&self, key: &str) -> Option<Facts> {
        let entry = self.state.cache.get(key).await.ok()??;
        if entry.freshness != CacheFreshness::Fresh {
            return None;
        }
        let facts = open(self.state, key, &entry.payload)?;
        (facts.bytes == 0 || self.source.size_bytes == 0 || facts.bytes == self.source.size_bytes)
            .then_some(facts)
    }

    pub(super) async fn cached(&self, key: Option<String>, ttl: u64) -> Option<Facts> {
        let Some(key) = key.filter(|_| ttl > 0) else {
            return self.fetch().await;
        };
        if let Some(facts) = self.read(&key).await {
            return Some(facts);
        }
        self.plugin?;
        // A short lease coalesces concurrent playback across replicas. It
        // expires even if the initiating client disconnects during the call.
        let holder = Uuid::now_v7().to_string();
        match self
            .state
            .leases
            .try_acquire(&key, &holder, Duration::from_secs(4))
            .await
        {
            Ok(false) => {
                for _ in 0..23 {
                    sleep(Duration::from_millis(75)).await;
                    if let Some(facts) = self.read(&key).await {
                        return Some(facts);
                    }
                }
                return None;
            }
            Err(_) => return self.fetch().await,
            Ok(true) => {}
        }
        let facts = match self.read(&key).await {
            Some(facts) => Some(facts),
            None => {
                let found = self.fetch().await;
                if let Some(facts) = &found {
                    let _ = store(self.state, &key, facts, Duration::from_secs(ttl.min(900))).await;
                }
                found
            }
        };
        let _ = self.state.leases.release(&key, &holder).await;
        facts
    }
}
