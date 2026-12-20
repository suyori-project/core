//! Cache remote observations only. The originating indexer's payload handle
//! may be sensitive, so seal the complete record against its exact scope.
use super::{Candidates, Refs, Search, remote};
use crate::state::CoreState;
use crate::store::SecretCipher;
use sha2::{Digest, Sha256};
use std::time::Duration;
use suyori_infra::{CacheFreshness, DistributedCache};

fn key(state: &CoreState, refs: &Refs, search: &Search<'_>) -> Option<String> {
    let policy = search.policy;
    let scope = serde_json::to_vec(&(
        search.profile.user_id,
        search.profile.profile_id,
        &search.profile.roles,
        &policy.variant_id,
        &policy.ranking,
        &policy.delivery,
        search.client,
        &state.effective_config.config.plugins,
        &refs.indexer,
        refs.sizing,
        &refs.episode,
        &refs.search_title,
    ))
    .ok()?;
    Some(format!(
        "playback:discovery:v1:{}",
        hex::encode(Sha256::digest(scope))
    ))
}

async fn read(
    cache: &impl DistributedCache,
    cipher: &SecretCipher,
    key: &str,
) -> Option<Candidates> {
    let entry = cache.get(key).await.ok()??;
    if entry.freshness != CacheFreshness::Fresh {
        return None;
    }
    let (nonce, ciphertext) = entry.payload.split_at_checked(12)?;
    let bytes = cipher.decrypt(ciphertext, nonce, key.as_bytes()).ok()?;
    serde_json::from_slice(&bytes).ok()
}

async fn write(
    cache: &impl DistributedCache,
    cipher: &SecretCipher,
    key: &str,
    candidates: &Candidates,
    ttl: Duration,
) -> Option<()> {
    let encoded = serde_json::to_vec(candidates).ok()?;
    if encoded.len() > 8 * 1024 * 1024 {
        return None;
    }
    let (ciphertext, mut payload) = cipher.encrypt(&encoded, key.as_bytes()).ok()?;
    payload.extend_from_slice(&ciphertext);
    cache.set(key, payload, ttl, Duration::ZERO).await.ok()
}

pub(super) async fn discover(state: &CoreState, refs: &Refs, search: &Search<'_>) -> Candidates {
    let ranking = &search.policy.ranking;
    let ttl = Duration::from_secs(ranking.discovery_cache_ttl_seconds);
    let Some(key) = (!ttl.is_zero()).then(|| key(state, refs, search)).flatten() else {
        return remote(state, refs, ranking, false).await;
    };
    let cache = &state.cache;
    let cipher = &state.secrets.cipher;
    if !search.bypass
        && let Some(hit) = read(cache, cipher, &key).await
    {
        return hit;
    }

    let candidates = remote(state, refs, ranking, false).await;
    if !candidates.inputs.is_empty() {
        let _ = write(cache, cipher, &key, &candidates, ttl).await;
    } else if search.bypass {
        let _ = cache.delete(&key).await;
    }
    candidates
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::playback::discovery::ReleaseRoute;
    use suyori_contracts::suyori::common::v1::CacheProgress;
    use suyori_contracts::suyori::plugin::v1::ReleaseCandidate;
    use suyori_infra::valkey::{ValkeyCache, ValkeyEndpoint};
    use uuid::Uuid;

    #[tokio::test]
    #[ignore = "requires disposable Valkey launched by tests/container/options.py"]
    async fn valkey_scoped_round_trip() {
        let address = std::env::var("SUYORI_DISCOVERY_VALKEY").unwrap();
        let cache = ValkeyCache::new(ValkeyEndpoint::parse(&address, None).unwrap());
        let key = format!("playback:discovery:v1:{}", Uuid::now_v7());
        let cipher = SecretCipher::from_key_material(b"discovery-test");
        let mut candidates = Candidates::default();
        candidates
            .progress
            .insert("option".into(), CacheProgress::default());
        candidates.releases.insert(
            "option".into(),
            ReleaseRoute {
                indexer: "test-indexer".into(),
                source: "test-source".into(),
                matched_file: Some(crate::store::acquisition_pg::MatchedFile {
                    name: "Selected.mkv".into(),
                    size_bytes: Some(42),
                }),
                candidate: ReleaseCandidate {
                    candidate_id: "private-reference".into(),
                    seeders: Some(11),
                    ..Default::default()
                },
            },
        );
        let ttl = Duration::from_millis(750);
        write(&cache, &cipher, &key, &candidates, ttl)
            .await
            .unwrap();
        let retrieved = read(&cache, &cipher, &key).await.unwrap();
        assert_eq!(retrieved.releases["option"].candidate.seeders, Some(11));
        assert!(retrieved.progress.is_empty());
        assert_eq!(
            retrieved.releases["option"]
                .matched_file
                .as_ref()
                .map(|f| f.name.as_str()),
            Some("Selected.mkv")
        );
        let bytes = cache.get(&key).await.unwrap().unwrap().payload;
        assert!(
            !bytes
                .windows(b"private-reference".len())
                .any(|w| w == b"private-reference")
        );
        let other = format!("{key}-other");
        cache.set(&other, bytes, ttl, Duration::ZERO).await.unwrap();
        assert!(read(&cache, &cipher, &other).await.is_none());
        tokio::time::sleep(Duration::from_millis(850)).await;
        assert!(cache.get(&key).await.unwrap().is_none());
    }
}
