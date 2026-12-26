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
    use crate::CoreSecrets;
    use crate::api::playback::discovery::ReleaseRoute;
    use crate::api::playback::options;
    use crate::state::LoadedPresentation;
    use crate::store::{ProfileRecord, StreamSelection};
    use std::collections::BTreeSet;
    use std::sync::Arc;
    use suyori_config::ServerConfig;
    use suyori_contracts::connectrpc::RequestContext;
    use suyori_contracts::suyori::common::v1::{CacheProgress, ClientCapabilities};
    use suyori_contracts::suyori::plugin::v1::ReleaseCandidate;
    use suyori_domain::media::{
        AnimeFormat, CanonicalEpisode, CanonicalMedia, EpisodeKind, MediaDomain, ReleaseStatus,
    };
    use suyori_infra::valkey::{ValkeyCache, ValkeyEndpoint};
    use time::OffsetDateTime;
    use uuid::Uuid;

    fn test_state() -> Arc<CoreState> {
        let yaml = r#"
apiVersion: suyori.io/v1
kind: ServerConfig
server:
  public_listen: "127.0.0.1:0"
  ops_listen: "127.0.0.1:0"
  ha_mode: false
  cookie_secure: false
database:
  postgres:
    dsn_file: "file:///run/secrets/pg-dsn"
security:
  token_encryption_key_file: "file:///run/secrets/token-kek"
  session_signing_key_file: "file:///run/secrets/session-key"
infrastructure:
  event_bus: { backend: in_memory }
  client_transport: { backend: websocket }
  distributed_cache: { backend: in_memory }
  presence_store: { backend: in_memory }
  outbox_queue: { backend: postgres }
  lease_coordinator: { backend: in_memory }
identity:
  default_provider_plugin_id: mock_identity
  rbac:
    roles:
      owner:
        ops_read: true
    group_mappings:
      owners: [owner]
plugins:
  - id: mock_identity
    endpoint: "http://127.0.0.1:1"
    categories: ["identity"]
"#;
        let cfg = ServerConfig::from_yaml_str(yaml).expect("valid config");
        CoreState::new_in_memory(cfg, LoadedPresentation::default(), CoreSecrets::default())
            .expect("in-memory state")
    }

    fn sample_profile(user_id: Uuid, profile_id: Uuid) -> ProfileRecord {
        ProfileRecord {
            profile_id,
            user_id,
            name: "Viewer".into(),
            is_default: true,
            default_domain: None,
            roles: BTreeSet::from(["owner".into()]),
            preferred_audio_languages: vec![],
            preferred_subtitle_languages: vec![],
            auto_skip_intro: false,
            auto_skip_outro: false,
            prefer_original_audio: true,
            stream_selection_mode: StreamSelection::AutoBest,
            presence_plugin_id: None,
            tracker_links: vec![],
        }
    }

    fn sample_media_and_episodes() -> (CanonicalMedia, Vec<CanonicalEpisode>) {
        let media_id = Uuid::now_v7();
        let media = CanonicalMedia {
            canonical_id: media_id,
            domain: MediaDomain::Anime,
            anime_format: Some(AnimeFormat::Tv),
            release_status: ReleaseStatus::Finished,
            primary_title: "Cache Scope Series".into(),
            titles: vec![],
            synopses: vec![],
            release_year: Some(2025),
            started_at: None,
            ended_at: None,
            backdrop_url: None,
            next_airing_episode: None,
            next_airing_at: None,
            total_episodes: Some(12),
            runtime_seconds: Some(1440),
            genres: vec![],
            tags: vec![],
            studios: vec![],
            community_score: None,
            artwork: vec![],
            is_adult: false,
            franchise_root_id: None,
            external_ids: vec![],
            relations: vec![],
            updated_at: OffsetDateTime::now_utc(),
        };
        let ep = |number| CanonicalEpisode {
            canonical_episode_id: Uuid::now_v7(),
            canonical_media_id: media_id,
            kind: EpisodeKind::Regular,
            season_number: Some(1),
            episode_number: number,
            absolute_number: Some(number),
            titles: vec![],
            still_url: None,
            is_filler: None,
            is_recap: None,
            external_ids: vec![],
            aired_at: None,
            runtime_seconds: Some(1440),
        };
        (media, vec![ep(1), ep(2)])
    }

    #[test]
    fn key_is_client_and_delivery_agnostic_but_preserves_scope_isolation() {
        let state = test_state();
        let user_id = Uuid::now_v7();
        let profile = sample_profile(user_id, Uuid::now_v7());
        let (media, episodes) = sample_media_and_episodes();
        let refs_ep1 = Refs::new(&media, Some(&episodes[0]), &episodes);
        let refs_ep2 = Refs::new(&media, Some(&episodes[1]), &episodes);

        let webgpu_client = ClientCapabilities {
            platform: "web".into(),
            player_engine: "webgpu".into(),
            direct_containers: vec!["mkv".into(), "mp4".into()],
            video_codecs: vec!["hevc".into(), "h264".into()],
            audio_codecs: vec!["opus".into(), "aac".into()],
            max_height: 2160,
            supports_webgpu: true,
            ..Default::default()
        };
        let html5_hls_client = ClientCapabilities {
            platform: "web".into(),
            player_engine: "html5".into(),
            direct_containers: vec!["mp4".into(), "hls".into()],
            video_codecs: vec!["h264".into()],
            audio_codecs: vec!["aac".into()],
            max_height: 1080,
            supports_webgpu: false,
            ..Default::default()
        };

        let ctx = RequestContext::default();
        let webgpu_policy = options::policy(&state, &ctx, &profile, &webgpu_client).unwrap();
        let mut html5_policy = options::policy(&state, &ctx, &profile, &html5_hls_client).unwrap();
        html5_policy.delivery.allow_video_transcode = !webgpu_policy.delivery.allow_video_transcode;
        html5_policy.delivery.allow_lossless_remux = !webgpu_policy.delivery.allow_lossless_remux;

        let webgpu_key = key(
            &state,
            &refs_ep1,
            &Search {
                profile: &profile,
                policy: &webgpu_policy,
                bypass: false,
            },
        )
        .expect("webgpu key");
        let html5_key = key(
            &state,
            &refs_ep1,
            &Search {
                profile: &profile,
                policy: &html5_policy,
                bypass: false,
            },
        )
        .expect("html5 key");
        assert_eq!(
            webgpu_key, html5_key,
            "different ClientCapabilities and delivery policies on the same profile/ranking must share discovery cache"
        );

        let other_profile = sample_profile(user_id, Uuid::now_v7());
        let other_profile_key = key(
            &state,
            &refs_ep1,
            &Search {
                profile: &other_profile,
                policy: &webgpu_policy,
                bypass: false,
            },
        )
        .unwrap();
        assert_ne!(webgpu_key, other_profile_key);

        let mut other_ranking_policy = webgpu_policy.clone();
        other_ranking_policy.ranking.cached_only = !webgpu_policy.ranking.cached_only;
        let other_ranking_key = key(
            &state,
            &refs_ep1,
            &Search {
                profile: &profile,
                policy: &other_ranking_policy,
                bypass: false,
            },
        )
        .unwrap();
        assert_ne!(webgpu_key, other_ranking_key);

        let ep2_key = key(
            &state,
            &refs_ep2,
            &Search {
                profile: &profile,
                policy: &webgpu_policy,
                bypass: false,
            },
        )
        .unwrap();
        assert_ne!(webgpu_key, ep2_key);
    }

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
