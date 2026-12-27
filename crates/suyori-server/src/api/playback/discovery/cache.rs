//! Cache remote observations only. The originating indexer's payload handle
//! may be sensitive, so seal the complete record against its exact scope.
use super::{Candidates, Refs, Search, remote};
use crate::state::CoreState;
use crate::store::SecretCipher;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use suyori_infra::{CacheFreshness, DistributedCache};
use tokio::sync::watch;

const MAX_INFLIGHT_DISCOVERIES: usize = 1024;

#[derive(Clone)]
enum InflightState {
    Running,
    Completed(Arc<Candidates>),
    Cancelled,
}

struct InflightEntry {
    id: u64,
    tx: watch::Sender<InflightState>,
}

struct CoalescerInner {
    next_id: u64,
    inflight: HashMap<String, InflightEntry>,
}

/// Bounded in-memory per-key singleflight coalescer for in-flight remote discovery.
pub(crate) struct DiscoveryCoalescer {
    max_entries: usize,
    inner: Mutex<CoalescerInner>,
}

enum Slot<'a> {
    Leader(LeaderGuard<'a>),
    Follower(watch::Receiver<InflightState>),
    Uncoalesced,
}

struct LeaderGuard<'a> {
    coalescer: &'a DiscoveryCoalescer,
    key: String,
    id: u64,
    finished: bool,
}

impl Default for DiscoveryCoalescer {
    fn default() -> Self {
        Self::with_capacity(MAX_INFLIGHT_DISCOVERIES)
    }
}

impl DiscoveryCoalescer {
    pub(crate) fn with_capacity(max_entries: usize) -> Self {
        Self {
            max_entries,
            inner: Mutex::new(CoalescerInner {
                next_id: 0,
                inflight: HashMap::new(),
            }),
        }
    }

    fn acquire(&self, key: &str) -> Slot<'_> {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(entry) = inner.inflight.get(key) {
            return Slot::Follower(entry.tx.subscribe());
        }
        if inner.inflight.len() >= self.max_entries {
            return Slot::Uncoalesced;
        }
        inner.next_id = inner.next_id.wrapping_add(1);
        let id = inner.next_id;
        let (tx, _rx) = watch::channel(InflightState::Running);
        // Drop the initial receiver so `tx.receiver_count()` tracks only active followers.
        drop(_rx);
        inner
            .inflight
            .insert(key.to_owned(), InflightEntry { id, tx });
        Slot::Leader(LeaderGuard {
            coalescer: self,
            key: key.to_owned(),
            id,
            finished: false,
        })
    }

    fn remove_matching(&self, key: &str, id: u64) -> Option<InflightEntry> {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if inner.inflight.get(key).is_some_and(|entry| entry.id == id) {
            inner.inflight.remove(key)
        } else {
            None
        }
    }

    #[cfg(test)]
    fn inflight_len(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .inflight
            .len()
    }

    #[cfg(test)]
    fn follower_count(&self, key: &str) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .inflight
            .get(key)
            .map_or(0, |entry| entry.tx.receiver_count())
    }

    #[cfg(test)]
    pub(crate) fn total_followers(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .inflight
            .values()
            .map(|entry| entry.tx.receiver_count())
            .sum()
    }
}

impl LeaderGuard<'_> {
    fn complete(mut self, candidates: Candidates) -> Candidates {
        self.finished = true;
        if let Some(entry) = self.coalescer.remove_matching(&self.key, self.id)
            && entry.tx.receiver_count() > 0
        {
            let _ = entry
                .tx
                .send_replace(InflightState::Completed(Arc::new(candidates.clone())));
        }
        candidates
    }
}

impl Drop for LeaderGuard<'_> {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        if let Some(entry) = self.coalescer.remove_matching(&self.key, self.id) {
            let _ = entry.tx.send_replace(InflightState::Cancelled);
        }
    }
}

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
        &refs.match_target,
    ))
    .ok()?;
    Some(format!(
        "playback:discovery:v2:{}",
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
    if search.bypass {
        let candidates = remote(state, refs, ranking, false).await;
        if !candidates.inputs.is_empty() {
            let _ = write(cache, cipher, &key, &candidates, ttl).await;
        } else {
            let _ = cache.delete(&key).await;
        }
        return candidates;
    }

    loop {
        if let Some(hit) = read(cache, cipher, &key).await {
            return hit;
        }
        match state.discovery_coalescer.acquire(&key) {
            Slot::Follower(mut rx) => {
                if let Ok(outcome) = rx
                    .wait_for(|state| !matches!(state, InflightState::Running))
                    .await
                    && let InflightState::Completed(candidates) = &*outcome
                {
                    return (**candidates).clone();
                }
                // The in-flight leader was dropped before completion; loop to re-check
                // the distributed cache and elect a new leader.
            }
            Slot::Leader(guard) => {
                // Re-check distributed cache once after claiming leadership so a caller
                // arriving right as a prior leader finishes writing still gets a cache hit.
                if let Some(hit) = read(cache, cipher, &key).await {
                    return guard.complete(hit);
                }
                let candidates = remote(state, refs, ranking, false).await;
                if !candidates.inputs.is_empty() {
                    let _ = write(cache, cipher, &key, &candidates, ttl).await;
                }
                return guard.complete(candidates);
            }
            Slot::Uncoalesced => {
                let candidates = remote(state, refs, ranking, false).await;
                if !candidates.inputs.is_empty() {
                    let _ = write(cache, cipher, &key, &candidates, ttl).await;
                }
                return candidates;
            }
        }
    }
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
        let numbering = suyori_domain::media::numbering::Numbering::default();
        let refs_ep1 = Refs::new(&media, Some(&episodes[0]), &episodes, &numbering);
        let refs_ep2 = Refs::new(&media, Some(&episodes[1]), &episodes, &numbering);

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

        // Changing persisted Numbering changes match_target and isolates discovery cache keys.
        let shifted_numbering = suyori_domain::media::numbering::Numbering {
            anchor: Some(suyori_domain::media::numbering::ProviderId::new(
                "catalog_a",
                "100",
            )),
            rules: vec![suyori_domain::media::numbering::EpisodeOffset {
                plugin_id: "mapping_test".into(),
                source: suyori_domain::media::numbering::ProviderId::new("catalog_a", "100"),
                target: suyori_domain::media::numbering::ProviderId::new("guide_a", "200"),
                target_season: Some(1),
                start: 1,
                end: Some(12),
                offset: 12,
            }],
        };
        let refs_shifted = Refs::new(&media, Some(&episodes[0]), &episodes, &shifted_numbering);
        let shifted_key = key(
            &state,
            &refs_shifted,
            &Search {
                profile: &profile,
                policy: &webgpu_policy,
                bypass: false,
            },
        )
        .unwrap();
        assert_ne!(webgpu_key, shifted_key);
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

    struct GatedIndexer {
        search_calls: Arc<AtomicUsize>,
        first_started: Arc<tokio::sync::Notify>,
        release_first: Arc<tokio::sync::Notify>,
        candidates: Vec<ReleaseCandidate>,
    }

    impl suyori_contracts::suyori::plugin::v1::IndexerPluginService for GatedIndexer {
        async fn get_indexer_capabilities<'a>(
            &'a self,
            _: RequestContext,
            _: suyori_contracts::connectrpc::ServiceRequest<
                '_,
                suyori_contracts::suyori::plugin::v1::GetIndexerCapabilitiesRequest,
            >,
        ) -> suyori_contracts::connectrpc::ServiceResult<
            impl suyori_contracts::connectrpc::Encodable<
                suyori_contracts::suyori::plugin::v1::GetIndexerCapabilitiesResponse,
            > + Send
            + use<'a>,
        > {
            use suyori_contracts::buffa::{EnumValue, MessageField};
            use suyori_contracts::connectrpc::Response;
            use suyori_contracts::suyori::plugin::v1::{
                GetIndexerCapabilitiesResponse, IndexerCapabilities, ReleaseProtocol,
            };
            Ok(Response::new(GetIndexerCapabilitiesResponse {
                capabilities: MessageField::some(IndexerCapabilities {
                    supported_protocols: vec![EnumValue::from(
                        ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT,
                    )],
                    ..Default::default()
                }),
                ..Default::default()
            }))
        }

        async fn search_by_ids<'a>(
            &'a self,
            _: RequestContext,
            _: suyori_contracts::connectrpc::ServiceRequest<
                '_,
                suyori_contracts::suyori::plugin::v1::SearchByIdsRequest,
            >,
        ) -> suyori_contracts::connectrpc::ServiceResult<
            impl suyori_contracts::connectrpc::Encodable<
                suyori_contracts::suyori::plugin::v1::SearchByIdsResponse,
            > + Send
            + use<'a>,
        > {
            use suyori_contracts::connectrpc::Response;
            use suyori_contracts::suyori::plugin::v1::SearchByIdsResponse;
            let call = self
                .search_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if call == 0 {
                let release = self.release_first.notified();
                tokio::pin!(release);
                release.as_mut().enable();
                self.first_started.notify_waiters();
                release.await;
            }
            Ok(Response::new(SearchByIdsResponse {
                candidates: self.candidates.clone(),
                ..Default::default()
            }))
        }

        async fn fetch_release_payload<'a>(
            &'a self,
            _: RequestContext,
            _: suyori_contracts::connectrpc::ServiceRequest<
                '_,
                suyori_contracts::suyori::plugin::v1::FetchReleasePayloadRequest,
            >,
        ) -> suyori_contracts::connectrpc::ServiceResult<
            impl suyori_contracts::connectrpc::Encodable<
                suyori_contracts::suyori::plugin::v1::FetchReleasePayloadResponse,
            > + Send
            + use<'a>,
        > {
            Ok(suyori_contracts::connectrpc::Response::new(
                suyori_contracts::suyori::plugin::v1::FetchReleasePayloadResponse::default(),
            ))
        }
    }

    struct CountingSource {
        availability_calls: Arc<AtomicUsize>,
    }

    impl suyori_contracts::suyori::plugin::v1::SourcePluginService for CountingSource {
        async fn get_source_capabilities<'a>(
            &'a self,
            _: RequestContext,
            _: suyori_contracts::connectrpc::ServiceRequest<
                '_,
                suyori_contracts::suyori::plugin::v1::GetSourceCapabilitiesRequest,
            >,
        ) -> suyori_contracts::connectrpc::ServiceResult<
            impl suyori_contracts::connectrpc::Encodable<
                suyori_contracts::suyori::plugin::v1::GetSourceCapabilitiesResponse,
            > + Send
            + use<'a>,
        > {
            use suyori_contracts::buffa::{EnumValue, MessageField};
            use suyori_contracts::connectrpc::Response;
            use suyori_contracts::suyori::plugin::v1::{
                GetSourceCapabilitiesResponse, ReleaseProtocol, SourceCapabilities,
            };
            Ok(Response::new(GetSourceCapabilitiesResponse {
                capabilities: MessageField::some(SourceCapabilities {
                    supported_protocols: vec![EnumValue::from(
                        ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT,
                    )],
                    supports_instant_cache_check: true,
                    ..Default::default()
                }),
                ..Default::default()
            }))
        }

        async fn check_availability<'a>(
            &'a self,
            _: RequestContext,
            req: suyori_contracts::connectrpc::ServiceRequest<
                '_,
                suyori_contracts::suyori::plugin::v1::CheckAvailabilityRequest,
            >,
        ) -> suyori_contracts::connectrpc::ServiceResult<
            impl suyori_contracts::connectrpc::Encodable<
                suyori_contracts::suyori::plugin::v1::CheckAvailabilityResponse,
            > + Send
            + use<'a>,
        > {
            use suyori_contracts::buffa::EnumValue;
            use suyori_contracts::connectrpc::Response;
            use suyori_contracts::suyori::common::v1::CacheState;
            use suyori_contracts::suyori::plugin::v1::{
                AvailabilityState, CandidateAvailability, CheckAvailabilityResponse,
            };
            self.availability_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let items = req
                .to_owned_message()
                .candidates
                .into_iter()
                .map(|c| CandidateAvailability {
                    candidate_id: c.candidate_id,
                    state: EnumValue::from(AvailabilityState::AVAILABILITY_STATE_INSTANT_CACHED),
                    cache_progress: Some(CacheProgress {
                        state: EnumValue::from(CacheState::CACHE_STATE_READY),
                        progress_percent: Some(100),
                        retry_after_seconds: 0,
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                })
                .collect();
            Ok(Response::new(CheckAvailabilityResponse {
                items,
                ..Default::default()
            }))
        }

        async fn resolve_stream<'a>(
            &'a self,
            _: RequestContext,
            _: suyori_contracts::connectrpc::ServiceRequest<
                '_,
                suyori_contracts::suyori::plugin::v1::ResolveStreamRequest,
            >,
        ) -> suyori_contracts::connectrpc::ServiceResult<
            impl suyori_contracts::connectrpc::Encodable<
                suyori_contracts::suyori::plugin::v1::ResolveStreamResponse,
            > + Send
            + use<'a>,
        > {
            Ok(suyori_contracts::connectrpc::Response::new(
                suyori_contracts::suyori::plugin::v1::ResolveStreamResponse::default(),
            ))
        }

        async fn release_source_session<'a>(
            &'a self,
            _: RequestContext,
            _: suyori_contracts::connectrpc::ServiceRequest<
                '_,
                suyori_contracts::suyori::plugin::v1::ReleaseSourceSessionRequest,
            >,
        ) -> suyori_contracts::connectrpc::ServiceResult<
            impl suyori_contracts::connectrpc::Encodable<
                suyori_contracts::suyori::plugin::v1::ReleaseSourceSessionResponse,
            > + Send
            + use<'a>,
        > {
            Ok(suyori_contracts::connectrpc::Response::new(
                suyori_contracts::suyori::plugin::v1::ReleaseSourceSessionResponse::default(),
            ))
        }

        async fn prewarm_candidate<'a>(
            &'a self,
            _: RequestContext,
            _: suyori_contracts::connectrpc::ServiceRequest<
                '_,
                suyori_contracts::suyori::plugin::v1::PrewarmCandidateRequest,
            >,
        ) -> suyori_contracts::connectrpc::ServiceResult<
            impl suyori_contracts::connectrpc::Encodable<
                suyori_contracts::suyori::plugin::v1::PrewarmCandidateResponse,
            > + Send
            + use<'a>,
        > {
            Ok(suyori_contracts::connectrpc::Response::new(
                suyori_contracts::suyori::plugin::v1::PrewarmCandidateResponse::default(),
            ))
        }
    }

    use std::sync::atomic::{AtomicUsize, Ordering};

    async fn spawn_mock_discovery_state(
        search_calls: Arc<AtomicUsize>,
        first_started: Arc<tokio::sync::Notify>,
        release_first: Arc<tokio::sync::Notify>,
        availability_calls: Arc<AtomicUsize>,
    ) -> (
        Arc<CoreState>,
        tokio::sync::oneshot::Sender<()>,
        tokio::task::JoinHandle<()>,
    ) {
        use suyori_contracts::buffa::EnumValue;
        use suyori_contracts::connectrpc::{Router, Server};
        use suyori_contracts::suyori::plugin::v1::{
            IndexerPluginServiceExt, ReleaseProtocol, SourcePluginServiceExt,
        };

        let indexer = Arc::new(GatedIndexer {
            search_calls,
            first_started,
            release_first,
            candidates: vec![ReleaseCandidate {
                candidate_id: "rel-01".into(),
                title: "Cache Scope Series E01 1080p H264 AAC.mp4".into(),
                indexer_name: "mock_indexer".into(),
                protocol: EnumValue::from(ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT),
                payload_uri: "https://origin.example.test/e01.mp4".into(),
                size_bytes: 500_000_000,
                ..Default::default()
            }],
        });
        let source = Arc::new(CountingSource { availability_calls });
        let router = Router::new();
        let router = indexer.register(router);
        let router = source.register(router);

        let bound = Server::bind("127.0.0.1:0".parse::<std::net::SocketAddr>().unwrap())
            .await
            .expect("bind mock plugin server");
        let addr = bound.local_addr().unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            let _ = bound
                .serve_with_graceful_shutdown(router, async {
                    let _ = rx.await;
                })
                .await;
        });

        let yaml = format!(
            r#"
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
  event_bus: {{ backend: in_memory }}
  client_transport: {{ backend: websocket }}
  distributed_cache: {{ backend: in_memory }}
  presence_store: {{ backend: in_memory }}
  outbox_queue: {{ backend: postgres }}
  lease_coordinator: {{ backend: in_memory }}
identity:
  default_provider_plugin_id: mock_identity
  rbac:
    roles:
      owner:
        ops_read: true
    group_mappings:
      owners: [owner]
ranking_profiles:
  default:
    cached_only: true
    allowed_protocols: [http_direct]
    discovery_cache_ttl_seconds: 300
plugins:
  - id: mock_identity
    endpoint: "http://127.0.0.1:1"
    categories: ["identity"]
  - id: mock_indexer
    endpoint: "http://{addr}"
    categories: ["indexer"]
    timeout_ms: 5000
  - id: mock_source
    endpoint: "http://{addr}"
    categories: ["source"]
    timeout_ms: 5000
"#
        );
        let cfg = ServerConfig::from_yaml_str(&yaml).expect("valid config");
        let state =
            CoreState::new_in_memory(cfg, LoadedPresentation::default(), CoreSecrets::default())
                .expect("in-memory state");
        (state, tx, handle)
    }

    async fn wait_for_followers(state: &CoreState, cache_key: &str, expected: usize) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while state.discovery_coalescer.follower_count(cache_key) < expected {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("timed out waiting for follower registration");
    }

    #[tokio::test]
    async fn singleflight_coalesces_concurrent_discover_calls() {
        let search_calls = Arc::new(AtomicUsize::new(0));
        let first_started = Arc::new(tokio::sync::Notify::new());
        let release_first = Arc::new(tokio::sync::Notify::new());
        let availability_calls = Arc::new(AtomicUsize::new(0));

        let (state, shutdown, server) = spawn_mock_discovery_state(
            search_calls.clone(),
            first_started.clone(),
            release_first.clone(),
            availability_calls.clone(),
        )
        .await;

        let profile = sample_profile(Uuid::now_v7(), Uuid::now_v7());
        let (media, episodes) = sample_media_and_episodes();
        let refs = Arc::new(Refs::new(
            &media,
            Some(&episodes[0]),
            &episodes,
            &suyori_domain::media::numbering::Numbering::default(),
        ));
        let ctx = RequestContext::default();
        let policy_a = options::policy(&state, &ctx, &profile, &ClientCapabilities::default())
            .expect("policy a");
        let mut policy_b = policy_a.clone();
        policy_b.delivery.allow_video_transcode = !policy_a.delivery.allow_video_transcode;

        let cache_key = key(
            &state,
            &refs,
            &Search {
                profile: &profile,
                policy: &policy_a,
                bypass: false,
            },
        )
        .expect("cache key");

        let started = first_started.notified();
        tokio::pin!(started);
        started.as_mut().enable();

        let state_a = state.clone();
        let refs_a = refs.clone();
        let profile_a = profile.clone();
        let leader = tokio::spawn(async move {
            let search = Search {
                profile: &profile_a,
                policy: &policy_a,
                bypass: false,
            };
            discover(&state_a, &refs_a, &search).await
        });

        tokio::time::timeout(Duration::from_secs(5), started)
            .await
            .expect("leader entered indexer search");

        let state_b = state.clone();
        let refs_b = refs.clone();
        let profile_b = profile.clone();
        let follower = tokio::spawn(async move {
            let search = Search {
                profile: &profile_b,
                policy: &policy_b,
                bypass: false,
            };
            discover(&state_b, &refs_b, &search).await
        });

        wait_for_followers(&state, &cache_key, 1).await;
        assert_eq!(search_calls.load(Ordering::SeqCst), 1);

        release_first.notify_waiters();

        let (res_a, res_b) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(leader, follower)
        })
        .await
        .expect("both callers finish");
        let res_a = res_a.expect("leader join");
        let res_b = res_b.expect("follower join");

        assert_eq!(
            search_calls.load(Ordering::SeqCst),
            1,
            "concurrent discover calls for the same key must invoke indexer exactly once"
        );
        assert_eq!(
            availability_calls.load(Ordering::SeqCst),
            1,
            "concurrent discover calls must invoke source availability exactly once"
        );
        assert_eq!(res_a.inputs.len(), 1);
        assert_eq!(res_b.inputs.len(), 1);
        assert_eq!(res_a.inputs[0].candidate_id, res_b.inputs[0].candidate_id);
        assert_eq!(res_a.inputs[0].title, res_b.inputs[0].title);
        assert_eq!(res_a.releases.len(), res_b.releases.len());
        assert_eq!(
            res_a
                .progress
                .get(&res_a.inputs[0].candidate_id)
                .and_then(|p| p.progress_percent),
            Some(100)
        );
        assert_eq!(
            res_b
                .progress
                .get(&res_b.inputs[0].candidate_id)
                .and_then(|p| p.progress_percent),
            Some(100)
        );
        assert_eq!(state.discovery_coalescer.inflight_len(), 0);
        assert!(
            read(&state.cache, &state.secrets.cipher, &cache_key)
                .await
                .is_some(),
            "distributed cache must be populated on leader completion"
        );

        let _ = shutdown.send(());
        let _ = server.await;
    }

    #[tokio::test]
    async fn singleflight_leader_cancellation_wakes_follower_cleanly() {
        let search_calls = Arc::new(AtomicUsize::new(0));
        let first_started = Arc::new(tokio::sync::Notify::new());
        let release_first = Arc::new(tokio::sync::Notify::new());
        let availability_calls = Arc::new(AtomicUsize::new(0));

        let (state, shutdown, server) = spawn_mock_discovery_state(
            search_calls.clone(),
            first_started.clone(),
            release_first.clone(),
            availability_calls.clone(),
        )
        .await;

        let profile = sample_profile(Uuid::now_v7(), Uuid::now_v7());
        let (media, episodes) = sample_media_and_episodes();
        let refs = Arc::new(Refs::new(
            &media,
            Some(&episodes[0]),
            &episodes,
            &suyori_domain::media::numbering::Numbering::default(),
        ));
        let ctx = RequestContext::default();
        let policy = options::policy(&state, &ctx, &profile, &ClientCapabilities::default())
            .expect("policy");
        let cache_key = key(
            &state,
            &refs,
            &Search {
                profile: &profile,
                policy: &policy,
                bypass: false,
            },
        )
        .expect("cache key");

        let started = first_started.notified();
        tokio::pin!(started);
        started.as_mut().enable();

        let state_a = state.clone();
        let refs_a = refs.clone();
        let profile_a = profile.clone();
        let policy_a = policy.clone();
        let leader = tokio::spawn(async move {
            let search = Search {
                profile: &profile_a,
                policy: &policy_a,
                bypass: false,
            };
            discover(&state_a, &refs_a, &search).await
        });

        tokio::time::timeout(Duration::from_secs(5), started)
            .await
            .expect("leader entered indexer search");

        let state_b = state.clone();
        let refs_b = refs.clone();
        let profile_b = profile.clone();
        let policy_b = policy.clone();
        let follower_a = tokio::spawn(async move {
            let search = Search {
                profile: &profile_b,
                policy: &policy_b,
                bypass: false,
            };
            discover(&state_b, &refs_b, &search).await
        });

        let state_c = state.clone();
        let refs_c = refs.clone();
        let profile_c = profile.clone();
        let policy_c = policy.clone();
        let follower_b = tokio::spawn(async move {
            let search = Search {
                profile: &profile_c,
                policy: &policy_c,
                bypass: false,
            };
            discover(&state_c, &refs_c, &search).await
        });

        wait_for_followers(&state, &cache_key, 2).await;

        // Cancel the in-flight leader mid-discovery without ever releasing call #0.
        leader.abort();
        let _ = leader.await;

        let (recovered_a, recovered_b) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(follower_a, follower_b)
        })
        .await
        .expect("followers must wake cleanly and not hang after leader cancellation");
        let recovered_a = recovered_a.expect("follower_a task join");
        let recovered_b = recovered_b.expect("follower_b task join");

        assert_eq!(recovered_a.inputs.len(), 1);
        assert_eq!(recovered_b.inputs.len(), 1);
        assert_eq!(
            recovered_a.inputs[0].candidate_id,
            recovered_b.inputs[0].candidate_id
        );
        assert!(
            search_calls.load(Ordering::SeqCst) >= 2,
            "a surviving follower must take leadership and run discovery after leader cancellation"
        );
        assert_eq!(state.discovery_coalescer.inflight_len(), 0);

        release_first.notify_waiters();
        let _ = shutdown.send(());
        let _ = server.await;
    }

    #[tokio::test]
    async fn singleflight_bypass_does_not_coalesce_with_inflight_leader() {
        let search_calls = Arc::new(AtomicUsize::new(0));
        let first_started = Arc::new(tokio::sync::Notify::new());
        let release_first = Arc::new(tokio::sync::Notify::new());
        let availability_calls = Arc::new(AtomicUsize::new(0));

        let (state, shutdown, server) = spawn_mock_discovery_state(
            search_calls.clone(),
            first_started.clone(),
            release_first.clone(),
            availability_calls.clone(),
        )
        .await;

        let profile = sample_profile(Uuid::now_v7(), Uuid::now_v7());
        let (media, episodes) = sample_media_and_episodes();
        let refs = Arc::new(Refs::new(
            &media,
            Some(&episodes[0]),
            &episodes,
            &suyori_domain::media::numbering::Numbering::default(),
        ));
        let ctx = RequestContext::default();
        let policy = options::policy(&state, &ctx, &profile, &ClientCapabilities::default())
            .expect("policy");

        let started = first_started.notified();
        tokio::pin!(started);
        started.as_mut().enable();

        let state_a = state.clone();
        let refs_a = refs.clone();
        let profile_a = profile.clone();
        let policy_a = policy.clone();
        let leader = tokio::spawn(async move {
            let search = Search {
                profile: &profile_a,
                policy: &policy_a,
                bypass: false,
            };
            discover(&state_a, &refs_a, &search).await
        });

        tokio::time::timeout(Duration::from_secs(5), started)
            .await
            .expect("leader entered indexer search");

        let bypassed = tokio::time::timeout(
            Duration::from_secs(5),
            discover(
                &state,
                &refs,
                &Search {
                    profile: &profile,
                    policy: &policy,
                    bypass: true,
                },
            ),
        )
        .await
        .expect("bypass discovery must not wait on in-flight leader");

        assert_eq!(bypassed.inputs.len(), 1);
        assert_eq!(
            search_calls.load(Ordering::SeqCst),
            2,
            "bypass call must invoke indexer independently of in-flight leader"
        );
        assert_eq!(state.discovery_coalescer.inflight_len(), 1);

        release_first.notify_waiters();
        let leader_res = tokio::time::timeout(Duration::from_secs(5), leader)
            .await
            .expect("leader completes after release")
            .expect("leader join");
        assert_eq!(leader_res.inputs.len(), 1);
        assert_eq!(state.discovery_coalescer.inflight_len(), 0);

        let _ = shutdown.send(());
        let _ = server.await;
    }

    #[tokio::test]
    async fn singleflight_respects_capacity_bound_and_delivers_after_sender_drop() {
        let coalescer = DiscoveryCoalescer::with_capacity(2);
        let Slot::Leader(guard1) = coalescer.acquire("k1") else {
            panic!("expected k1 leader");
        };
        let Slot::Leader(guard2) = coalescer.acquire("k2") else {
            panic!("expected k2 leader");
        };
        let Slot::Follower(mut rx1) = coalescer.acquire("k1") else {
            panic!("joining existing key must succeed even at capacity");
        };
        assert!(
            matches!(coalescer.acquire("k3"), Slot::Uncoalesced),
            "new key beyond capacity bound must bypass singleflight cleanly"
        );
        assert_eq!(coalescer.inflight_len(), 2);

        let mut expected = Candidates::default();
        expected
            .acquisition_sources
            .insert("completed-source".into());
        // Complete guard1 (which drops the watch Sender) BEFORE rx1 is ever polled.
        let _ = guard1.complete(expected);
        assert_eq!(coalescer.inflight_len(), 1);

        let state = rx1
            .wait_for(|s| !matches!(s, InflightState::Running))
            .await
            .expect("follower must still observe Completed after Sender drops");
        let InflightState::Completed(received) = &*state else {
            panic!("expected Completed state");
        };
        assert!(received.acquisition_sources.contains("completed-source"));

        // Capacity freed: k3 can now claim a leader slot.
        let Slot::Leader(guard3) = coalescer.acquire("k3") else {
            panic!("expected k3 leader after k1 completed");
        };
        assert_eq!(coalescer.inflight_len(), 2);
        drop(guard2);
        drop(guard3);
        assert_eq!(coalescer.inflight_len(), 0);
    }
}
