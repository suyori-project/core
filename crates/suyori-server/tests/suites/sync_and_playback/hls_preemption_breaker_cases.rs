//! Integration tests for M17 Wave 1 (Issue #61):
//! 1. Prefix-scoped HLS relay URLs (`/media/streams/{ticket}/index.m3u8`), `application/vnd.apple.mpegurl`,
//!    `max_concurrent_streams: 8`, and `start_position_seconds` propagation from saved resume progress.
//! 2. Profile self-preemption reclaiming a `1/1` worker slot strictly for the same profile without
//!    affecting other profiles.
//! 3. Circuit breaker exempting non-infrastructure status codes (`FailedPrecondition`,
//!    `ResourceExhausted`, `InvalidArgument`, `DataLoss`, `NotFound`, `AlreadyExists`) and
//!    teardown RPCs (`StopTransformSession`, `ReleaseSourceSession`) bypassing an open breaker.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use http::Uri;
use suyori_config::{EffectiveConfig, ServerConfig};
use suyori_contracts::buffa::{EnumValue, MessageField};
use suyori_contracts::buffa_types::google::protobuf::Timestamp;
use suyori_contracts::connectrpc::client::{ClientConfig, ServiceTransport};
use suyori_contracts::connectrpc::{
    ConnectError, ConnectRpcService, Encodable, ErrorCode, Protocol, RequestContext, Response,
    Router, ServiceRequest, ServiceResult,
};
use suyori_contracts::suyori::api::v1::{
    CreateProfileRequest, PlaybackServiceClient, ProfileServiceClient,
    ReportPlaybackProgressRequest, ResolvePlaybackRequest, StopPlaybackSessionRequest,
};
use suyori_contracts::suyori::common::v1::{
    CircuitBreakerState, ClientCapabilities, DeliveryMode as ProtoDeliveryMode, HardwareAccelKind,
    HdrProfile, HealthState,
};
use suyori_contracts::suyori::ops::v1::{ListPluginStatusesRequest, OpsServiceClient};
use suyori_contracts::suyori::plugin::v1::{
    AvailabilityState, CandidateAvailability, CheckAvailabilityRequest, CheckAvailabilityResponse,
    FetchReleasePayloadRequest, FetchReleasePayloadResponse, GenerateTrickplayRequest,
    GenerateTrickplayResponse, GetIndexerCapabilitiesRequest, GetIndexerCapabilitiesResponse,
    GetSourceCapabilitiesRequest, GetSourceCapabilitiesResponse, GetTransformCapabilitiesRequest,
    GetTransformCapabilitiesResponse, IndexerCapabilities, IndexerPluginService,
    IndexerPluginServiceExt, MediaStreamDescriptor, PlanTransformRequest, PlanTransformResponse,
    PlaybackTransformPluginService, PlaybackTransformPluginServiceExt, PrewarmCandidateRequest,
    PrewarmCandidateResponse, ProbeMediaRequest, ProbeMediaResponse, ReleaseCandidate,
    ReleaseProtocol, ReleaseSourceSessionRequest, ReleaseSourceSessionResponse,
    ResolveStreamRequest, ResolveStreamResponse, SearchByIdsRequest, SearchByIdsResponse,
    SourceCapabilities, SourcePluginService, SourcePluginServiceExt, StartTransformSessionRequest,
    StartTransformSessionResponse, StopTransformSessionRequest, StopTransformSessionResponse,
    TransformCapabilities,
};
use suyori_contracts::suyori::relay::v1::{
    RelayControlServiceClient, RelayGrantKind, ResolveRelayGrantRequest,
};
use suyori_domain::media::{
    AnimeFormat, CanonicalEpisode, CanonicalMedia, EpisodeKind, MediaDomain, ReleaseStatus,
};
use suyori_server::relay::build_relay_control_router;
use suyori_server::state::LoadedPresentation;
use suyori_server::{CoreSecrets, CoreState, build_ops_router, build_public_router};
use time::OffsetDateTime;
use tokio::sync::Mutex;
use uuid::Uuid;

use super::{
    IdentityPluginServiceExt, MockAuthPlugin, PluginServiceExt, login_owner, spawn_router,
};

fn build_config(plugins_yaml: &str, max_concurrent_transforms: u32) -> EffectiveConfig {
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
        multi_profile: true
        max_profiles: 4
        watch_together_host: true
    group_mappings:
      owners: [owner]
media_relay:
  public_base_url: "https://watch.example.test/media"
  internal_base_url: "http://127.0.0.1:8082/media"
  control_endpoint: "http://127.0.0.1:9091"
  ticket_signing_key_file: "file:///run/secrets/relay-signing-key"
  ticket_ttl_seconds: 900
ranking_profiles:
  default:
    cached_only: true
    allowed_protocols: [http_direct]
delivery_policies:
  default:
    allow_lossless_remux: true
    allow_audio_transcode: true
    allow_video_transcode: true
    preserve_ass_subtitles: false
    preserve_hdr_metadata: false
    max_concurrent_transforms: {max_concurrent_transforms}
    max_failover_attempts: 4
    resolution_deadline_ms: 15000
plugins:
{plugins_yaml}
"#
    );
    ServerConfig::from_yaml_str(&yaml).expect("valid test ServerConfig")
}

fn seed_media_with_episode(media_id: Uuid, episode_id: Uuid) -> (CanonicalMedia, CanonicalEpisode) {
    let media = CanonicalMedia {
        canonical_id: media_id,
        domain: MediaDomain::Anime,
        anime_format: Some(AnimeFormat::Tv),
        release_status: ReleaseStatus::Finished,
        primary_title: "Signal Test Anime".into(),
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
    let episode = CanonicalEpisode {
        canonical_episode_id: episode_id,
        canonical_media_id: media_id,
        kind: EpisodeKind::Regular,
        season_number: Some(1),
        episode_number: 1,
        absolute_number: Some(1),
        titles: vec![],
        still_url: None,
        is_filler: None,
        is_recap: None,
        external_ids: vec![],
        aired_at: None,
        runtime_seconds: Some(1440),
    };
    (media, episode)
}

struct StaticIndexer {
    candidates: Vec<ReleaseCandidate>,
}

impl IndexerPluginService for StaticIndexer {
    async fn get_indexer_capabilities<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetIndexerCapabilitiesRequest>,
    ) -> ServiceResult<impl Encodable<GetIndexerCapabilitiesResponse> + Send + use<'a>> {
        Ok(Response::new(GetIndexerCapabilitiesResponse {
            capabilities: MessageField::some(IndexerCapabilities {
                supported_protocols: vec![EnumValue::from(
                    ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT,
                )],
                supports_episode_filter: true,
                ..Default::default()
            }),
            ..Default::default()
        }))
    }

    async fn search_by_ids<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, SearchByIdsRequest>,
    ) -> ServiceResult<impl Encodable<SearchByIdsResponse> + Send + use<'a>> {
        Ok(Response::new(SearchByIdsResponse {
            candidates: self.candidates.clone(),
            ..Default::default()
        }))
    }

    async fn fetch_release_payload<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, FetchReleasePayloadRequest>,
    ) -> ServiceResult<impl Encodable<FetchReleasePayloadResponse> + Send + use<'a>> {
        Ok(Response::new(FetchReleasePayloadResponse::default()))
    }
}

struct TrackingSource {
    container: String,
    counter: AtomicUsize,
    fail_with: Mutex<Option<ErrorCode>>,
    released: Mutex<Vec<String>>,
}

impl TrackingSource {
    fn new(container: &str) -> Self {
        Self {
            container: container.to_owned(),
            counter: AtomicUsize::new(0),
            fail_with: Mutex::new(None),
            released: Mutex::new(Vec::new()),
        }
    }
}

impl SourcePluginService for TrackingSource {
    async fn get_source_capabilities<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetSourceCapabilitiesRequest>,
    ) -> ServiceResult<impl Encodable<GetSourceCapabilitiesResponse> + Send + use<'a>> {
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
        _ctx: RequestContext,
        req: ServiceRequest<'_, CheckAvailabilityRequest>,
    ) -> ServiceResult<impl Encodable<CheckAvailabilityResponse> + Send + use<'a>> {
        let req = req.to_owned_message();
        Ok(Response::new(CheckAvailabilityResponse {
            items: req
                .candidates
                .into_iter()
                .map(|c| CandidateAvailability {
                    candidate_id: c.candidate_id,
                    state: EnumValue::from(AvailabilityState::AVAILABILITY_STATE_INSTANT_CACHED),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }))
    }

    async fn resolve_stream<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, ResolveStreamRequest>,
    ) -> ServiceResult<impl Encodable<ResolveStreamResponse> + Send + use<'a>> {
        if let Some(code) = *self.fail_with.lock().await {
            return Err(ConnectError::new(code, "injected source failure"));
        }
        let n = self.counter.fetch_add(1, Ordering::SeqCst) + 1;
        let sid = format!("src-session-{n}");
        Ok(Response::new(ResolveStreamResponse {
            stream: MessageField::some(MediaStreamDescriptor {
                session_id: sid,
                delivery_mode: EnumValue::from(ProtoDeliveryMode::DELIVERY_MODE_DIRECT_STREAM),
                stream_url: format!(
                    "https://cdn.example.invalid/files/video-{n}.{}",
                    self.container
                ),
                container: self.container.clone(),
                video_codec: "h264".into(),
                audio_codec: "aac".into(),
                hdr_profile: EnumValue::from(HdrProfile::HDR_PROFILE_SDR),
                height: 1080,
                size_bytes: 500_000_000,
                supports_byte_range: true,
                expires_at: MessageField::some(Timestamp {
                    seconds: OffsetDateTime::now_utc().unix_timestamp() + 3600,
                    nanos: 0,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        }))
    }

    async fn release_source_session<'a>(
        &'a self,
        _ctx: RequestContext,
        req: ServiceRequest<'_, ReleaseSourceSessionRequest>,
    ) -> ServiceResult<impl Encodable<ReleaseSourceSessionResponse> + Send + use<'a>> {
        self.released
            .lock()
            .await
            .push(req.to_owned_message().session_id);
        Ok(Response::new(ReleaseSourceSessionResponse::default()))
    }

    async fn prewarm_candidate<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, PrewarmCandidateRequest>,
    ) -> ServiceResult<impl Encodable<PrewarmCandidateResponse> + Send + use<'a>> {
        Ok(Response::new(PrewarmCandidateResponse::default()))
    }
}

struct FlexibleWorker {
    max_sessions: u32,
    output_container: String,
    playlist_name: String,
    counter: AtomicUsize,
    active: Mutex<BTreeSet<String>>,
    stopped: Mutex<Vec<String>>,
    seen_start_positions: Mutex<Vec<f64>>,
    error_queue: Mutex<Vec<ErrorCode>>,
}

impl FlexibleWorker {
    fn new(max_sessions: u32, output_container: &str, playlist_name: &str) -> Self {
        Self {
            max_sessions,
            output_container: output_container.to_owned(),
            playlist_name: playlist_name.to_owned(),
            counter: AtomicUsize::new(0),
            active: Mutex::new(BTreeSet::new()),
            stopped: Mutex::new(Vec::new()),
            seen_start_positions: Mutex::new(Vec::new()),
            error_queue: Mutex::new(Vec::new()),
        }
    }
}

impl PlaybackTransformPluginService for FlexibleWorker {
    async fn get_transform_capabilities<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetTransformCapabilitiesRequest>,
    ) -> ServiceResult<impl Encodable<GetTransformCapabilitiesResponse> + Send + use<'a>> {
        let active_count = self.active.lock().await.len() as u32;
        Ok(Response::new(GetTransformCapabilitiesResponse {
            capabilities: MessageField::some(TransformCapabilities {
                supported_modes: vec![
                    EnumValue::from(ProtoDeliveryMode::DELIVERY_MODE_LOSSLESS_REMUX),
                    EnumValue::from(ProtoDeliveryMode::DELIVERY_MODE_AUDIO_TRANSCODE),
                    EnumValue::from(ProtoDeliveryMode::DELIVERY_MODE_VIDEO_TRANSCODE),
                ],
                hardware_accel: vec![EnumValue::from(HardwareAccelKind::HARDWARE_ACCEL_KIND_NONE)],
                preserves_ass_subtitles: true,
                preserves_embedded_fonts: true,
                preserves_chapters: true,
                preserves_hdr_metadata: true,
                max_concurrent_sessions: self.max_sessions,
                active_sessions: active_count,
                ..Default::default()
            }),
            ..Default::default()
        }))
    }

    async fn plan_transform<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, PlanTransformRequest>,
    ) -> ServiceResult<impl Encodable<PlanTransformResponse> + Send + use<'a>> {
        Ok(Response::new(PlanTransformResponse {
            feasible: true,
            planned_mode: EnumValue::from(ProtoDeliveryMode::DELIVERY_MODE_LOSSLESS_REMUX),
            planned_hw_accel: EnumValue::from(HardwareAccelKind::HARDWARE_ACCEL_KIND_NONE),
            ..Default::default()
        }))
    }

    async fn start_transform_session<'a>(
        &'a self,
        _ctx: RequestContext,
        req: ServiceRequest<'_, StartTransformSessionRequest>,
    ) -> ServiceResult<impl Encodable<StartTransformSessionResponse> + Send + use<'a>> {
        let req = req.to_owned_message();
        self.seen_start_positions
            .lock()
            .await
            .push(req.start_position_seconds);
        let next_err = {
            let mut q = self.error_queue.lock().await;
            if q.is_empty() {
                None
            } else {
                Some(q.remove(0))
            }
        };
        if let Some(code) = next_err {
            return Err(ConnectError::new(code, "injected worker status"));
        }
        let mut active = self.active.lock().await;
        if active.len() as u32 >= self.max_sessions {
            return Err(ConnectError::resource_exhausted("worker capacity reached"));
        }
        let n = self.counter.fetch_add(1, Ordering::SeqCst) + 1;
        let sid = format!("tx-{n}");
        active.insert(sid.clone());
        let is_hls = self.output_container.eq_ignore_ascii_case("hls");
        let url = format!(
            "http://127.0.0.1:18080/sessions/{sid}/{}",
            self.playlist_name
        );
        Ok(Response::new(StartTransformSessionResponse {
            transform_session_id: sid.clone(),
            active_mode: EnumValue::from(ProtoDeliveryMode::DELIVERY_MODE_LOSSLESS_REMUX),
            playlist_or_stream_url: url.clone(),
            output_stream: MessageField::some(MediaStreamDescriptor {
                session_id: sid,
                delivery_mode: EnumValue::from(ProtoDeliveryMode::DELIVERY_MODE_LOSSLESS_REMUX),
                stream_url: url,
                container: self.output_container.clone(),
                video_codec: "avc1.640028".into(),
                audio_codec: "mp4a.40.2".into(),
                hdr_profile: EnumValue::from(HdrProfile::HDR_PROFILE_SDR),
                height: 1080,
                supports_byte_range: !is_hls,
                expires_at: MessageField::some(Timestamp {
                    seconds: OffsetDateTime::now_utc().unix_timestamp() + 3600,
                    nanos: 0,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        }))
    }

    async fn stop_transform_session<'a>(
        &'a self,
        _ctx: RequestContext,
        req: ServiceRequest<'_, StopTransformSessionRequest>,
    ) -> ServiceResult<impl Encodable<StopTransformSessionResponse> + Send + use<'a>> {
        let sid = req.to_owned_message().transform_session_id;
        self.active.lock().await.remove(&sid);
        self.stopped.lock().await.push(sid);
        Ok(Response::new(StopTransformSessionResponse::default()))
    }

    async fn probe_media<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, ProbeMediaRequest>,
    ) -> ServiceResult<impl Encodable<ProbeMediaResponse> + Send + use<'a>> {
        Err::<Response<ProbeMediaResponse>, _>(ConnectError::unimplemented(
            "probe disabled in fixture",
        ))
    }

    async fn generate_trickplay<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GenerateTrickplayRequest>,
    ) -> ServiceResult<impl Encodable<GenerateTrickplayResponse> + Send + use<'a>> {
        Err::<Response<GenerateTrickplayResponse>, _>(ConnectError::unimplemented(
            "trickplay disabled in fixture",
        ))
    }
}

fn hls_client() -> ClientCapabilities {
    ClientCapabilities {
        platform: "web".into(),
        player_engine: "hls-js".into(),
        direct_containers: vec!["hls".into()],
        video_codecs: vec!["h264".into()],
        audio_codecs: vec!["aac".into()],
        max_height: 1080,
        ..Default::default()
    }
}

#[tokio::test]
async fn hls_transform_emits_prefix_relay_url_concurrency_8_and_propagates_resume_position() {
    let indexer = Arc::new(StaticIndexer {
        candidates: vec![ReleaseCandidate {
            candidate_id: "cand-mkv".into(),
            title: "[Subs] Signal Test Anime - 01 [1080p][H264][AAC].mkv".into(),
            protocol: EnumValue::from(ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT),
            size_bytes: 500_000_000,
            ..Default::default()
        }],
    });
    let source = Arc::new(TrackingSource::new("mkv"));
    let worker = Arc::new(FlexibleWorker::new(2, "hls", "index.m3u8"));

    let router = PluginServiceExt::register(Arc::new(MockAuthPlugin), Router::new());
    let router = IdentityPluginServiceExt::register(Arc::new(MockAuthPlugin), router);
    let router = IndexerPluginServiceExt::register(indexer, router);
    let router = SourcePluginServiceExt::register(source, router);
    let router = PlaybackTransformPluginServiceExt::register(worker.clone(), router);
    let (addr, tx, task) = spawn_router(router).await;

    let plugins_yaml = format!(
        r#"  - id: mock_identity
    endpoint: "http://{addr}"
    categories: ["identity"]
  - id: indexer_mock
    endpoint: "http://{addr}"
    categories: ["indexer"]
  - id: source_mock
    endpoint: "http://{addr}"
    categories: ["source"]
  - id: worker_mock
    endpoint: "http://{addr}"
    categories: ["playback_transform"]"#
    );
    let cfg = build_config(&plugins_yaml, 2);
    let state =
        CoreState::new_in_memory(cfg, LoadedPresentation::default(), CoreSecrets::default())
            .unwrap();
    let media_id = Uuid::now_v7();
    let episode_id = Uuid::now_v7();
    let (media, episode) = seed_media_with_episode(media_id, episode_id);
    state
        .upsert_canonical_media(media, vec![episode])
        .await
        .unwrap();

    let pub_t = ServiceTransport::new(ConnectRpcService::new(build_public_router(state.clone())));
    let relay_t = ServiceTransport::new(ConnectRpcService::new(build_relay_control_router(
        state.clone(),
    )));
    let base_uri: Uri = "http://localhost".parse().unwrap();
    let (owner_cfg, profile_id) = login_owner(&pub_t, &base_uri).await;
    let playback = PlaybackServiceClient::new(pub_t, owner_cfg);
    let relay = RelayControlServiceClient::new(
        relay_t,
        ClientConfig::new(base_uri).with_protocol(Protocol::Connect),
    );

    // Save in-progress episode position (420.5s / 1440s) before resolving playback.
    playback
        .report_playback_progress(ReportPlaybackProgressRequest {
            profile_id: profile_id.to_string(),
            canonical_media_id: media_id.to_string(),
            canonical_episode_id: Some(episode_id.to_string()),
            position_seconds: 420.5,
            duration_seconds: 1440.0,
            idempotency_key: "resume-hint-1".into(),
            ..Default::default()
        })
        .await
        .expect("progress saved");

    let resolved = playback
        .resolve_playback(ResolvePlaybackRequest {
            profile_id: profile_id.to_string(),
            canonical_media_id: media_id.to_string(),
            canonical_episode_id: Some(episode_id.to_string()),
            client: MessageField::some(hls_client()),
            ..Default::default()
        })
        .await
        .expect("HLS resolve succeeds")
        .into_view()
        .to_owned_message();

    let stream = resolved.primary_stream.into_option().unwrap();
    let tail = stream
        .stream_url
        .strip_prefix("https://watch.example.test/media/streams/")
        .expect("HLS stream URL must use public /media/streams/ base");
    let (ticket, filename) = tail
        .rsplit_once('/')
        .expect("HLS stream URL must include trailing /index.m3u8");
    assert_eq!(filename, "index.m3u8");
    assert!(!ticket.contains('/'));

    let grant = relay
        .resolve_relay_grant(ResolveRelayGrantRequest {
            ticket: ticket.to_owned(),
            expected_kind: EnumValue::from(RelayGrantKind::RELAY_GRANT_KIND_STREAM),
            relay_instance_id: "relay-hls".into(),
            ..Default::default()
        })
        .await
        .expect("ResolveRelayGrant succeeds for HLS ticket")
        .into_view()
        .to_owned_message()
        .grant
        .into_option()
        .unwrap();
    assert!(grant.upstream_url.ends_with("/sessions/tx-1/index.m3u8"));
    assert_eq!(
        grant.content_type.as_deref(),
        Some("application/vnd.apple.mpegurl")
    );
    assert_eq!(grant.limits.as_option().unwrap().max_concurrent_streams, 8);
    assert!(!grant.supports_byte_range);

    assert_eq!(
        worker.seen_start_positions.lock().await.as_slice(),
        &[420.5]
    );

    // Non-HLS progressive transform must keep 0.0 start_position_seconds so single-file
    // outputs remain 0-based even when saved resume progress exists.
    let _ = playback
        .resolve_playback(ResolvePlaybackRequest {
            profile_id: profile_id.to_string(),
            canonical_media_id: media_id.to_string(),
            canonical_episode_id: Some(episode_id.to_string()),
            client: MessageField::some(ClientCapabilities {
                direct_containers: vec!["mp4".into()],
                video_codecs: vec!["h264".into()],
                audio_codecs: vec!["aac".into()],
                max_height: 1080,
                ..Default::default()
            }),
            ..Default::default()
        })
        .await;
    assert_eq!(
        worker.seen_start_positions.lock().await.as_slice(),
        &[420.5, 0.0]
    );

    // Non-HLS direct stream must keep `/media/streams/{ticket}` (no trailing segment) and concurrency 4.
    let direct = playback
        .resolve_playback(ResolvePlaybackRequest {
            profile_id: profile_id.to_string(),
            canonical_media_id: media_id.to_string(),
            canonical_episode_id: Some(episode_id.to_string()),
            client: MessageField::some(ClientCapabilities {
                direct_containers: vec!["mkv".into()],
                video_codecs: vec!["h264".into()],
                audio_codecs: vec!["aac".into()],
                max_height: 1080,
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .expect("direct resolve succeeds")
        .into_view()
        .to_owned_message();
    let direct_stream = direct.primary_stream.into_option().unwrap();
    let direct_ticket = direct_stream
        .stream_url
        .strip_prefix("https://watch.example.test/media/streams/")
        .unwrap();
    assert!(
        !direct_ticket.contains('/'),
        "non-HLS direct URL must remain /media/streams/{{ticket}}, got {}",
        direct_stream.stream_url
    );
    let direct_grant = relay
        .resolve_relay_grant(ResolveRelayGrantRequest {
            ticket: direct_ticket.to_owned(),
            expected_kind: EnumValue::from(RelayGrantKind::RELAY_GRANT_KIND_STREAM),
            relay_instance_id: "relay-direct".into(),
            ..Default::default()
        })
        .await
        .expect("direct grant resolves")
        .into_view()
        .to_owned_message()
        .grant
        .into_option()
        .unwrap();
    assert_eq!(
        direct_grant
            .limits
            .as_option()
            .unwrap()
            .max_concurrent_streams,
        4
    );

    // Completed episode (>= 85%) resets warm-start hint to 0.0 on rewatch.
    playback
        .report_playback_progress(ReportPlaybackProgressRequest {
            profile_id: profile_id.to_string(),
            canonical_media_id: media_id.to_string(),
            canonical_episode_id: Some(episode_id.to_string()),
            position_seconds: 1380.0,
            duration_seconds: 1440.0,
            idempotency_key: "resume-hint-complete".into(),
            ..Default::default()
        })
        .await
        .expect("completion saved");
    playback
        .resolve_playback(ResolvePlaybackRequest {
            profile_id: profile_id.to_string(),
            canonical_media_id: media_id.to_string(),
            canonical_episode_id: Some(episode_id.to_string()),
            client: MessageField::some(hls_client()),
            ..Default::default()
        })
        .await
        .expect("rewatch resolve succeeds");
    assert_eq!(
        worker.seen_start_positions.lock().await.as_slice(),
        &[420.5, 0.0, 0.0]
    );

    let _ = tx.send(());
    let _ = task.await;
}

#[tokio::test]
async fn profile_self_preemption_reclaims_single_worker_slot_without_touching_other_profiles() {
    let indexer = Arc::new(StaticIndexer {
        candidates: vec![ReleaseCandidate {
            candidate_id: "cand-mkv".into(),
            title: "[Subs] Signal Test Anime - 01 [1080p][H264][AAC].mkv".into(),
            protocol: EnumValue::from(ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT),
            size_bytes: 500_000_000,
            ..Default::default()
        }],
    });
    let source = Arc::new(TrackingSource::new("mkv"));
    let worker = Arc::new(FlexibleWorker::new(1, "hls", "index.m3u8"));

    let router = PluginServiceExt::register(Arc::new(MockAuthPlugin), Router::new());
    let router = IdentityPluginServiceExt::register(Arc::new(MockAuthPlugin), router);
    let router = IndexerPluginServiceExt::register(indexer, router);
    let router = SourcePluginServiceExt::register(source.clone(), router);
    let router = PlaybackTransformPluginServiceExt::register(worker.clone(), router);
    let (addr, tx, task) = spawn_router(router).await;

    let plugins_yaml = format!(
        r#"  - id: mock_identity
    endpoint: "http://{addr}"
    categories: ["identity"]
  - id: indexer_mock
    endpoint: "http://{addr}"
    categories: ["indexer"]
  - id: source_mock
    endpoint: "http://{addr}"
    categories: ["source"]
  - id: worker_mock
    endpoint: "http://{addr}"
    categories: ["playback_transform"]"#
    );
    let cfg = build_config(&plugins_yaml, 1);
    let state =
        CoreState::new_in_memory(cfg, LoadedPresentation::default(), CoreSecrets::default())
            .unwrap();
    let media_id = Uuid::now_v7();
    let episode_id = Uuid::now_v7();
    let (media, episode) = seed_media_with_episode(media_id, episode_id);
    state
        .upsert_canonical_media(media, vec![episode])
        .await
        .unwrap();

    let pub_t = ServiceTransport::new(ConnectRpcService::new(build_public_router(state.clone())));
    let relay_t = ServiceTransport::new(ConnectRpcService::new(build_relay_control_router(
        state.clone(),
    )));
    let base_uri: Uri = "http://localhost".parse().unwrap();
    let (owner_cfg, profile_a) = login_owner(&pub_t, &base_uri).await;
    let profile_b = ProfileServiceClient::new(pub_t.clone(), owner_cfg.clone())
        .create_profile(CreateProfileRequest {
            name: "Second Profile".into(),
            ..Default::default()
        })
        .await
        .expect("create second profile")
        .into_view()
        .to_owned_message()
        .profile
        .into_option()
        .unwrap()
        .profile_id;

    let playback = PlaybackServiceClient::new(pub_t, owner_cfg);
    let relay = RelayControlServiceClient::new(
        relay_t,
        ClientConfig::new(base_uri).with_protocol(Protocol::Connect),
    );

    // 1. Profile A occupies the sole 1/1 worker slot.
    let first = playback
        .resolve_playback(ResolvePlaybackRequest {
            profile_id: profile_a.to_string(),
            canonical_media_id: media_id.to_string(),
            canonical_episode_id: Some(episode_id.to_string()),
            client: MessageField::some(hls_client()),
            ..Default::default()
        })
        .await
        .expect("Profile A first transform succeeds")
        .into_view()
        .to_owned_message();
    let first_url = first.primary_stream.into_option().unwrap().stream_url;
    let first_ticket = first_url
        .strip_prefix("https://watch.example.test/media/streams/")
        .unwrap()
        .rsplit_once('/')
        .unwrap()
        .0
        .to_owned();
    assert_eq!(worker.active.lock().await.len(), 1);

    // 2. Profile B must NOT preempt Profile A and must fail on the 1/1 concurrency cap.
    let other_err = playback
        .resolve_playback(ResolvePlaybackRequest {
            profile_id: profile_b,
            canonical_media_id: media_id.to_string(),
            canonical_episode_id: Some(episode_id.to_string()),
            client: MessageField::some(hls_client()),
            ..Default::default()
        })
        .await
        .expect_err("different profile must not preempt Profile A's slot");
    assert_eq!(other_err.code, ErrorCode::FailedPrecondition);
    assert!(worker.stopped.lock().await.is_empty());
    assert!(worker.active.lock().await.contains("tx-1"));

    // 3. Profile A re-resolving without StopPlaybackSession self-preempts tx-1 and succeeds.
    let second = playback
        .resolve_playback(ResolvePlaybackRequest {
            profile_id: profile_a.to_string(),
            canonical_media_id: media_id.to_string(),
            canonical_episode_id: Some(episode_id.to_string()),
            client: MessageField::some(hls_client()),
            ..Default::default()
        })
        .await
        .expect("Profile A self-preemption must reclaim 1/1 slot and succeed")
        .into_view()
        .to_owned_message();
    let second_stream = second.primary_stream.into_option().unwrap();
    assert!(second_stream.stream_url.ends_with("/index.m3u8"));
    assert_eq!(worker.stopped.lock().await.as_slice(), &["tx-1"]);
    // Profile B's rejected attempt released `src-session-2`, and Profile A's self-preemption
    // released `src-session-1`.
    assert_eq!(
        source.released.lock().await.as_slice(),
        &["src-session-2", "src-session-1"]
    );
    assert_eq!(worker.active.lock().await.len(), 1);
    assert!(worker.active.lock().await.contains("tx-2"));

    // Prior session's relay grant must be immediately revoked.
    let revoked_err = relay
        .resolve_relay_grant(ResolveRelayGrantRequest {
            ticket: first_ticket,
            expected_kind: EnumValue::from(RelayGrantKind::RELAY_GRANT_KIND_STREAM),
            relay_instance_id: "relay-preempt".into(),
            ..Default::default()
        })
        .await
        .expect_err("preempted session grant must be revoked");
    assert_eq!(revoked_err.code, ErrorCode::FailedPrecondition);

    let _ = tx.send(());
    let _ = task.await;
}

#[tokio::test]
async fn circuit_breaker_exempts_non_infra_errors_and_teardown_bypasses_open_breaker() {
    let indexer = Arc::new(StaticIndexer {
        candidates: vec![ReleaseCandidate {
            candidate_id: "cand-mkv".into(),
            title: "[Subs] Signal Test Anime - 01 [1080p][H264][AAC].mkv".into(),
            protocol: EnumValue::from(ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT),
            size_bytes: 500_000_000,
            ..Default::default()
        }],
    });
    let source = Arc::new(TrackingSource::new("mkv"));
    let worker = Arc::new(FlexibleWorker::new(2, "hls", "index.m3u8"));
    // Queue all 6 non-infrastructure error codes (well above failure_threshold = 2).
    *worker.error_queue.lock().await = vec![
        ErrorCode::FailedPrecondition,
        ErrorCode::ResourceExhausted,
        ErrorCode::InvalidArgument,
        ErrorCode::DataLoss,
        ErrorCode::NotFound,
        ErrorCode::AlreadyExists,
    ];

    let router = PluginServiceExt::register(Arc::new(MockAuthPlugin), Router::new());
    let router = IdentityPluginServiceExt::register(Arc::new(MockAuthPlugin), router);
    let router = IndexerPluginServiceExt::register(indexer, router);
    let router = SourcePluginServiceExt::register(source.clone(), router);
    let router = PlaybackTransformPluginServiceExt::register(worker.clone(), router);
    let (addr, tx, task) = spawn_router(router).await;

    let plugins_yaml = format!(
        r#"  - id: mock_identity
    endpoint: "http://{addr}"
    categories: ["identity"]
  - id: indexer_mock
    endpoint: "http://{addr}"
    categories: ["indexer"]
  - id: source_mock
    endpoint: "http://{addr}"
    categories: ["source"]
    circuit_breaker: {{ failure_threshold: 1, cooldown_seconds: 60 }}
  - id: worker_mock
    endpoint: "http://{addr}"
    categories: ["playback_transform"]
    circuit_breaker: {{ failure_threshold: 1, cooldown_seconds: 60 }}"#
    );
    let cfg = build_config(&plugins_yaml, 2);
    let state =
        CoreState::new_in_memory(cfg, LoadedPresentation::default(), CoreSecrets::default())
            .unwrap();
    let media_id = Uuid::now_v7();
    let episode_id = Uuid::now_v7();
    let (media, episode) = seed_media_with_episode(media_id, episode_id);
    state
        .upsert_canonical_media(media, vec![episode])
        .await
        .unwrap();

    let pub_t = ServiceTransport::new(ConnectRpcService::new(build_public_router(state.clone())));
    let ops_t = ServiceTransport::new(ConnectRpcService::new(build_ops_router(state.clone())));
    let base_uri: Uri = "http://localhost".parse().unwrap();
    let (owner_cfg, profile_id) = login_owner(&pub_t, &base_uri).await;
    let profile_b = ProfileServiceClient::new(pub_t.clone(), owner_cfg.clone())
        .create_profile(CreateProfileRequest {
            name: "Breaker Probe".into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_view()
        .to_owned_message()
        .profile
        .into_option()
        .unwrap()
        .profile_id;
    let playback = PlaybackServiceClient::new(pub_t, owner_cfg);
    let ops = OpsServiceClient::new(
        ops_t,
        ClientConfig::new(base_uri).with_protocol(Protocol::Connect),
    );

    // 1. Six consecutive non-infrastructure errors must NOT trip the worker breaker.
    for _ in 0..6 {
        let err = playback
            .resolve_playback(ResolvePlaybackRequest {
                profile_id: profile_id.to_string(),
                canonical_media_id: media_id.to_string(),
                canonical_episode_id: Some(episode_id.to_string()),
                client: MessageField::some(hls_client()),
                ..Default::default()
            })
            .await
            .expect_err("injected non-infra error rejects attempt");
        assert_eq!(err.code, ErrorCode::FailedPrecondition);
    }
    let statuses = ops
        .list_plugin_statuses(ListPluginStatusesRequest::default())
        .await
        .unwrap()
        .into_view()
        .to_owned_message()
        .plugins;
    let worker_status = statuses
        .iter()
        .find(|p| {
            p.manifest
                .as_option()
                .is_some_and(|m| m.id == "worker_mock")
        })
        .unwrap();
    assert_eq!(
        worker_status.circuit_breaker,
        EnumValue::from(CircuitBreakerState::CIRCUIT_BREAKER_STATE_CLOSED)
    );
    assert_ne!(
        worker_status.health,
        EnumValue::from(HealthState::HEALTH_STATE_UNHEALTHY)
    );

    // 2. Open a live session (queue is now empty -> succeeds).
    let live = playback
        .resolve_playback(ResolvePlaybackRequest {
            profile_id: profile_id.to_string(),
            canonical_media_id: media_id.to_string(),
            canonical_episode_id: Some(episode_id.to_string()),
            client: MessageField::some(hls_client()),
            ..Default::default()
        })
        .await
        .expect("live session opens after non-infra rejections")
        .into_view()
        .to_owned_message();
    let live_session_id = live.primary_stream.into_option().unwrap().session_id;
    assert!(worker.active.lock().await.contains("tx-1"));

    // 3. Trip BOTH worker and source circuit breakers via infrastructure errors (`Unavailable`, `DeadlineExceeded`).
    *worker.error_queue.lock().await = vec![ErrorCode::Unavailable];
    let _ = playback
        .resolve_playback(ResolvePlaybackRequest {
            profile_id: profile_b.clone(),
            canonical_media_id: media_id.to_string(),
            canonical_episode_id: Some(episode_id.to_string()),
            client: MessageField::some(hls_client()),
            ..Default::default()
        })
        .await
        .expect_err("worker Unavailable must fail resolve and trip breaker");

    *source.fail_with.lock().await = Some(ErrorCode::DeadlineExceeded);
    let _ = playback
        .resolve_playback(ResolvePlaybackRequest {
            profile_id: profile_b.clone(),
            canonical_media_id: media_id.to_string(),
            canonical_episode_id: Some(episode_id.to_string()),
            client: MessageField::some(hls_client()),
            ..Default::default()
        })
        .await
        .expect_err("source DeadlineExceeded must fail resolve and trip breaker");

    let statuses_open = ops
        .list_plugin_statuses(ListPluginStatusesRequest::default())
        .await
        .unwrap()
        .into_view()
        .to_owned_message()
        .plugins;
    let worker_open = statuses_open
        .iter()
        .find(|p| {
            p.manifest
                .as_option()
                .is_some_and(|m| m.id == "worker_mock")
        })
        .unwrap();
    let source_open = statuses_open
        .iter()
        .find(|p| {
            p.manifest
                .as_option()
                .is_some_and(|m| m.id == "source_mock")
        })
        .unwrap();
    assert_eq!(
        worker_open.circuit_breaker,
        EnumValue::from(CircuitBreakerState::CIRCUIT_BREAKER_STATE_OPEN),
        "worker breaker must be OPEN after Unavailable + Internal"
    );
    assert_eq!(
        source_open.circuit_breaker,
        EnumValue::from(CircuitBreakerState::CIRCUIT_BREAKER_STATE_OPEN),
        "source breaker must be OPEN after DeadlineExceeded"
    );

    // 4. Teardown (StopTransformSession + ReleaseSourceSession) MUST bypass open breakers!
    let stopped = playback
        .stop_playback_session(StopPlaybackSessionRequest {
            profile_id: profile_id.to_string(),
            playback_session_id: live_session_id,
            ..Default::default()
        })
        .await
        .expect("StopPlaybackSession must succeed even with OPEN circuit breakers")
        .into_view()
        .to_owned_message();
    assert!(stopped.released);
    assert_eq!(worker.stopped.lock().await.as_slice(), &["tx-1"]);
    assert!(worker.active.lock().await.is_empty());
    assert!(
        source
            .released
            .lock()
            .await
            .iter()
            .any(|id| id == "src-session-7"),
        "ReleaseSourceSession must bypass open source breaker, released: {:?}",
        source.released.lock().await
    );

    let _ = tx.send(());
    let _ = task.await;
}
