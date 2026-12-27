//! Unit & in-process ConnectRPC tests for `core#50`:
//! - `RelayControlService` auth, `ResolveRelayGrant`, `RenewRelayGrant`, `WatchRevocations`
//! - Mandatory `/media/` delivery (zero upstream URLs/headers to clients; fail-closed without relay)
//! - Tier 5 alternative compatible release before Tier 6 last-resort video transcode
//! - Bounded failover (`max_failover_attempts`, `resolution_deadline_ms`) & exact `FallbackTrace`.

use std::time::Duration;

use suyori_contracts::suyori::api::v1::{
    PlaybackFailureReason, ReportPlaybackFailureRequest, StopPlaybackSessionRequest,
};
use suyori_contracts::suyori::plugin::v1::{
    GenerateTrickplayRequest, GenerateTrickplayResponse, GetTransformCapabilitiesRequest,
    GetTransformCapabilitiesResponse, PlanTransformRequest, PlanTransformResponse,
    PlaybackTransformPluginService, PlaybackTransformPluginServiceExt, ProbeMediaRequest,
    ProbeMediaResponse, StartTransformSessionRequest, StartTransformSessionResponse,
    StopTransformSessionRequest, StopTransformSessionResponse, TransformCapabilities,
};
use suyori_contracts::suyori::relay::v1::{
    RelayControlServiceClient, RelayGrantKind, RelayRenewalReason, RenewRelayGrantRequest,
    ResolveRelayGrantRequest, RevocationEventKind, WatchRevocationsRequest,
};
use suyori_server::build_relay_control_router;

use super::*;

fn seed_media(media_id: Uuid) -> CanonicalMedia {
    CanonicalMedia {
        canonical_id: media_id,
        domain: MediaDomain::Anime,
        anime_format: Some(AnimeFormat::Tv),
        release_status: ReleaseStatus::Finished,
        primary_title: "Relay Verification Title".into(),
        titles: Vec::new(),
        synopses: Vec::new(),
        release_year: Some(2025),
        started_at: None,
        ended_at: None,
        backdrop_url: None,
        next_airing_episode: None,
        next_airing_at: None,
        total_episodes: Some(12),
        runtime_seconds: Some(1440),
        genres: Vec::new(),
        tags: Vec::new(),
        studios: Vec::new(),
        community_score: None,
        artwork: Vec::new(),
        is_adult: false,
        franchise_root_id: None,
        external_ids: Vec::new(),
        relations: Vec::new(),
        updated_at: OffsetDateTime::now_utc(),
    }
}

struct ConfigurableSource {
    calls: AtomicUsize,
    fail_all: bool,
    delay_ms: u64,
    emit_headers: bool,
    resolved: Mutex<Vec<String>>,
    released: Mutex<Vec<String>>,
}

impl SourcePluginService for ConfigurableSource {
    async fn get_source_capabilities<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetSourceCapabilitiesRequest>,
    ) -> ServiceResult<impl Encodable<GetSourceCapabilitiesResponse> + Send + use<'a>> {
        Ok(Response::new(GetSourceCapabilitiesResponse::default()))
    }

    async fn check_availability<'a>(
        &'a self,
        _ctx: RequestContext,
        req: ServiceRequest<'_, CheckAvailabilityRequest>,
    ) -> ServiceResult<impl Encodable<CheckAvailabilityResponse> + Send + use<'a>> {
        let items = req
            .to_owned_message()
            .candidates
            .into_iter()
            .map(|c| CandidateAvailability {
                candidate_id: c.candidate_id,
                state: EnumValue::from(AvailabilityState::AVAILABILITY_STATE_INSTANT_CACHED),
                ..Default::default()
            })
            .collect();
        Ok(Response::new(CheckAvailabilityResponse {
            items,
            ..Default::default()
        }))
    }

    async fn prewarm_candidate<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, PrewarmCandidateRequest>,
    ) -> ServiceResult<impl Encodable<PrewarmCandidateResponse> + Send + use<'a>> {
        Err::<Response<PrewarmCandidateResponse>, _>(ConnectError::unimplemented("unused"))
    }

    async fn resolve_stream<'a>(
        &'a self,
        _ctx: RequestContext,
        req: ServiceRequest<'_, ResolveStreamRequest>,
    ) -> ServiceResult<impl Encodable<ResolveStreamResponse> + Send + use<'a>> {
        let cand = req
            .to_owned_message()
            .candidate
            .into_option()
            .ok_or_else(|| ConnectError::invalid_argument("missing candidate"))?;
        let attempt = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        self.resolved.lock().await.push(cand.candidate_id.clone());
        if self.delay_ms > 0 {
            tokio::time::sleep(Duration::from_millis(self.delay_ms)).await;
        }
        if self.fail_all {
            return Err(ConnectError::unavailable("upstream source failed"));
        }
        let required_headers = if self.emit_headers {
            [
                (
                    "Authorization".into(),
                    format!("Bearer secret-upstream-{attempt}"),
                ),
                ("X-Upstream-Secret".into(), "never-expose".into()),
            ]
            .into_iter()
            .collect()
        } else {
            Default::default()
        };
        let is_hevc = cand.title.to_ascii_lowercase().contains("hevc");
        let container = if cand.title.to_ascii_lowercase().contains(".mkv") {
            "mkv"
        } else {
            "mp4"
        };
        Ok(Response::new(ResolveStreamResponse {
            stream: MessageField::some(MediaStreamDescriptor {
                session_id: format!("src-{}-{attempt}", cand.candidate_id),
                delivery_mode: EnumValue::from(ProtoDeliveryMode::DELIVERY_MODE_DIRECT_REDIRECT),
                stream_url: format!(
                    "https://upstream-cdn.example.invalid/private-token-{attempt}/{}.{container}",
                    cand.candidate_id
                ),
                required_headers,
                container: container.into(),
                video_codec: if is_hevc { "hevc" } else { "h264" }.into(),
                audio_codec: "aac".into(),
                hdr_profile: EnumValue::from(HdrProfile::HDR_PROFILE_SDR),
                width: 1920,
                height: 1080,
                size_bytes: cand.size_bytes,
                supports_byte_range: true,
                expires_at: MessageField::some(Timestamp {
                    seconds: OffsetDateTime::now_utc().unix_timestamp() + 300,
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
}

struct MockTransformWorker {
    starts: AtomicUsize,
}

impl PlaybackTransformPluginService for MockTransformWorker {
    async fn get_transform_capabilities<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetTransformCapabilitiesRequest>,
    ) -> ServiceResult<impl Encodable<GetTransformCapabilitiesResponse> + Send + use<'a>> {
        Ok(Response::new(GetTransformCapabilitiesResponse {
            capabilities: MessageField::some(TransformCapabilities {
                supported_modes: vec![
                    EnumValue::from(ProtoDeliveryMode::DELIVERY_MODE_LOSSLESS_REMUX),
                    EnumValue::from(ProtoDeliveryMode::DELIVERY_MODE_AUDIO_TRANSCODE),
                    EnumValue::from(ProtoDeliveryMode::DELIVERY_MODE_VIDEO_TRANSCODE),
                ],
                hardware_accel: vec![EnumValue::from(
                    suyori_contracts::suyori::common::v1::HardwareAccelKind::HARDWARE_ACCEL_KIND_NONE,
                )],
                max_concurrent_sessions: 4,
                active_sessions: 0,
                ..Default::default()
            }),
            ..Default::default()
        }))
    }

    async fn start_transform_session<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, StartTransformSessionRequest>,
    ) -> ServiceResult<impl Encodable<StartTransformSessionResponse> + Send + use<'a>> {
        self.starts.fetch_add(1, Ordering::SeqCst);
        Err::<Response<StartTransformSessionResponse>, _>(ConnectError::failed_precondition(
            "video transcode should not have been started",
        ))
    }

    async fn stop_transform_session<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, StopTransformSessionRequest>,
    ) -> ServiceResult<impl Encodable<StopTransformSessionResponse> + Send + use<'a>> {
        Ok(Response::new(StopTransformSessionResponse::default()))
    }

    async fn probe_media<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, ProbeMediaRequest>,
    ) -> ServiceResult<impl Encodable<ProbeMediaResponse> + Send + use<'a>> {
        Err::<Response<ProbeMediaResponse>, _>(ConnectError::unimplemented("unused"))
    }

    async fn generate_trickplay<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GenerateTrickplayRequest>,
    ) -> ServiceResult<impl Encodable<GenerateTrickplayResponse> + Send + use<'a>> {
        Err::<Response<GenerateTrickplayResponse>, _>(ConnectError::unimplemented("unused"))
    }

    async fn plan_transform<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, PlanTransformRequest>,
    ) -> ServiceResult<impl Encodable<PlanTransformResponse> + Send + use<'a>> {
        Err::<Response<PlanTransformResponse>, _>(ConnectError::unimplemented("unused"))
    }
}

fn build_relay_test_config(
    plugins_yaml: &str,
    extra_yaml: &str,
    include_relay: bool,
) -> EffectiveConfig {
    let relay_yaml = if include_relay {
        r#"media_relay:
  public_base_url: "https://watch.example.test/media"
  internal_base_url: "http://127.0.0.1:8082/media"
  control_endpoint: "http://127.0.0.1:9091"
  ticket_signing_key_file: "file:///run/secrets/relay-key"
  control_auth_token_file: "file:///run/secrets/relay-auth"
  ticket_ttl_seconds: 900
  revocation:
    heartbeat_seconds: 15
    replay_buffer_size: 64
"#
    } else {
        ""
    };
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
    group_mappings:
      owners: [owner]
{relay_yaml}
{extra_yaml}
plugins:
{plugins_yaml}
"#
    );
    ServerConfig::from_yaml_str(&yaml).expect("valid relay test ServerConfig")
}

#[tokio::test]
async fn relay_control_service_auth_resolve_renew_and_active_revocation_end_to_end() {
    let indexer = Arc::new(MockIndexerPlugin {
        candidates: vec![
            ReleaseCandidate {
                candidate_id: "cand-primary".into(),
                title: "[Group] Relay Verification Title - 01 [1080p][H264][AAC].mp4".into(),
                protocol: EnumValue::from(ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT),
                indexer_name: "mock_indexer".into(),
                size_bytes: 900_000_000,
                ..Default::default()
            },
            ReleaseCandidate {
                candidate_id: "cand-backup".into(),
                title: "[Group] Relay Verification Title - 01 [720p][H264][AAC].mp4".into(),
                protocol: EnumValue::from(ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT),
                indexer_name: "mock_indexer".into(),
                size_bytes: 500_000_000,
                ..Default::default()
            },
        ],
    });
    let source = Arc::new(ConfigurableSource {
        calls: AtomicUsize::new(0),
        fail_all: false,
        delay_ms: 0,
        emit_headers: true,
        resolved: Mutex::new(Vec::new()),
        released: Mutex::new(Vec::new()),
    });
    let router = PluginServiceExt::register(Arc::new(MockAuthPlugin), Router::new());
    let router = IdentityPluginServiceExt::register(Arc::new(MockAuthPlugin), router);
    let router = IndexerPluginServiceExt::register(indexer, router);
    let router = SourcePluginServiceExt::register(source.clone(), router);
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
    categories: ["source"]"#
    );

    // 1. Fail closed when media_relay is absent.
    let no_relay_cfg = build_relay_test_config(&plugins_yaml, "", false);
    let no_relay_state = CoreState::new_in_memory(
        no_relay_cfg,
        LoadedPresentation::default(),
        CoreSecrets::default(),
    )
    .unwrap();
    let media_id = Uuid::now_v7();
    no_relay_state
        .upsert_canonical_media(seed_media(media_id), Vec::new())
        .await
        .unwrap();
    let pub_t = ServiceTransport::new(ConnectRpcService::new(build_public_router(
        no_relay_state.clone(),
    )));
    let base_uri: Uri = "http://localhost".parse().unwrap();
    let (owner_cfg, profile_id) = login_owner(&pub_t, &base_uri).await;
    let err = PlaybackServiceClient::new(pub_t, owner_cfg)
        .resolve_playback(ResolvePlaybackRequest {
            profile_id: profile_id.to_string(),
            canonical_media_id: media_id.to_string(),
            ..Default::default()
        })
        .await
        .expect_err("must fail closed without media_relay");
    assert_eq!(err.code, ErrorCode::FailedPrecondition);

    // 2. Full flow with media_relay + bearer control auth token.
    let cfg = build_relay_test_config(&plugins_yaml, "", true);
    let secrets = CoreSecrets {
        relay_control_auth_token: Some("relay-control-secret-token".into()),
        ..Default::default()
    };
    let state = CoreState::new_in_memory(cfg, LoadedPresentation::default(), secrets).unwrap();
    state
        .upsert_canonical_media(seed_media(media_id), Vec::new())
        .await
        .unwrap();

    let pub_t = ServiceTransport::new(ConnectRpcService::new(build_public_router(state.clone())));
    let relay_t = ServiceTransport::new(ConnectRpcService::new(build_relay_control_router(
        state.clone(),
    )));
    let (owner_cfg, profile_id) = login_owner(&pub_t, &base_uri).await;

    let playback = PlaybackServiceClient::new(pub_t.clone(), owner_cfg.clone());
    let resolved = playback
        .resolve_playback(ResolvePlaybackRequest {
            profile_id: profile_id.to_string(),
            canonical_media_id: media_id.to_string(),
            client: MessageField::some(ClientCapabilities {
                direct_containers: vec!["mp4".into()],
                video_codecs: vec!["h264".into()],
                audio_codecs: vec!["aac".into()],
                max_height: 1080,
                supports_webgpu: true,
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .expect("ResolvePlayback succeeds")
        .into_view()
        .to_owned_message();

    let stream = resolved.primary_stream.into_option().unwrap();
    assert_eq!(
        stream.delivery_mode,
        EnumValue::from(ProtoDeliveryMode::DELIVERY_MODE_DIRECT_STREAM)
    );
    let ticket = stream
        .stream_url
        .strip_prefix("https://watch.example.test/media/streams/")
        .expect("stream_url must use /media/streams/ ticket prefix")
        .to_owned();
    assert!(ticket.starts_with("v1."));
    assert!(stream.required_headers.is_empty());
    assert!(!stream.stream_url.contains("upstream-cdn.example.invalid"));

    // Unauthenticated & wrong bearer token rejected on RelayControlService.
    let unauthed_relay = RelayControlServiceClient::new(
        relay_t.clone(),
        ClientConfig::new(base_uri.clone()).with_protocol(Protocol::Connect),
    );
    let unauth_err = unauthed_relay
        .resolve_relay_grant(ResolveRelayGrantRequest {
            ticket: ticket.clone(),
            expected_kind: EnumValue::from(RelayGrantKind::RELAY_GRANT_KIND_STREAM),
            relay_instance_id: "relay-1".into(),
            ..Default::default()
        })
        .await
        .expect_err("missing bearer token must fail");
    assert_eq!(unauth_err.code, ErrorCode::Unauthenticated);

    let authed_relay_cfg = ClientConfig::new(base_uri.clone())
        .with_protocol(Protocol::Connect)
        .with_default_header(
            http::header::AUTHORIZATION,
            HeaderValue::from_static("Bearer relay-control-secret-token"),
        );
    let relay = RelayControlServiceClient::new(relay_t.clone(), authed_relay_cfg.clone());

    // ResolveRelayGrant returns sealed upstream URL & headers to media-relay only.
    let grant = relay
        .resolve_relay_grant(ResolveRelayGrantRequest {
            ticket: ticket.clone(),
            expected_kind: EnumValue::from(RelayGrantKind::RELAY_GRANT_KIND_STREAM),
            relay_instance_id: "relay-1".into(),
            ..Default::default()
        })
        .await
        .expect("ResolveRelayGrant succeeds")
        .into_view()
        .to_owned_message()
        .grant
        .into_option()
        .unwrap();
    assert_eq!(grant.revision, 1);
    assert!(grant.renewable);
    assert_eq!(
        grant
            .destination_policy
            .as_option()
            .unwrap()
            .upstream_timeout_ms,
        15_000
    );
    assert!(grant.upstream_url.contains("private-token-1"));
    assert_eq!(
        grant
            .upstream_headers
            .get("X-Upstream-Secret")
            .map(String::as_str),
        Some("never-expose")
    );

    // WatchRevocations emits an immediate initial HEARTBEAT for readiness.
    let mut watch = relay
        .watch_revocations(WatchRevocationsRequest {
            relay_instance_id: "relay-1".into(),
            after_sequence: 0,
            ..Default::default()
        })
        .await
        .expect("WatchRevocations opens");
    let first_msg = tokio::time::timeout(Duration::from_secs(2), watch.message())
        .await
        .expect("initial heartbeat arrives immediately")
        .expect("stream ok")
        .expect("message present")
        .to_owned_message();
    assert_eq!(
        first_msg.event.as_option().unwrap().kind,
        EnumValue::from(RevocationEventKind::REVOCATION_EVENT_KIND_HEARTBEAT)
    );

    // RenewRelayGrant refreshes upstream URL and increments revision.
    let renewed = relay
        .renew_relay_grant(RenewRelayGrantRequest {
            ticket: ticket.clone(),
            grant_id: grant.grant_id.clone(),
            current_revision: 1,
            reason: EnumValue::from(RelayRenewalReason::RELAY_RENEWAL_REASON_UPSTREAM_REJECTED),
            upstream_status_code: Some(403),
            relay_instance_id: "relay-1".into(),
            ..Default::default()
        })
        .await
        .expect("RenewRelayGrant succeeds")
        .into_view()
        .to_owned_message()
        .grant
        .into_option()
        .unwrap();
    assert_eq!(renewed.revision, 2);
    assert!(renewed.upstream_url.contains("private-token-2"));

    // Second renewal supersedes renewed source session #2 and releases it immediately!
    let renewed2 = relay
        .renew_relay_grant(RenewRelayGrantRequest {
            ticket: ticket.clone(),
            grant_id: grant.grant_id.clone(),
            current_revision: 2,
            reason: EnumValue::from(RelayRenewalReason::RELAY_RENEWAL_REASON_UPSTREAM_REJECTED),
            upstream_status_code: Some(403),
            relay_instance_id: "relay-1".into(),
            ..Default::default()
        })
        .await
        .expect("second RenewRelayGrant succeeds")
        .into_view()
        .to_owned_message()
        .grant
        .into_option()
        .unwrap();
    assert_eq!(renewed2.revision, 3);
    assert!(renewed2.upstream_url.contains("private-token-3"));
    {
        let released = source.released.lock().await;
        assert!(
            released.contains(&"src-cand-primary-2".to_owned()),
            "superseded renewed source session must be released, got {released:?}"
        );
    }

    // Verify Finding #1: signed ticket spans full 30m session lease (> 15m) while renewable
    // RelayGrant.expires_at stays clamped to ticket_ttl_seconds/upstream expiry (<= 900s).
    let now_unix = OffsetDateTime::now_utc().unix_timestamp();
    let stream_exp = stream.expires_at.as_option().unwrap().seconds;
    assert!(
        stream_exp > now_unix + 1500 && stream_exp <= now_unix + 1805,
        "client ticket/session lease must span 30m (1800s) sliding window, got {}s",
        stream_exp - now_unix
    );
    let grant_exp = renewed2.expires_at.as_option().unwrap().seconds;
    assert!(
        grant_exp <= now_unix + 900,
        "renewable grant expiry must remain bounded by ticket_ttl_seconds (900s), got {}s",
        grant_exp - now_unix
    );

    // ReportPlaybackFailure immediately broadcasts SESSION_REVOKED and releases both original
    // and latest renewed source sessions!
    let failed = playback
        .report_playback_failure(ReportPlaybackFailureRequest {
            profile_id: profile_id.to_string(),
            playback_session_id: stream.session_id.clone(),
            reason: EnumValue::from(PlaybackFailureReason::PLAYBACK_FAILURE_REASON_DECODE),
            ..Default::default()
        })
        .await
        .expect("failover succeeds")
        .into_view()
        .to_owned_message();
    {
        let released = source.released.lock().await;
        assert!(
            released.contains(&"src-cand-primary-1".to_owned())
                && released.contains(&"src-cand-primary-2".to_owned())
                && released.contains(&"src-cand-primary-3".to_owned()),
            "teardown must release initial and all renewed source sessions, got {released:?}"
        );
    }
    let rev_msg = tokio::time::timeout(Duration::from_secs(2), watch.message())
        .await
        .expect("failover revocation arrives immediately")
        .expect("stream ok")
        .expect("message present")
        .to_owned_message();
    let rev_ev = rev_msg.event.as_option().unwrap();
    assert_eq!(
        rev_ev.kind,
        EnumValue::from(RevocationEventKind::REVOCATION_EVENT_KIND_SESSION_REVOKED)
    );
    assert_eq!(rev_ev.session_id, stream.session_id);
    assert_eq!(rev_ev.reason, "failover");

    // Renewal on revoked session MUST fail closed!
    let renew_revoked = relay
        .renew_relay_grant(RenewRelayGrantRequest {
            ticket: ticket.clone(),
            grant_id: grant.grant_id.clone(),
            current_revision: 2,
            reason: EnumValue::from(RelayRenewalReason::RELAY_RENEWAL_REASON_GRANT_EXPIRED),
            relay_instance_id: "relay-1".into(),
            ..Default::default()
        })
        .await
        .expect_err("revoked grant cannot renew");
    assert_eq!(renew_revoked.code, ErrorCode::FailedPrecondition);

    // Stop replacement session -> broadcasts SESSION_REVOKED with reason "session_stopped".
    let replacement = failed
        .playback
        .into_option()
        .unwrap()
        .primary_stream
        .into_option()
        .unwrap();
    playback
        .stop_playback_session(StopPlaybackSessionRequest {
            profile_id: profile_id.to_string(),
            playback_session_id: replacement.session_id.clone(),
            ..Default::default()
        })
        .await
        .expect("StopPlaybackSession succeeds");
    let stop_msg = tokio::time::timeout(Duration::from_secs(2), watch.message())
        .await
        .expect("stop revocation arrives immediately")
        .expect("stream ok")
        .expect("message present")
        .to_owned_message();
    let stop_ev = stop_msg.event.as_option().unwrap();
    assert_eq!(
        stop_ev.kind,
        EnumValue::from(RevocationEventKind::REVOCATION_EVENT_KIND_SESSION_REVOKED)
    );
    assert_eq!(stop_ev.session_id, replacement.session_id);
    assert_eq!(stop_ev.reason, "session_stopped");

    // Replica connecting or reconnecting with after_sequence=0 must replay retained
    // revocations before sending the immediate HEARTBEAT at head so a reconnect from
    // sequence 0 after a Core restart can never skip an active revocation.
    let mut from_zero = relay
        .watch_revocations(WatchRevocationsRequest {
            relay_instance_id: "relay-fresh".into(),
            after_sequence: 0,
            ..Default::default()
        })
        .await
        .expect("from_zero watch opens");
    let z1 = from_zero
        .message()
        .await
        .unwrap()
        .unwrap()
        .to_owned_message();
    let z2 = from_zero
        .message()
        .await
        .unwrap()
        .unwrap()
        .to_owned_message();
    let z3 = from_zero
        .message()
        .await
        .unwrap()
        .unwrap()
        .to_owned_message();
    assert_eq!(z1.event.as_option().unwrap().sequence, 1);
    assert_eq!(z2.event.as_option().unwrap().sequence, 2);
    assert_eq!(
        z2.event.as_option().unwrap().kind,
        EnumValue::from(RevocationEventKind::REVOCATION_EVENT_KIND_SESSION_REVOKED)
    );
    assert_eq!(
        z3.event.as_option().unwrap().kind,
        EnumValue::from(RevocationEventKind::REVOCATION_EVENT_KIND_HEARTBEAT)
    );
    assert_eq!(z3.event.as_option().unwrap().sequence, 2);

    // Reconnecting replica passing after_sequence=1 replays missed revocation #2 + immediate HEARTBEAT.
    let mut replay = relay
        .watch_revocations(WatchRevocationsRequest {
            relay_instance_id: "relay-2".into(),
            after_sequence: 1,
            ..Default::default()
        })
        .await
        .expect("replay opens");
    let r1 = replay.message().await.unwrap().unwrap().to_owned_message();
    let r2 = replay.message().await.unwrap().unwrap().to_owned_message();
    assert_eq!(r1.event.as_option().unwrap().sequence, 2);
    assert_eq!(
        r1.event.as_option().unwrap().kind,
        EnumValue::from(RevocationEventKind::REVOCATION_EVENT_KIND_SESSION_REVOKED)
    );
    assert_eq!(
        r2.event.as_option().unwrap().kind,
        EnumValue::from(RevocationEventKind::REVOCATION_EVENT_KIND_HEARTBEAT)
    );
    assert_eq!(r2.event.as_option().unwrap().sequence, 2);

    // Graceful shutdown immediately drains open WatchRevocations streams cleanly.
    state.signal_shutdown();
    let drained = tokio::time::timeout(Duration::from_secs(2), watch.message())
        .await
        .expect("watch stream drains promptly on shutdown")
        .expect("clean EOF");
    assert!(drained.is_none());

    let _ = tx.send(());
    let _ = task.await;
}

#[tokio::test]
async fn tier5_alternative_release_beats_tier6_video_transcode() {
    // Candidate 1: 2160p BluRay Remux HEVC MKV (higher score, requires VideoTranscode on H264 client)
    // Candidate 2: 720p H264 AAC MP4 (compatible alternative -> DirectStream via relay!)
    let indexer = Arc::new(MockIndexerPlugin {
        candidates: vec![
            ReleaseCandidate {
                candidate_id: "cand-hevc-uhd".into(),
                title:
                    "[Group] Relay Verification Title - 01 [2160p][BluRay][Remux][HEVC][AAC].mkv"
                        .into(),
                protocol: EnumValue::from(ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT),
                indexer_name: "mock_indexer".into(),
                size_bytes: 8_000_000_000,
                ..Default::default()
            },
            ReleaseCandidate {
                candidate_id: "cand-h264-mp4".into(),
                title: "[Group] Relay Verification Title - 01 [720p][H264][AAC].mp4".into(),
                protocol: EnumValue::from(ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT),
                indexer_name: "mock_indexer".into(),
                size_bytes: 700_000_000,
                ..Default::default()
            },
        ],
    });
    let source = Arc::new(ConfigurableSource {
        calls: AtomicUsize::new(0),
        fail_all: false,
        delay_ms: 0,
        emit_headers: false,
        resolved: Mutex::new(Vec::new()),
        released: Mutex::new(Vec::new()),
    });
    let worker = Arc::new(MockTransformWorker {
        starts: AtomicUsize::new(0),
    });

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
    let extra_yaml = r#"delivery_policies:
  default:
    allow_lossless_remux: true
    allow_audio_transcode: true
    allow_video_transcode: true
    preserve_ass_subtitles: false
    preserve_embedded_fonts: false
    preserve_chapters: false
    preserve_hdr_metadata: false
    preferred_hw_accel: [none]
"#;
    let cfg = build_relay_test_config(&plugins_yaml, extra_yaml, true);
    let state =
        CoreState::new_in_memory(cfg, LoadedPresentation::default(), CoreSecrets::default())
            .unwrap();
    let media_id = Uuid::now_v7();
    state
        .upsert_canonical_media(seed_media(media_id), Vec::new())
        .await
        .unwrap();

    let pub_t = ServiceTransport::new(ConnectRpcService::new(build_public_router(state.clone())));
    let base_uri: Uri = "http://localhost".parse().unwrap();
    let (owner_cfg, profile_id) = login_owner(&pub_t, &base_uri).await;

    let resolved = PlaybackServiceClient::new(pub_t, owner_cfg)
        .resolve_playback(ResolvePlaybackRequest {
            profile_id: profile_id.to_string(),
            canonical_media_id: media_id.to_string(),
            client: MessageField::some(ClientCapabilities {
                direct_containers: vec!["mp4".into()],
                video_codecs: vec!["h264".into()],
                audio_codecs: vec!["aac".into()],
                max_height: 2160,
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .expect("should choose compatible H264 MP4 before HEVC video transcode")
        .into_view()
        .to_owned_message();

    assert_eq!(worker.starts.load(Ordering::SeqCst), 0);
    assert_eq!(source.resolved.lock().await.as_slice(), &["cand-h264-mp4"]);
    assert_eq!(
        resolved.primary_stream.as_option().unwrap().delivery_mode,
        EnumValue::from(ProtoDeliveryMode::DELIVERY_MODE_DIRECT_STREAM)
    );

    let _ = tx.send(());
    let _ = task.await;
}

#[tokio::test]
async fn bounded_failover_enforces_max_attempts_and_resolution_deadline() {
    let candidates: Vec<ReleaseCandidate> = (1..=5)
        .map(|i| ReleaseCandidate {
            candidate_id: format!("cand-{i}"),
            title: format!("[Group] Relay Verification Title - 01 [1080p][H264][AAC] v{i}.mp4"),
            protocol: EnumValue::from(ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT),
            indexer_name: "mock_indexer".into(),
            size_bytes: 500_000_000,
            ..Default::default()
        })
        .collect();

    // Case A: max_failover_attempts = 2 stops after 2 calls out of 5 candidates.
    let source = Arc::new(ConfigurableSource {
        calls: AtomicUsize::new(0),
        fail_all: true,
        delay_ms: 0,
        emit_headers: false,
        resolved: Mutex::new(Vec::new()),
        released: Mutex::new(Vec::new()),
    });
    let router = PluginServiceExt::register(Arc::new(MockAuthPlugin), Router::new());
    let router = IdentityPluginServiceExt::register(Arc::new(MockAuthPlugin), router);
    let router = IndexerPluginServiceExt::register(
        Arc::new(MockIndexerPlugin {
            candidates: candidates.clone(),
        }),
        router,
    );
    let router = SourcePluginServiceExt::register(source.clone(), router);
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
    categories: ["source"]"#
    );
    let budget_yaml = r#"delivery_policies:
  default:
    max_failover_attempts: 2
    resolution_deadline_ms: 5000
"#;
    let cfg = build_relay_test_config(&plugins_yaml, budget_yaml, true);
    let state =
        CoreState::new_in_memory(cfg, LoadedPresentation::default(), CoreSecrets::default())
            .unwrap();
    let media_id = Uuid::now_v7();
    state
        .upsert_canonical_media(seed_media(media_id), Vec::new())
        .await
        .unwrap();

    let pub_t = ServiceTransport::new(ConnectRpcService::new(build_public_router(state.clone())));
    let ops_t = ServiceTransport::new(ConnectRpcService::new(build_ops_router(state.clone())));
    let base_uri: Uri = "http://localhost".parse().unwrap();
    let (owner_cfg, profile_id) = login_owner(&pub_t, &base_uri).await;

    let err = PlaybackServiceClient::new(pub_t, owner_cfg)
        .resolve_playback(ResolvePlaybackRequest {
            profile_id: profile_id.to_string(),
            canonical_media_id: media_id.to_string(),
            client: MessageField::some(ClientCapabilities {
                direct_containers: vec!["mp4".into()],
                video_codecs: vec!["h264".into()],
                audio_codecs: vec!["aac".into()],
                max_height: 1080,
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .expect_err("all candidates failed");
    assert_eq!(err.code, ErrorCode::Unavailable);
    assert_eq!(source.calls.load(Ordering::SeqCst), 2);

    let traces = OpsServiceClient::new(
        ops_t,
        ClientConfig::new(base_uri.clone()).with_protocol(Protocol::Connect),
    )
    .list_playback_traces(ListPlaybackTracesRequest::default())
    .await
    .unwrap()
    .into_view()
    .to_owned_message()
    .traces;
    assert!(
        traces[0]
            .decisions
            .iter()
            .any(|d| d.step == "failover_budget" && d.outcome == "rejected")
    );
    let _ = tx.send(());
    let _ = task.await;

    // Case B: resolution_deadline_ms = 120 aborts slow upstream cleanly with DeadlineExceeded.
    let slow_source = Arc::new(ConfigurableSource {
        calls: AtomicUsize::new(0),
        fail_all: false,
        delay_ms: 400,
        emit_headers: false,
        resolved: Mutex::new(Vec::new()),
        released: Mutex::new(Vec::new()),
    });
    let router = PluginServiceExt::register(Arc::new(MockAuthPlugin), Router::new());
    let router = IdentityPluginServiceExt::register(Arc::new(MockAuthPlugin), router);
    let router =
        IndexerPluginServiceExt::register(Arc::new(MockIndexerPlugin { candidates }), router);
    let router = SourcePluginServiceExt::register(slow_source.clone(), router);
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
    categories: ["source"]"#
    );
    let deadline_yaml = r#"delivery_policies:
  default:
    max_failover_attempts: 5
    resolution_deadline_ms: 120
"#;
    let cfg = build_relay_test_config(&plugins_yaml, deadline_yaml, true);
    let state =
        CoreState::new_in_memory(cfg, LoadedPresentation::default(), CoreSecrets::default())
            .unwrap();
    state
        .upsert_canonical_media(seed_media(media_id), Vec::new())
        .await
        .unwrap();

    let pub_t = ServiceTransport::new(ConnectRpcService::new(build_public_router(state.clone())));
    let ops_t = ServiceTransport::new(ConnectRpcService::new(build_ops_router(state.clone())));
    let (owner_cfg, profile_id) = login_owner(&pub_t, &base_uri).await;

    let err = PlaybackServiceClient::new(pub_t, owner_cfg)
        .resolve_playback(ResolvePlaybackRequest {
            profile_id: profile_id.to_string(),
            canonical_media_id: media_id.to_string(),
            client: MessageField::some(ClientCapabilities {
                direct_containers: vec!["mp4".into()],
                video_codecs: vec!["h264".into()],
                audio_codecs: vec!["aac".into()],
                max_height: 1080,
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .expect_err("slow upstream must hit resolution_deadline_ms");
    assert_eq!(err.code, ErrorCode::DeadlineExceeded);
    assert_eq!(slow_source.calls.load(Ordering::SeqCst), 1);

    let traces = OpsServiceClient::new(
        ops_t,
        ClientConfig::new(base_uri).with_protocol(Protocol::Connect),
    )
    .list_playback_traces(ListPlaybackTracesRequest::default())
    .await
    .unwrap()
    .into_view()
    .to_owned_message()
    .traces;
    assert!(
        traces[0]
            .decisions
            .iter()
            .any(|d| d.step == "resolution_deadline" && d.outcome == "rejected")
    );

    let _ = tx.send(());
    let _ = task.await;
}

#[tokio::test]
async fn relay_policy_allows_in_cluster_plugin_origin_and_preserves_non_renewable_lease() {
    let plugins_yaml = r#"  - id: mock_identity
    endpoint: "http://127.0.0.1:5000"
    categories: ["identity"]
  - id: source_incluster
    endpoint: "http://plugin-runner.suyori.svc:8081/plugins/source_incluster"
    categories: ["source"]"#;
    let cfg = build_relay_test_config(plugins_yaml, "", true);
    let state =
        CoreState::new_in_memory(cfg, LoadedPresentation::default(), CoreSecrets::default())
            .unwrap();

    // Finding #2: same origin/host as operator-configured plugin endpoint -> allow_private_networks=true;
    // external third-party origin -> allow_private_networks=false, require_tls=true.
    let same_origin = crate::relay::upstream_matches_plugin_endpoint(
        &state,
        "source_incluster",
        "http://plugin-runner.suyori.svc:8081/plugins/source_incluster/streams/abc",
    );
    assert!(same_origin);
    let external_origin = crate::relay::upstream_matches_plugin_endpoint(
        &state,
        "source_incluster",
        "https://external-cdn.example.net/media/abc.mkv",
    );
    assert!(!external_origin);

    // Finding #1: non-renewable grant (e.g. worker output with 2h lease) is NOT clamped to 900s.
    let now = OffsetDateTime::now_utc();
    let two_hours = now + time::Duration::hours(2);
    let session_id = Uuid::now_v7();
    let minted = crate::relay::issue_grant(
        &state,
        crate::relay::GrantRequest {
            session_id,
            kind: crate::relay::TicketKind::Stream,
            audience: crate::relay::GrantAudience::Public,
            upstream_url:
                "http://plugin-runner.suyori.svc:8081/plugins/source_incluster/streams/abc".into(),
            upstream_headers: Default::default(),
            content_type: Some("video/mp4".into()),
            content_length: None,
            supports_byte_range: true,
            upstream_expires_at: Some(two_hours),
            session_expires_at: None,
            allow_private_upstream: same_origin,
            timeout_profile: crate::relay::UpstreamTimeoutProfile::Direct,
            renewal: None,
            path_suffix: None,
            max_concurrent_streams: None,
        },
    )
    .await
    .expect("non-renewable grant issues");
    assert!(
        minted.expires_at >= now + time::Duration::minutes(25)
            && minted.expires_at <= now + time::Duration::minutes(31),
        "non-renewable grant must preserve 30m session lease instead of 900s clamp"
    );

    let ticket = minted
        .url
        .strip_prefix("https://watch.example.test/media/streams/")
        .unwrap()
        .to_owned();
    let relay_t = ServiceTransport::new(ConnectRpcService::new(build_relay_control_router(
        state.clone(),
    )));
    let base_uri: Uri = "http://localhost".parse().unwrap();
    let relay = RelayControlServiceClient::new(
        relay_t,
        ClientConfig::new(base_uri).with_protocol(Protocol::Connect),
    );
    let grant = relay
        .resolve_relay_grant(ResolveRelayGrantRequest {
            ticket,
            expected_kind: EnumValue::from(RelayGrantKind::RELAY_GRANT_KIND_STREAM),
            relay_instance_id: "relay-1".into(),
            ..Default::default()
        })
        .await
        .expect("ResolveRelayGrant succeeds")
        .into_view()
        .to_owned_message()
        .grant
        .into_option()
        .unwrap();
    let dest = grant.destination_policy.as_option().unwrap();
    assert!(dest.allow_private_networks);
    assert_eq!(dest.max_redirects, 0);
    assert!(grant.expires_at.as_option().unwrap().seconds >= now.unix_timestamp() + 1500);

    // External origin stays strict: allow_private_networks=false, require_tls=true.
    let ext_minted = crate::relay::issue_grant(
        &state,
        crate::relay::GrantRequest {
            session_id: Uuid::now_v7(),
            kind: crate::relay::TicketKind::Stream,
            audience: crate::relay::GrantAudience::Public,
            upstream_url: "https://external-cdn.example.net/media/abc.mkv".into(),
            upstream_headers: Default::default(),
            content_type: Some("video/x-matroska".into()),
            content_length: None,
            supports_byte_range: true,
            upstream_expires_at: Some(two_hours),
            session_expires_at: None,
            allow_private_upstream: external_origin,
            timeout_profile: crate::relay::UpstreamTimeoutProfile::Direct,
            renewal: None,
            path_suffix: None,
            max_concurrent_streams: None,
        },
    )
    .await
    .expect("external grant issues");
    let ext_ticket = ext_minted
        .url
        .strip_prefix("https://watch.example.test/media/streams/")
        .unwrap()
        .to_owned();
    let ext_grant = relay
        .resolve_relay_grant(ResolveRelayGrantRequest {
            ticket: ext_ticket,
            expected_kind: EnumValue::from(RelayGrantKind::RELAY_GRANT_KIND_STREAM),
            relay_instance_id: "relay-1".into(),
            ..Default::default()
        })
        .await
        .expect("external ResolveRelayGrant succeeds")
        .into_view()
        .to_owned_message()
        .grant
        .into_option()
        .unwrap();
    let ext_dest = ext_grant.destination_policy.as_option().unwrap();
    assert!(!ext_dest.allow_private_networks);
    assert!(ext_dest.require_tls);
}

#[tokio::test]
async fn renew_relay_grant_scrubs_indexer_payload_uri_and_fails_closed_on_materialize_error() {
    struct NzbIndexer {
        fail_fetch: AtomicBool,
        candidate: ReleaseCandidate,
    }
    impl IndexerPluginService for NzbIndexer {
        async fn get_indexer_capabilities<'a>(
            &'a self,
            _ctx: RequestContext,
            _req: ServiceRequest<'_, GetIndexerCapabilitiesRequest>,
        ) -> ServiceResult<impl Encodable<GetIndexerCapabilitiesResponse> + Send + use<'a>>
        {
            Ok(Response::new(GetIndexerCapabilitiesResponse::default()))
        }
        async fn search_by_ids<'a>(
            &'a self,
            _ctx: RequestContext,
            _req: ServiceRequest<'_, SearchByIdsRequest>,
        ) -> ServiceResult<impl Encodable<SearchByIdsResponse> + Send + use<'a>> {
            Ok(Response::new(SearchByIdsResponse {
                candidates: vec![self.candidate.clone()],
                ..Default::default()
            }))
        }
        async fn fetch_release_payload<'a>(
            &'a self,
            _ctx: RequestContext,
            _req: ServiceRequest<'_, FetchReleasePayloadRequest>,
        ) -> ServiceResult<impl Encodable<FetchReleasePayloadResponse> + Send + use<'a>> {
            if self.fail_fetch.load(Ordering::SeqCst) {
                return Err(ConnectError::unavailable("indexer temporarily offline"));
            }
            Ok(Response::new(FetchReleasePayloadResponse {
                content_type: "application/x-nzb".into(),
                payload: b"<nzb>verified-bytes</nzb>".to_vec(),
                ..Default::default()
            }))
        }
    }

    struct InspectingSource {
        seen_payload_uris: Mutex<Vec<String>>,
        seen_raw_payloads: Mutex<Vec<Vec<u8>>>,
    }
    impl SourcePluginService for InspectingSource {
        async fn get_source_capabilities<'a>(
            &'a self,
            _ctx: RequestContext,
            _req: ServiceRequest<'_, GetSourceCapabilitiesRequest>,
        ) -> ServiceResult<impl Encodable<GetSourceCapabilitiesResponse> + Send + use<'a>> {
            Ok(Response::new(GetSourceCapabilitiesResponse::default()))
        }
        async fn check_availability<'a>(
            &'a self,
            _ctx: RequestContext,
            req: ServiceRequest<'_, CheckAvailabilityRequest>,
        ) -> ServiceResult<impl Encodable<CheckAvailabilityResponse> + Send + use<'a>> {
            let items = req
                .to_owned_message()
                .candidates
                .into_iter()
                .map(|c| CandidateAvailability {
                    candidate_id: c.candidate_id,
                    state: EnumValue::from(AvailabilityState::AVAILABILITY_STATE_INSTANT_CACHED),
                    ..Default::default()
                })
                .collect();
            Ok(Response::new(CheckAvailabilityResponse {
                items,
                ..Default::default()
            }))
        }
        async fn prewarm_candidate<'a>(
            &'a self,
            _ctx: RequestContext,
            _req: ServiceRequest<'_, PrewarmCandidateRequest>,
        ) -> ServiceResult<impl Encodable<PrewarmCandidateResponse> + Send + use<'a>> {
            Err::<Response<PrewarmCandidateResponse>, _>(ConnectError::unimplemented("unused"))
        }
        async fn resolve_stream<'a>(
            &'a self,
            _ctx: RequestContext,
            req: ServiceRequest<'_, ResolveStreamRequest>,
        ) -> ServiceResult<impl Encodable<ResolveStreamResponse> + Send + use<'a>> {
            let owned = req.to_owned_message();
            let cand = owned.candidate.into_option().unwrap();
            self.seen_payload_uris
                .lock()
                .await
                .push(cand.payload_uri.clone());
            self.seen_raw_payloads
                .lock()
                .await
                .push(owned.raw_payload.clone());
            let idx = self.seen_payload_uris.lock().await.len();
            Ok(Response::new(ResolveStreamResponse {
                stream: MessageField::some(MediaStreamDescriptor {
                    session_id: format!("nzb-src-{idx}"),
                    delivery_mode: EnumValue::from(ProtoDeliveryMode::DELIVERY_MODE_DIRECT_STREAM),
                    stream_url: format!("https://cdn.example.invalid/nzb-{idx}.mp4"),
                    container: "mp4".into(),
                    video_codec: "h264".into(),
                    audio_codec: "aac".into(),
                    hdr_profile: EnumValue::from(HdrProfile::HDR_PROFILE_SDR),
                    height: 1080,
                    size_bytes: 1_000_000,
                    supports_byte_range: true,
                    expires_at: MessageField::some(Timestamp {
                        seconds: OffsetDateTime::now_utc().unix_timestamp() + 300,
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
            _req: ServiceRequest<'_, ReleaseSourceSessionRequest>,
        ) -> ServiceResult<impl Encodable<ReleaseSourceSessionResponse> + Send + use<'a>> {
            Ok(Response::new(ReleaseSourceSessionResponse::default()))
        }
    }

    let secret_payload_uri = "https://private-indexer.example.invalid/dl/42?apikey=SUPER_SECRET";
    let candidate = ReleaseCandidate {
        candidate_id: "cand-nzb-1".into(),
        title: "[Group] Relay Verification Title - 01 [1080p][H264][AAC].mp4".into(),
        protocol: EnumValue::from(ReleaseProtocol::RELEASE_PROTOCOL_USENET_NZB),
        indexer_name: "nzb_indexer".into(),
        payload_uri: secret_payload_uri.into(),
        size_bytes: 1_000_000,
        ..Default::default()
    };
    let indexer = Arc::new(NzbIndexer {
        fail_fetch: AtomicBool::new(false),
        candidate: candidate.clone(),
    });
    let source = Arc::new(InspectingSource {
        seen_payload_uris: Mutex::new(Vec::new()),
        seen_raw_payloads: Mutex::new(Vec::new()),
    });

    let router = PluginServiceExt::register(Arc::new(MockAuthPlugin), Router::new());
    let router = IdentityPluginServiceExt::register(Arc::new(MockAuthPlugin), router);
    let router = IndexerPluginServiceExt::register(indexer.clone(), router);
    let router = SourcePluginServiceExt::register(source.clone(), router);
    let (addr, tx, task) = spawn_router(router).await;

    let plugins_yaml = format!(
        r#"  - id: mock_identity
    endpoint: "http://{addr}"
    categories: ["identity"]
  - id: indexer_nzb
    endpoint: "http://{addr}"
    categories: ["indexer"]
  - id: source_nzb
    endpoint: "http://{addr}"
    categories: ["source"]"#
    );
    let extra_yaml = r#"ranking_profiles:
  default:
    cached_only: true
    allowed_protocols: [usenet_nzb]
"#;
    let cfg = build_relay_test_config(&plugins_yaml, extra_yaml, true);
    let state =
        CoreState::new_in_memory(cfg, LoadedPresentation::default(), CoreSecrets::default())
            .unwrap();
    let media_id = Uuid::now_v7();
    state
        .upsert_canonical_media(seed_media(media_id), Vec::new())
        .await
        .unwrap();

    let pub_t = ServiceTransport::new(ConnectRpcService::new(build_public_router(state.clone())));
    let relay_t = ServiceTransport::new(ConnectRpcService::new(build_relay_control_router(
        state.clone(),
    )));
    let base_uri: Uri = "http://localhost".parse().unwrap();
    let (owner_cfg, profile_id) = login_owner(&pub_t, &base_uri).await;

    // 1. Direct ResolvePlayback -> RenewRelayGrant: scrubbed candidate & valid payload bytes reach source.
    let resolved = PlaybackServiceClient::new(pub_t, owner_cfg)
        .resolve_playback(ResolvePlaybackRequest {
            profile_id: profile_id.to_string(),
            canonical_media_id: media_id.to_string(),
            client: MessageField::some(ClientCapabilities {
                direct_containers: vec!["mp4".into()],
                video_codecs: vec!["h264".into()],
                audio_codecs: vec!["aac".into()],
                max_height: 1080,
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .expect("ResolvePlayback succeeds")
        .into_view()
        .to_owned_message();
    let stream = resolved.primary_stream.into_option().unwrap();
    let ticket = stream
        .stream_url
        .strip_prefix("https://watch.example.test/media/streams/")
        .unwrap()
        .to_owned();
    let signer = state.relay_signer.as_ref().unwrap();
    let claims = signer.verify(&ticket, None, false).unwrap();
    // Verify renewable ticket hard ceiling is ~24h (so >4h progress-extended sessions stay valid).
    assert!(claims.exp >= OffsetDateTime::now_utc().unix_timestamp() + 23 * 3600);

    let relay = RelayControlServiceClient::new(
        relay_t,
        ClientConfig::new(base_uri).with_protocol(Protocol::Connect),
    );
    let grant = relay
        .resolve_relay_grant(ResolveRelayGrantRequest {
            ticket: ticket.clone(),
            expected_kind: EnumValue::from(RelayGrantKind::RELAY_GRANT_KIND_STREAM),
            relay_instance_id: "relay-1".into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_view()
        .to_owned_message()
        .grant
        .into_option()
        .unwrap();

    relay
        .renew_relay_grant(RenewRelayGrantRequest {
            ticket: ticket.clone(),
            grant_id: grant.grant_id.clone(),
            current_revision: 1,
            reason: EnumValue::from(RelayRenewalReason::RELAY_RENEWAL_REASON_UPSTREAM_REJECTED),
            upstream_status_code: Some(403),
            relay_instance_id: "relay-1".into(),
            ..Default::default()
        })
        .await
        .expect("RenewRelayGrant succeeds");
    {
        let uris = source.seen_payload_uris.lock().await;
        let payloads = source.seen_raw_payloads.lock().await;
        assert_eq!(uris.as_slice(), &["", ""]);
        assert_eq!(payloads.len(), 2);
        assert_eq!(payloads[1], b"<nzb>verified-bytes</nzb>");
    }

    // 2. Async acquisition recipe (empty raw_payload + payload_uri): when indexer re-materialization
    // fails, RenewRelayGrant MUST fail closed (Unavailable) and NEVER forward raw payload_uri!
    indexer.fail_fetch.store(true, Ordering::SeqCst);
    let session_uuid = Uuid::parse_str(&stream.session_id).unwrap();
    let fail_recipe = crate::relay::source_renewal_recipe(
        "source_nzb",
        Some("indexer_nzb"),
        &candidate,
        &[],
        None,
        true,
    );
    let acq_minted = crate::relay::issue_grant(
        &state,
        crate::relay::GrantRequest {
            session_id: session_uuid,
            kind: crate::relay::TicketKind::Stream,
            audience: crate::relay::GrantAudience::Public,
            upstream_url: "https://cdn.example.invalid/acq-1.mp4".into(),
            upstream_headers: Default::default(),
            content_type: Some("video/mp4".into()),
            content_length: Some(1_000_000),
            supports_byte_range: true,
            upstream_expires_at: Some(OffsetDateTime::now_utc() + time::Duration::seconds(300)),
            session_expires_at: None,
            allow_private_upstream: false,
            timeout_profile: crate::relay::UpstreamTimeoutProfile::Direct,
            renewal: fail_recipe,
            path_suffix: None,
            max_concurrent_streams: None,
        },
    )
    .await
    .unwrap();
    let acq_ticket = acq_minted
        .url
        .strip_prefix("https://watch.example.test/media/streams/")
        .unwrap()
        .to_owned();
    let acq_err = relay
        .renew_relay_grant(RenewRelayGrantRequest {
            ticket: acq_ticket,
            grant_id: String::new(),
            current_revision: 1,
            reason: EnumValue::from(RelayRenewalReason::RELAY_RENEWAL_REASON_UPSTREAM_REJECTED),
            upstream_status_code: Some(403),
            relay_instance_id: "relay-1".into(),
            ..Default::default()
        })
        .await
        .expect_err("failed payload re-materialization must fail closed");
    assert_eq!(acq_err.code, ErrorCode::Unavailable);
    // Source plugin MUST NOT have been called with the un-scrubbed payload_uri!
    assert_eq!(source.seen_payload_uris.lock().await.len(), 2);

    let _ = tx.send(());
    let _ = task.await;
}

#[tokio::test]
async fn progressive_transform_and_worker_asset_grants_use_raised_upstream_timeout() {
    use suyori_contracts::suyori::plugin::v1::{SubtitleTrack, TrickplaySheet};

    const WORKER_PROGRESSIVE_WAIT_CEILING_MS: u32 = 8_000;

    struct AssetEmittingWorker {
        last_source_url: Mutex<Option<String>>,
    }

    impl PlaybackTransformPluginService for AssetEmittingWorker {
        async fn get_transform_capabilities<'a>(
            &'a self,
            _ctx: RequestContext,
            _req: ServiceRequest<'_, GetTransformCapabilitiesRequest>,
        ) -> ServiceResult<impl Encodable<GetTransformCapabilitiesResponse> + Send + use<'a>>
        {
            Ok(Response::new(GetTransformCapabilitiesResponse {
                capabilities: MessageField::some(TransformCapabilities {
                    supported_modes: vec![EnumValue::from(
                        ProtoDeliveryMode::DELIVERY_MODE_LOSSLESS_REMUX,
                    )],
                    hardware_accel: vec![EnumValue::from(
                        suyori_contracts::suyori::common::v1::HardwareAccelKind::HARDWARE_ACCEL_KIND_NONE,
                    )],
                    preserves_ass_subtitles: true,
                    preserves_embedded_fonts: true,
                    preserves_chapters: true,
                    preserves_hdr_metadata: true,
                    max_concurrent_sessions: 4,
                    active_sessions: 0,
                    ..Default::default()
                }),
                ..Default::default()
            }))
        }

        async fn start_transform_session<'a>(
            &'a self,
            _ctx: RequestContext,
            req: ServiceRequest<'_, StartTransformSessionRequest>,
        ) -> ServiceResult<impl Encodable<StartTransformSessionResponse> + Send + use<'a>> {
            let source_url = req
                .to_owned_message()
                .source_stream
                .into_option()
                .map(|s| s.stream_url);
            *self.last_source_url.lock().await = source_url;

            let exp = MessageField::some(Timestamp {
                seconds: OffsetDateTime::now_utc().unix_timestamp() + 3600,
                nanos: 0,
                ..Default::default()
            });
            let stream_url = "http://worker.internal:8085/sessions/tx-1/output.mp4".to_owned();
            let output = MediaStreamDescriptor {
                session_id: "tx-1".into(),
                delivery_mode: EnumValue::from(ProtoDeliveryMode::DELIVERY_MODE_LOSSLESS_REMUX),
                stream_url: stream_url.clone(),
                container: "mp4".into(),
                video_codec: "h264".into(),
                audio_codec: "aac".into(),
                hdr_profile: EnumValue::from(HdrProfile::HDR_PROFILE_SDR),
                width: 1920,
                height: 1080,
                supports_byte_range: true,
                expires_at: exp,
                ..Default::default()
            };
            Ok(Response::new(StartTransformSessionResponse {
                transform_session_id: "tx-1".into(),
                active_mode: EnumValue::from(ProtoDeliveryMode::DELIVERY_MODE_LOSSLESS_REMUX),
                playlist_or_stream_url: stream_url,
                output_stream: MessageField::some(output),
                embedded_subtitles: vec![SubtitleTrack {
                    label: "English ASS".into(),
                    language: "eng".into(),
                    format: "ass".into(),
                    url: Some("http://worker.internal:8085/sessions/tx-1/subs/0.ass".into()),
                    font_urls: vec!["http://worker.internal:8085/sessions/tx-1/fonts/0.ttf".into()],
                    ..Default::default()
                }],
                trickplay: MessageField::some(TrickplaySheet {
                    interval_seconds: 10,
                    tile_width: 160,
                    tile_height: 90,
                    columns: 5,
                    rows: 5,
                    vtt_url: Some("http://worker.internal:8085/sessions/tx-1/trickplay.vtt".into()),
                    sprite_urls: vec![
                        "http://worker.internal:8085/sessions/tx-1/sprite-0.jpg".into(),
                    ],
                    ..Default::default()
                }),
                ..Default::default()
            }))
        }

        async fn stop_transform_session<'a>(
            &'a self,
            _ctx: RequestContext,
            _req: ServiceRequest<'_, StopTransformSessionRequest>,
        ) -> ServiceResult<impl Encodable<StopTransformSessionResponse> + Send + use<'a>> {
            Ok(Response::new(StopTransformSessionResponse::default()))
        }

        async fn probe_media<'a>(
            &'a self,
            _ctx: RequestContext,
            _req: ServiceRequest<'_, ProbeMediaRequest>,
        ) -> ServiceResult<impl Encodable<ProbeMediaResponse> + Send + use<'a>> {
            Err::<Response<ProbeMediaResponse>, _>(ConnectError::unimplemented("unused"))
        }

        async fn generate_trickplay<'a>(
            &'a self,
            _ctx: RequestContext,
            _req: ServiceRequest<'_, GenerateTrickplayRequest>,
        ) -> ServiceResult<impl Encodable<GenerateTrickplayResponse> + Send + use<'a>> {
            Err::<Response<GenerateTrickplayResponse>, _>(ConnectError::unimplemented("unused"))
        }

        async fn plan_transform<'a>(
            &'a self,
            _ctx: RequestContext,
            _req: ServiceRequest<'_, PlanTransformRequest>,
        ) -> ServiceResult<impl Encodable<PlanTransformResponse> + Send + use<'a>> {
            Err::<Response<PlanTransformResponse>, _>(ConnectError::unimplemented("unused"))
        }
    }

    let indexer = Arc::new(MockIndexerPlugin {
        candidates: vec![ReleaseCandidate {
            candidate_id: "cand-mkv".into(),
            title: "[Group] Relay Verification Title - 01 [1080p][H264][AAC].mkv".into(),
            protocol: EnumValue::from(ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT),
            indexer_name: "mock_indexer".into(),
            size_bytes: 900_000_000,
            ..Default::default()
        }],
    });
    let source = Arc::new(ConfigurableSource {
        calls: AtomicUsize::new(0),
        fail_all: false,
        delay_ms: 0,
        emit_headers: false,
        resolved: Mutex::new(Vec::new()),
        released: Mutex::new(Vec::new()),
    });
    let worker = Arc::new(AssetEmittingWorker {
        last_source_url: Mutex::new(None),
    });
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

    for (override_timeouts, expected_direct_ms, expected_transform_ms) in [
        (false, 15_000_u32, 30_000_u32),
        (true, 11_000_u32, 42_000_u32),
    ] {
        let cfg = if override_timeouts {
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
    group_mappings:
      owners: [owner]
media_relay:
  public_base_url: "https://watch.example.test/media"
  internal_base_url: "http://127.0.0.1:8082/media"
  control_endpoint: "http://127.0.0.1:9091"
  ticket_signing_key_file: "file:///run/secrets/relay-key"
  control_auth_token_file: "file:///run/secrets/relay-auth"
  ticket_ttl_seconds: 900
  upstream_timeout_ms: {expected_direct_ms}
  transform_upstream_timeout_ms: {expected_transform_ms}
  revocation:
    heartbeat_seconds: 15
    replay_buffer_size: 64
plugins:
{plugins_yaml}
"#
            );
            ServerConfig::from_yaml_str(&yaml).expect("valid timeout override ServerConfig")
        } else {
            build_relay_test_config(&plugins_yaml, "", true)
        };
        let state =
            CoreState::new_in_memory(cfg, LoadedPresentation::default(), CoreSecrets::default())
                .unwrap();
        let media_id = Uuid::now_v7();
        state
            .upsert_canonical_media(seed_media(media_id), Vec::new())
            .await
            .unwrap();
        let pub_t =
            ServiceTransport::new(ConnectRpcService::new(build_public_router(state.clone())));
        let relay_t = ServiceTransport::new(ConnectRpcService::new(build_relay_control_router(
            state.clone(),
        )));
        let base_uri: Uri = "http://localhost".parse().unwrap();
        let (owner_cfg, profile_id) = login_owner(&pub_t, &base_uri).await;
        let resolved = PlaybackServiceClient::new(pub_t, owner_cfg)
            .resolve_playback(ResolvePlaybackRequest {
                profile_id: profile_id.to_string(),
                canonical_media_id: media_id.to_string(),
                client: MessageField::some(ClientCapabilities {
                    direct_containers: vec!["mp4".into()],
                    video_codecs: vec!["h264".into()],
                    audio_codecs: vec!["aac".into()],
                    max_height: 1080,
                    supports_embedded_fonts: true,
                    ..Default::default()
                }),
                ..Default::default()
            })
            .await
            .expect("ResolvePlayback remux succeeds")
            .into_view()
            .to_owned_message();

        let relay = RelayControlServiceClient::new(
            relay_t,
            ClientConfig::new(base_uri.clone()).with_protocol(Protocol::Connect),
        );
        let resolve_timeout = |url: &str, segment: &str, kind: RelayGrantKind| {
            let relay = &relay;
            let url = url.to_owned();
            let segment = segment.to_owned();
            async move {
                let prefix = format!("https://watch.example.test/media/{segment}/");
                let ticket = url
                    .strip_prefix(&prefix)
                    .unwrap_or_else(|| panic!("expected {prefix} prefix on {url}"))
                    .to_owned();
                relay
                    .resolve_relay_grant(ResolveRelayGrantRequest {
                        ticket,
                        expected_kind: EnumValue::from(kind),
                        relay_instance_id: "relay-1".into(),
                        ..Default::default()
                    })
                    .await
                    .expect("ResolveRelayGrant succeeds")
                    .into_view()
                    .to_owned_message()
                    .grant
                    .into_option()
                    .unwrap()
                    .destination_policy
                    .into_option()
                    .unwrap()
                    .upstream_timeout_ms
            }
        };

        // Internal worker-input grant uses the tight direct source timeout.
        let internal_url = worker.last_source_url.lock().await.clone().unwrap();
        let internal_ticket = internal_url
            .strip_prefix("http://127.0.0.1:8082/media/streams/")
            .expect("internal stream ticket prefix")
            .to_owned();
        let internal_timeout = relay
            .resolve_relay_grant(ResolveRelayGrantRequest {
                ticket: internal_ticket,
                expected_kind: EnumValue::from(RelayGrantKind::RELAY_GRANT_KIND_STREAM),
                relay_instance_id: "relay-1".into(),
                ..Default::default()
            })
            .await
            .expect("internal ResolveRelayGrant succeeds")
            .into_view()
            .to_owned_message()
            .grant
            .into_option()
            .unwrap()
            .destination_policy
            .into_option()
            .unwrap()
            .upstream_timeout_ms;
        assert_eq!(internal_timeout, expected_direct_ms);

        // Progressive transform output stream & all worker-served assets use the raised timeout.
        let primary = resolved.primary_stream.into_option().unwrap();
        let transform_timeout = resolve_timeout(
            &primary.stream_url,
            "streams",
            RelayGrantKind::RELAY_GRANT_KIND_STREAM,
        )
        .await;
        assert_eq!(transform_timeout, expected_transform_ms);
        assert!(transform_timeout > WORKER_PROGRESSIVE_WAIT_CEILING_MS);

        assert_eq!(resolved.subtitles.len(), 1);
        let sub_url = resolved.subtitles[0].url.as_deref().unwrap();
        assert_eq!(
            resolve_timeout(sub_url, "assets", RelayGrantKind::RELAY_GRANT_KIND_ASSET).await,
            expected_transform_ms
        );
        for font_url in &resolved.font_urls {
            assert_eq!(
                resolve_timeout(font_url, "assets", RelayGrantKind::RELAY_GRANT_KIND_ASSET).await,
                expected_transform_ms
            );
        }
        let trickplay = resolved.trickplay.into_option().unwrap();
        assert_eq!(
            resolve_timeout(
                trickplay.vtt_url.as_deref().unwrap(),
                "assets",
                RelayGrantKind::RELAY_GRANT_KIND_ASSET,
            )
            .await,
            expected_transform_ms
        );
        for sprite_url in &trickplay.sprite_urls {
            assert_eq!(
                resolve_timeout(sprite_url, "assets", RelayGrantKind::RELAY_GRANT_KIND_ASSET).await,
                expected_transform_ms
            );
        }

        // Direct storage-origin sidecar asset grants stay on the tight direct timeout.
        let sidecar = crate::relay::issue_grant(
            &state,
            crate::relay::GrantRequest {
                session_id: Uuid::now_v7(),
                kind: crate::relay::TicketKind::Asset,
                audience: crate::relay::GrantAudience::Public,
                upstream_url: "http://storage.internal:8081/sidecar.en.vtt".into(),
                upstream_headers: Default::default(),
                content_type: Some("text/vtt; charset=utf-8".into()),
                content_length: None,
                supports_byte_range: true,
                upstream_expires_at: Some(OffsetDateTime::now_utc() + time::Duration::minutes(30)),
                session_expires_at: None,
                allow_private_upstream: true,
                timeout_profile: crate::relay::UpstreamTimeoutProfile::Direct,
                renewal: None,
                path_suffix: None,
                max_concurrent_streams: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(
            resolve_timeout(
                &sidecar.url,
                "assets",
                RelayGrantKind::RELAY_GRANT_KIND_ASSET,
            )
            .await,
            expected_direct_ms
        );

        // Standalone worker trickplay preview assets use the raised progressive transform timeout.
        let preview_asset = crate::relay::issue_grant(
            &state,
            crate::relay::GrantRequest {
                session_id: Uuid::now_v7(),
                kind: crate::relay::TicketKind::Asset,
                audience: crate::relay::GrantAudience::Public,
                upstream_url: "http://worker.internal:8085/previews/p1/trickplay.vtt".into(),
                upstream_headers: Default::default(),
                content_type: Some("text/vtt; charset=utf-8".into()),
                content_length: None,
                supports_byte_range: true,
                upstream_expires_at: Some(OffsetDateTime::now_utc() + time::Duration::minutes(30)),
                session_expires_at: None,
                allow_private_upstream: true,
                timeout_profile: crate::relay::UpstreamTimeoutProfile::ProgressiveTransform,
                renewal: None,
                path_suffix: None,
                max_concurrent_streams: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(
            resolve_timeout(
                &preview_asset.url,
                "assets",
                RelayGrantKind::RELAY_GRANT_KIND_ASSET,
            )
            .await,
            expected_transform_ms
        );
    }

    let _ = tx.send(());
    let _ = task.await;
}
