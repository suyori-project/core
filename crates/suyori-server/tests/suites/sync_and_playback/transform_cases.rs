//! Integration tests for `core#57`:
//! - Preserve sanitized, actionable worker `ConnectError` reasons in `FallbackTraceRecord`.
//! - Short-circuit policy-incompatible candidates after `inspection::refine()` before issuing
//!   `StartTransformSession` RPCs.

use suyori_contracts::suyori::plugin::v1::{
    GenerateTrickplayRequest, GenerateTrickplayResponse, GetTransformCapabilitiesRequest,
    GetTransformCapabilitiesResponse, PlanTransformRequest, PlanTransformResponse,
    PlaybackTransformPluginService, PlaybackTransformPluginServiceExt, ProbeMediaRequest,
    ProbeMediaResponse, ProbedAudioTrack, StartTransformSessionRequest,
    StartTransformSessionResponse, StopTransformSessionRequest, StopTransformSessionResponse,
    TransformCapabilities,
};

use super::*;

fn seed_media(media_id: Uuid) -> CanonicalMedia {
    CanonicalMedia {
        canonical_id: media_id,
        domain: MediaDomain::Anime,
        anime_format: Some(AnimeFormat::Tv),
        release_status: ReleaseStatus::Finished,
        primary_title: "Transform Diagnostics Title".into(),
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

fn build_transform_test_config(plugins_yaml: &str, policy_yaml: &str) -> EffectiveConfig {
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
  event_bus:
    backend: in_memory
  client_transport:
    backend: websocket
  distributed_cache:
    backend: in_memory
  presence_store:
    backend: in_memory
  outbox_queue:
    backend: postgres
  lease_coordinator:
    backend: in_memory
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
{policy_yaml}
plugins:
{plugins_yaml}
"#
    );
    ServerConfig::from_yaml_str(&yaml).expect("valid transform test config")
}

struct SimpleSource {
    container: &'static str,
    released: Mutex<Vec<String>>,
}

impl SourcePluginService for SimpleSource {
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
        Ok(Response::new(ResolveStreamResponse {
            stream: MessageField::some(MediaStreamDescriptor {
                session_id: format!("src-{}", cand.candidate_id),
                delivery_mode: EnumValue::from(ProtoDeliveryMode::DELIVERY_MODE_DIRECT_STREAM),
                stream_url: format!(
                    "https://upstream.example.invalid/private/{}.{}",
                    cand.candidate_id, self.container
                ),
                container: self.container.into(),
                video_codec: "h264".into(),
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

struct DiagnosticWorker {
    supports_probe: bool,
    probe_bit_depth: u32,
    caps_calls: AtomicUsize,
    probe_calls: AtomicUsize,
    start_calls: AtomicUsize,
    start_error: Option<(ErrorCode, &'static str)>,
}

impl PlaybackTransformPluginService for DiagnosticWorker {
    async fn get_transform_capabilities<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetTransformCapabilitiesRequest>,
    ) -> ServiceResult<impl Encodable<GetTransformCapabilitiesResponse> + Send + use<'a>> {
        self.caps_calls.fetch_add(1, Ordering::SeqCst);
        Ok(Response::new(GetTransformCapabilitiesResponse {
            capabilities: MessageField::some(TransformCapabilities {
                supported_modes: vec![
                    EnumValue::from(ProtoDeliveryMode::DELIVERY_MODE_LOSSLESS_REMUX),
                    EnumValue::from(ProtoDeliveryMode::DELIVERY_MODE_AUDIO_TRANSCODE),
                ],
                hardware_accel: vec![EnumValue::from(
                    suyori_contracts::suyori::common::v1::HardwareAccelKind::HARDWARE_ACCEL_KIND_NONE,
                )],
                supports_probe_media: self.supports_probe,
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
        _req: ServiceRequest<'_, StartTransformSessionRequest>,
    ) -> ServiceResult<impl Encodable<StartTransformSessionResponse> + Send + use<'a>> {
        self.start_calls.fetch_add(1, Ordering::SeqCst);
        let (code, msg) = self
            .start_error
            .unwrap_or((ErrorCode::FailedPrecondition, "unexpected start call"));
        Err::<Response<StartTransformSessionResponse>, _>(ConnectError::new(code, msg))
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
        self.probe_calls.fetch_add(1, Ordering::SeqCst);
        Ok(Response::new(ProbeMediaResponse {
            container: "mp4".into(),
            video_codec: Some("h264".into()),
            width: Some(1920),
            height: Some(1080),
            bit_depth: Some(self.probe_bit_depth),
            hdr_profile: Some(EnumValue::from(HdrProfile::HDR_PROFILE_SDR)),
            audio_tracks: vec![ProbedAudioTrack {
                codec: "aac".into(),
                channels: Some(2),
                language: Some("jpn".into()),
                ..Default::default()
            }],
            ..Default::default()
        }))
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

#[tokio::test]
async fn worker_connect_error_reason_is_preserved_and_sanitized_in_fallback_trace() {
    let indexer = Arc::new(MockIndexerPlugin {
        candidates: vec![ReleaseCandidate {
            candidate_id: "cand-mkv".into(),
            title: "[Group] Transform Diagnostics Title - 01 [1080p][H264][AAC].mkv".into(),
            protocol: EnumValue::from(ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT),
            indexer_name: "indexer_mock".into(),
            size_bytes: 1_500_000_000,
            ..Default::default()
        }],
    });
    let source = Arc::new(SimpleSource {
        container: "mkv",
        released: Mutex::new(Vec::new()),
    });
    let worker = Arc::new(DiagnosticWorker {
        supports_probe: false,
        probe_bit_depth: 8,
        caps_calls: AtomicUsize::new(0),
        probe_calls: AtomicUsize::new(0),
        start_calls: AtomicUsize::new(0),
        start_error: Some((
            ErrorCode::ResourceExhausted,
            "capacity exhausted (4/4) fetching https://cdn.example.invalid/stream?token=super-secret Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.sigval",
        )),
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
    let policy_yaml = r#"delivery_policies:
  default:
    allow_lossless_remux: true
    allow_audio_transcode: false
    allow_video_transcode: false
"#;
    let cfg = build_transform_test_config(&plugins_yaml, policy_yaml);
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
        .expect_err("worker rejected transform start");
    assert_eq!(err.code, ErrorCode::FailedPrecondition);
    assert_eq!(worker.start_calls.load(Ordering::SeqCst), 1);
    assert_eq!(source.released.lock().await.as_slice(), &["src-cand-mkv"]);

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
    assert_eq!(traces.len(), 1);
    let worker_decision = traces[0]
        .decisions
        .iter()
        .find(|d| d.step == "transform_worker" && d.candidate_id == "worker_mock")
        .expect("worker rejection decision recorded");
    assert_eq!(worker_decision.outcome, "rejected");
    assert!(
        worker_decision.reason.contains("resource_exhausted")
            && worker_decision.reason.contains("capacity exhausted (4/4)"),
        "unexpected worker rejection reason: {}",
        worker_decision.reason
    );
    for decision in &traces[0].decisions {
        for forbidden in ["cdn.example.invalid", "super-secret", "eyJ", "sigval"] {
            assert!(
                !decision.reason.contains(forbidden),
                "trace leaked sensitive token `{forbidden}`: {:?}",
                decision
            );
        }
    }

    let _ = tx.send(());
    let _ = task.await;
}

#[tokio::test]
async fn inspected_policy_incompatible_candidate_short_circuits_before_start_transform() {
    let indexer = Arc::new(MockIndexerPlugin {
        candidates: vec![ReleaseCandidate {
            candidate_id: "cand-hidden-10bit".into(),
            title: "[Group] Transform Diagnostics Title - 01 [1080p][H264][AAC].mp4".into(),
            protocol: EnumValue::from(ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT),
            indexer_name: "indexer_mock".into(),
            size_bytes: 1_500_000_000,
            ..Default::default()
        }],
    });
    let source = Arc::new(SimpleSource {
        container: "mp4",
        released: Mutex::new(Vec::new()),
    });
    let worker = Arc::new(DiagnosticWorker {
        supports_probe: true,
        probe_bit_depth: 10,
        caps_calls: AtomicUsize::new(0),
        probe_calls: AtomicUsize::new(0),
        start_calls: AtomicUsize::new(0),
        start_error: None,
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
    let policy_yaml = r#"delivery_policies:
  default:
    allow_lossless_remux: true
    allow_audio_transcode: true
    allow_video_transcode: false
"#;
    let cfg = build_transform_test_config(&plugins_yaml, policy_yaml);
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
                platform: "web".into(),
                player_engine: "html5-video".into(),
                direct_containers: vec!["mp4".into()],
                video_codecs: vec!["h264".into()],
                audio_codecs: vec!["aac".into()],
                max_height: 1080,
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .expect_err("10-bit h264 must fail policy check for html5-video");
    assert_eq!(err.code, ErrorCode::FailedPrecondition);
    assert_eq!(worker.probe_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        worker.caps_calls.load(Ordering::SeqCst),
        1,
        "only inspection probe should query worker capabilities; delivery must short-circuit"
    );
    assert_eq!(
        worker.start_calls.load(Ordering::SeqCst),
        0,
        "StartTransformSession must not be called for inspected policy-incompatible candidate"
    );
    assert_eq!(
        source.released.lock().await.as_slice(),
        &["src-cand-hidden-10bit"]
    );
    assert_eq!(state.store.active_playback_count().await.unwrap(), 0);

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
    assert_eq!(traces.len(), 1);
    let policy_decision = traces[0]
        .decisions
        .iter()
        .find(|d| d.step == "transform_policy")
        .expect("transform_policy short-circuit decision recorded");
    assert_eq!(policy_decision.outcome, "rejected");
    assert!(
        policy_decision
            .reason
            .contains("video bit depth 10 exceeds client h264 limit 8")
            && policy_decision
                .reason
                .contains("allow_video_transcode=false"),
        "unexpected policy rejection reason: {}",
        policy_decision.reason
    );

    let _ = tx.send(());
    let _ = task.await;
}
