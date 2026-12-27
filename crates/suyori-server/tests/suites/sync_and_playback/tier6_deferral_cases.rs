//! Integration tests for `core#59` (Tier-5 -> Tier-6 video transcode deferral):
//! - Probe-discovered bit-depth incompatibility defers in Tier 5 and succeeds in Tier 6.
//! - Worker `FailedPrecondition` (`allow_video_transcode=false` / policy mismatch) defers
//!   without tripping the worker circuit breaker, preserving ranking order in Tier 6.
//! - Unrelated `FailedPrecondition` errors and `allow_video_transcode: false` never defer,
//!   and a native/lossless Tier-5 winner prevents Tier 6 from ever being invoked.

use std::collections::HashMap;

use suyori_contracts::suyori::common::v1::{CircuitBreakerState, HardwareAccelKind, HealthState};
use suyori_contracts::suyori::ops::v1::ListPluginStatusesRequest;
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
        primary_title: "Tier6 Deferral Title".into(),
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

fn build_deferral_config(plugins_yaml: &str, policy_yaml: &str) -> EffectiveConfig {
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
{policy_yaml}
plugins:
{plugins_yaml}
"#
    );
    ServerConfig::from_yaml_str(&yaml).expect("valid deferral test config")
}

struct ScriptedSource {
    containers: HashMap<String, &'static str>,
    fail_ids: Vec<String>,
    resolved: Mutex<Vec<String>>,
    released: Mutex<Vec<String>>,
}

impl SourcePluginService for ScriptedSource {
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
        self.resolved.lock().await.push(cand.candidate_id.clone());
        if self.fail_ids.iter().any(|id| id == &cand.candidate_id) {
            return Err(ConnectError::unavailable("candidate upstream unavailable"));
        }
        let container = self
            .containers
            .get(&cand.candidate_id)
            .copied()
            .unwrap_or("mkv");
        Ok(Response::new(ResolveStreamResponse {
            stream: MessageField::some(MediaStreamDescriptor {
                session_id: format!("src-{}", cand.candidate_id),
                delivery_mode: EnumValue::from(ProtoDeliveryMode::DELIVERY_MODE_DIRECT_STREAM),
                stream_url: format!(
                    "https://upstream.example.invalid/media/{}.{container}",
                    cand.candidate_id
                ),
                container: container.into(),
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

struct Tier6Worker {
    supports_probe: bool,
    probe_bit_depth: u32,
    tier5_rejections: Mutex<Vec<&'static str>>,
    probe_calls: AtomicUsize,
    start_flags: Mutex<Vec<(bool, bool, bool)>>,
}

impl PlaybackTransformPluginService for Tier6Worker {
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
                hardware_accel: vec![EnumValue::from(HardwareAccelKind::HARDWARE_ACCEL_KIND_NONE)],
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
        req: ServiceRequest<'_, StartTransformSessionRequest>,
    ) -> ServiceResult<impl Encodable<StartTransformSessionResponse> + Send + use<'a>> {
        let req = req.to_owned_message();
        let limits = req.limits.into_option().unwrap_or_default();
        self.start_flags.lock().await.push((
            limits.allow_lossless_remux,
            limits.allow_audio_transcode,
            limits.allow_video_transcode,
        ));
        if !limits.allow_video_transcode {
            let mut queue = self.tier5_rejections.lock().await;
            let msg = if queue.is_empty() {
                "video policy rejected: 10-bit h264 exceeds client bit-depth limit (8-bit (html5-video H.264 limit)) with allow_video_transcode=false"
            } else {
                queue.remove(0)
            };
            return Err(ConnectError::failed_precondition(msg));
        }
        let sid = format!("tx-{}", Uuid::now_v7());
        let url = format!("http://127.0.0.1:18080/sessions/{sid}/stream.mp4");
        Ok(Response::new(StartTransformSessionResponse {
            transform_session_id: sid.clone(),
            active_mode: EnumValue::from(ProtoDeliveryMode::DELIVERY_MODE_VIDEO_TRANSCODE),
            playlist_or_stream_url: url.clone(),
            output_stream: MessageField::some(MediaStreamDescriptor {
                session_id: sid,
                delivery_mode: EnumValue::from(ProtoDeliveryMode::DELIVERY_MODE_VIDEO_TRANSCODE),
                stream_url: url,
                container: "mp4".into(),
                video_codec: "h264".into(),
                audio_codec: "aac".into(),
                hdr_profile: EnumValue::from(HdrProfile::HDR_PROFILE_SDR),
                width: 1920,
                height: 1080,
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
            container: "mkv".into(),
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

fn web_html5_client() -> ClientCapabilities {
    ClientCapabilities {
        platform: "web".into(),
        player_engine: "html5-video".into(),
        direct_containers: vec!["mp4".into()],
        video_codecs: vec!["h264".into()],
        audio_codecs: vec!["aac".into()],
        max_height: 1080,
        ..Default::default()
    }
}

fn candidate(id: &str, title: &str, size_bytes: u64) -> ReleaseCandidate {
    ReleaseCandidate {
        candidate_id: id.into(),
        title: title.into(),
        protocol: EnumValue::from(ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT),
        indexer_name: "indexer_mock".into(),
        size_bytes,
        ..Default::default()
    }
}

#[tokio::test]
async fn probe_depth_mismatch_defers_in_tier5_and_succeeds_in_tier6() {
    let indexer = Arc::new(MockIndexerPlugin {
        candidates: vec![
            candidate(
                "cand-1-hidden-10bit",
                "[Group] Tier6 Deferral Title - 01 [1080p][BluRay][H264][AAC].mkv",
                2_000_000_000,
            ),
            candidate(
                "cand-2-fallback",
                "[Group] Tier6 Deferral Title - 01 [720p][H264][AAC].mp4",
                700_000_000,
            ),
        ],
    });
    let source = Arc::new(ScriptedSource {
        containers: HashMap::from([
            ("cand-1-hidden-10bit".into(), "mkv"),
            ("cand-2-fallback".into(), "mp4"),
        ]),
        fail_ids: vec!["cand-2-fallback".into()],
        resolved: Mutex::new(Vec::new()),
        released: Mutex::new(Vec::new()),
    });
    let worker = Arc::new(Tier6Worker {
        supports_probe: true,
        probe_bit_depth: 10,
        tier5_rejections: Mutex::new(Vec::new()),
        probe_calls: AtomicUsize::new(0),
        start_flags: Mutex::new(Vec::new()),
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
    allow_video_transcode: true
    max_failover_attempts: 4
"#;
    let cfg = build_deferral_config(&plugins_yaml, policy_yaml);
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

    let resp = PlaybackServiceClient::new(pub_t, owner_cfg)
        .resolve_playback(ResolvePlaybackRequest {
            profile_id: profile_id.to_string(),
            canonical_media_id: media_id.to_string(),
            client: MessageField::some(web_html5_client()),
            ..Default::default()
        })
        .await
        .expect("Tier 6 must retry deferred 10-bit candidate after fallback fails")
        .into_view()
        .to_owned_message();

    let selected = resp
        .alternative_options
        .iter()
        .find(|o| o.option_id == resp.selected_option_id)
        .expect("selected option present in alternative_options");
    assert!(
        selected.release_title.contains("1080p"),
        "expected top-ranked 1080p candidate to be selected, got {}",
        selected.release_title
    );
    assert_eq!(
        resp.primary_stream.as_option().unwrap().delivery_mode,
        EnumValue::from(ProtoDeliveryMode::DELIVERY_MODE_VIDEO_TRANSCODE)
    );
    assert_eq!(
        worker.probe_calls.load(Ordering::SeqCst),
        1,
        "Tier-6 retry should reuse cached probe facts"
    );
    assert_eq!(
        worker.start_flags.lock().await.as_slice(),
        &[(false, false, true)],
        "Tier 5 should defer before StartTransformSession; Tier 6 should enable video transcode only"
    );
    assert_eq!(
        source.resolved.lock().await.as_slice(),
        &[
            "cand-1-hidden-10bit",
            "cand-2-fallback",
            "cand-1-hidden-10bit"
        ]
    );
    assert_eq!(
        source.released.lock().await.as_slice(),
        &["src-cand-1-hidden-10bit"]
    );
    let trace = resp.trace.into_option().unwrap();
    assert!(
        trace
            .decisions
            .iter()
            .any(|d| d.step == "alternative_candidate" && d.outcome == "deferred")
    );
    assert!(
        trace
            .decisions
            .iter()
            .any(|d| d.step == "start_transform_session" && d.outcome == "selected")
    );

    let _ = tx.send(());
    let _ = task.await;
}

#[tokio::test]
async fn worker_failed_precondition_defers_preserving_rank_without_tripping_breaker() {
    let indexer = Arc::new(MockIndexerPlugin {
        candidates: vec![
            candidate(
                "cand-1-top",
                "[Group] Tier6 Deferral Title - 01 [1080p][BluRay][H264][AAC].mkv",
                2_000_000_000,
            ),
            candidate(
                "cand-2-mid",
                "[Group] Tier6 Deferral Title - 01 [720p][H264][AAC].mkv",
                900_000_000,
            ),
        ],
    });
    let source = Arc::new(ScriptedSource {
        containers: HashMap::from([("cand-1-top".into(), "mkv"), ("cand-2-mid".into(), "mkv")]),
        fail_ids: Vec::new(),
        resolved: Mutex::new(Vec::new()),
        released: Mutex::new(Vec::new()),
    });
    let worker = Arc::new(Tier6Worker {
        supports_probe: false,
        probe_bit_depth: 10,
        tier5_rejections: Mutex::new(vec![
            "video policy rejected: 10-bit h264 exceeds client bit-depth limit (8-bit (html5-video H.264 limit)) with allow_video_transcode=false",
            "video/audio policy rejected: no policy-permitted client codec and container combination",
        ]),
        probe_calls: AtomicUsize::new(0),
        start_flags: Mutex::new(Vec::new()),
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
    categories: ["playback_transform"]
    circuit_breaker:
      failure_threshold: 2
      cooldown_seconds: 60"#
    );
    let policy_yaml = r#"delivery_policies:
  default:
    allow_lossless_remux: true
    allow_audio_transcode: true
    allow_video_transcode: true
    max_failover_attempts: 4
"#;
    let cfg = build_deferral_config(&plugins_yaml, policy_yaml);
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

    let resp = PlaybackServiceClient::new(pub_t, owner_cfg)
        .resolve_playback(ResolvePlaybackRequest {
            profile_id: profile_id.to_string(),
            canonical_media_id: media_id.to_string(),
            client: MessageField::some(web_html5_client()),
            ..Default::default()
        })
        .await
        .expect("Tier 6 must retry top-ranked candidate after worker FailedPrecondition deferral")
        .into_view()
        .to_owned_message();

    let selected = resp
        .alternative_options
        .iter()
        .find(|o| o.option_id == resp.selected_option_id)
        .expect("selected option present in alternative_options");
    assert!(
        selected.release_title.contains("1080p"),
        "expected top-ranked 1080p candidate to be selected, got {}",
        selected.release_title
    );
    assert_eq!(
        resp.primary_stream.as_option().unwrap().delivery_mode,
        EnumValue::from(ProtoDeliveryMode::DELIVERY_MODE_VIDEO_TRANSCODE)
    );
    assert_eq!(
        source.resolved.lock().await.as_slice(),
        &["cand-1-top", "cand-2-mid", "cand-1-top"]
    );
    assert_eq!(
        worker.start_flags.lock().await.as_slice(),
        &[(true, true, false), (true, true, false), (true, true, true)]
    );

    let statuses = OpsServiceClient::new(
        ops_t,
        ClientConfig::new(base_uri).with_protocol(Protocol::Connect),
    )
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
        .expect("worker status present");
    assert_eq!(
        worker_status.circuit_breaker,
        EnumValue::from(CircuitBreakerState::CIRCUIT_BREAKER_STATE_CLOSED)
    );
    assert_ne!(
        worker_status.health,
        EnumValue::from(HealthState::HEALTH_STATE_UNHEALTHY)
    );

    let _ = tx.send(());
    let _ = task.await;
}

#[tokio::test]
async fn negative_cases_skip_tier6_for_unrelated_errors_disabled_policy_and_tier5_winners() {
    // 1. Unrelated FailedPrecondition ("no usable audio track") must NOT defer to Tier 6.
    // 2. policy.allow_video_transcode=false must fail immediately without deferral.
    // 3. Native Tier-5 alternative winning must never invoke Tier 6.
    let run_case = |allow_video: bool,
                    supports_probe: bool,
                    cand2_fails: bool,
                    tier5_err: &'static str| async move {
        let indexer = Arc::new(MockIndexerPlugin {
            candidates: vec![
                candidate(
                    "cand-1-top",
                    "[Group] Tier6 Deferral Title - 01 [1080p][BluRay][H264][AAC].mkv",
                    2_000_000_000,
                ),
                candidate(
                    "cand-2-direct",
                    "[Group] Tier6 Deferral Title - 01 [720p][H264][AAC].mp4",
                    700_000_000,
                ),
            ],
        });
        let source = Arc::new(ScriptedSource {
            containers: HashMap::from([
                ("cand-1-top".into(), "mkv"),
                ("cand-2-direct".into(), "mp4"),
            ]),
            fail_ids: if cand2_fails {
                vec!["cand-2-direct".into()]
            } else {
                Vec::new()
            },
            resolved: Mutex::new(Vec::new()),
            released: Mutex::new(Vec::new()),
        });
        let worker = Arc::new(Tier6Worker {
            supports_probe,
            probe_bit_depth: 10,
            tier5_rejections: Mutex::new(vec![tier5_err]),
            probe_calls: AtomicUsize::new(0),
            start_flags: Mutex::new(Vec::new()),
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
        let policy_yaml = format!(
            r#"delivery_policies:
  default:
    allow_lossless_remux: true
    allow_audio_transcode: true
    allow_video_transcode: {allow_video}
    max_failover_attempts: 4
"#
        );
        let cfg = build_deferral_config(&plugins_yaml, &policy_yaml);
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
        let ops_t = ServiceTransport::new(ConnectRpcService::new(build_ops_router(state.clone())));
        let base_uri: Uri = "http://localhost".parse().unwrap();
        let (owner_cfg, profile_id) = login_owner(&pub_t, &base_uri).await;

        let res = PlaybackServiceClient::new(pub_t, owner_cfg)
            .resolve_playback(ResolvePlaybackRequest {
                profile_id: profile_id.to_string(),
                canonical_media_id: media_id.to_string(),
                client: MessageField::some(web_html5_client()),
                ..Default::default()
            })
            .await
            .map(|r| r.into_view().to_owned_message());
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
        let flags = worker.start_flags.lock().await.clone();
        let resolved = source.resolved.lock().await.clone();
        let _ = tx.send(());
        let _ = task.await;
        (res, flags, resolved, traces)
    };

    // Case 1: Unrelated FailedPrecondition must not trigger Tier 6.
    let (res, flags, resolved, traces) = run_case(true, false, true, "no usable audio track").await;
    assert!(res.is_err());
    assert_eq!(flags, vec![(true, true, false)]);
    assert_eq!(resolved, vec!["cand-1-top", "cand-2-direct"]);
    assert!(
        !traces[0].decisions.iter().any(|d| d.outcome == "deferred"),
        "unrelated FailedPrecondition must not defer: {:?}",
        traces[0].decisions
    );

    // Case 2: policy.allow_video_transcode=false must reject immediately with structured reason.
    let (res, flags, resolved, traces) = run_case(false, true, true, "unused").await;
    assert!(res.is_err());
    assert!(flags.is_empty());
    assert_eq!(resolved, vec!["cand-1-top", "cand-2-direct"]);
    assert!(traces[0].decisions.iter().any(|d| {
        d.step == "transform_policy" && d.reason.contains("allow_video_transcode=false")
    }));
    assert!(!traces[0].decisions.iter().any(|d| d.outcome == "deferred"));

    // Case 3: Native Tier-5 alternative succeeds -> Tier 6 never invoked.
    let (res, flags, resolved, _) = run_case(
        true,
        false,
        false,
        "video policy rejected: 10-bit h264 exceeds client bit-depth limit (8-bit) with allow_video_transcode=false",
    )
    .await;
    let ok = res.expect("native Tier-5 fallback must succeed");
    let selected = ok
        .alternative_options
        .iter()
        .find(|o| o.option_id == ok.selected_option_id)
        .expect("selected option present in alternative_options");
    assert!(
        selected.release_title.contains("720p"),
        "expected native 720p Tier-5 fallback, got {}",
        selected.release_title
    );
    assert_eq!(
        ok.primary_stream.as_option().unwrap().delivery_mode,
        EnumValue::from(ProtoDeliveryMode::DELIVERY_MODE_DIRECT_STREAM)
    );
    assert_eq!(flags, vec![(true, true, false)]);
    assert_eq!(resolved, vec!["cand-1-top", "cand-2-direct"]);
}
