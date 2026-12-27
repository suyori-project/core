//! Real PostgreSQL integration test for `core#59`:
//! Verifies Tier-5 -> Tier-6 video transcode deferral across both probe-discovered
//! bit-depth mismatches (with PostgreSQL `infra_cache` probe reuse) and worker
//! `FailedPrecondition` (`allow_video_transcode=false`) rejections, plus persisted
//! `FallbackTrace` records and session teardown.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use suyori_contracts::suyori::api::v1::{
    PlaybackServiceClient, ResolvePlaybackRequest, StopPlaybackSessionRequest,
};
use suyori_contracts::suyori::common::v1::{
    ClientCapabilities, DeliveryMode as ProtoDeliveryMode, HardwareAccelKind, HdrProfile,
};
use suyori_contracts::suyori::ops::v1::ListPlaybackTracesRequest;
use suyori_contracts::suyori::plugin::v1::{
    AvailabilityState, CandidateAvailability, CheckAvailabilityRequest, CheckAvailabilityResponse,
    FetchReleasePayloadRequest, FetchReleasePayloadResponse, GenerateTrickplayRequest,
    GenerateTrickplayResponse, GetIndexerCapabilitiesRequest, GetIndexerCapabilitiesResponse,
    GetSourceCapabilitiesRequest, GetSourceCapabilitiesResponse, GetTransformCapabilitiesRequest,
    GetTransformCapabilitiesResponse, IndexerCapabilities, IndexerPluginService,
    IndexerPluginServiceExt, MediaStreamDescriptor, PlanTransformRequest, PlanTransformResponse,
    PlaybackTransformPluginService, PlaybackTransformPluginServiceExt, PrewarmCandidateRequest,
    PrewarmCandidateResponse, ProbeMediaRequest, ProbeMediaResponse, ProbedAudioTrack,
    ReleaseCandidate, ReleaseProtocol, ReleaseSourceSessionRequest, ReleaseSourceSessionResponse,
    ResolveStreamRequest, ResolveStreamResponse, SearchByIdsRequest, SearchByIdsResponse,
    SourceCapabilities, SourcePluginService, SourcePluginServiceExt, StartTransformSessionRequest,
    StartTransformSessionResponse, StopTransformSessionRequest, StopTransformSessionResponse,
    TransformCapabilities,
};
use tokio::sync::Mutex;

use super::*;

struct DeferralPlugins {
    supports_probe: AtomicBool,
    probe_calls: AtomicUsize,
    start_flags: Mutex<Vec<bool>>,
    stopped_transforms: Mutex<Vec<String>>,
    released_sources: Mutex<Vec<String>>,
}

impl IndexerPluginService for DeferralPlugins {
    async fn get_indexer_capabilities<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetIndexerCapabilitiesRequest>,
    ) -> ServiceResult<impl Encodable<GetIndexerCapabilitiesResponse> + Send + use<'a>> {
        Ok(Response::new(GetIndexerCapabilitiesResponse {
            capabilities: MessageField::some(IndexerCapabilities {
                supported_domains: vec![EnumValue::from(ProtoMediaDomain::MEDIA_DOMAIN_ANIME)],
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
        _ctx: RequestContext,
        req: ServiceRequest<'_, SearchByIdsRequest>,
    ) -> ServiceResult<impl Encodable<SearchByIdsResponse> + Send + use<'a>> {
        let search_title = req.to_owned_message().search_title;
        let prefix = if self.supports_probe.load(Ordering::SeqCst) {
            "pg-probe"
        } else {
            "pg-worker"
        };
        Ok(Response::new(SearchByIdsResponse {
            candidates: vec![
                ReleaseCandidate {
                    candidate_id: format!("{prefix}-cand-1-10bit"),
                    title: format!(
                        "[Group] {search_title} {prefix} - 01 [1080p][BluRay][H264][AAC].mkv"
                    ),
                    protocol: EnumValue::from(ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT),
                    indexer_name: "deferral_indexer".into(),
                    size_bytes: 2_000_000_000,
                    ..Default::default()
                },
                ReleaseCandidate {
                    candidate_id: format!("{prefix}-cand-2-unavailable"),
                    title: format!("[Group] {search_title} {prefix} - 01 [720p][H264][AAC].mp4"),
                    protocol: EnumValue::from(ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT),
                    indexer_name: "deferral_indexer".into(),
                    size_bytes: 700_000_000,
                    ..Default::default()
                },
            ],
            ..Default::default()
        }))
    }

    async fn fetch_release_payload<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, FetchReleasePayloadRequest>,
    ) -> ServiceResult<impl Encodable<FetchReleasePayloadResponse> + Send + use<'a>> {
        Err::<Response<FetchReleasePayloadResponse>, _>(ConnectError::unimplemented("unused"))
    }
}

impl SourcePluginService for DeferralPlugins {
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
        if cand.candidate_id.ends_with("-cand-2-unavailable") {
            return Err(ConnectError::unavailable("backup stream offline"));
        }
        Ok(Response::new(ResolveStreamResponse {
            stream: MessageField::some(MediaStreamDescriptor {
                session_id: format!("pg-src-{}", Uuid::now_v7()),
                delivery_mode: EnumValue::from(ProtoDeliveryMode::DELIVERY_MODE_DIRECT_STREAM),
                stream_url: "https://upstream.example.invalid/pg/item.mkv".into(),
                container: "mkv".into(),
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
        self.released_sources
            .lock()
            .await
            .push(req.to_owned_message().session_id);
        Ok(Response::new(ReleaseSourceSessionResponse::default()))
    }
}

impl PlaybackTransformPluginService for DeferralPlugins {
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
                supports_probe_media: self.supports_probe.load(Ordering::SeqCst),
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
        let allow_vt = req
            .to_owned_message()
            .limits
            .into_option()
            .is_some_and(|l| l.allow_video_transcode);
        self.start_flags.lock().await.push(allow_vt);
        if !allow_vt {
            return Err(ConnectError::failed_precondition(
                "video policy rejected: 10-bit h264 exceeds client bit-depth limit (8-bit (html5-video H.264 limit)) with allow_video_transcode=false",
            ));
        }
        let sid = format!("pg-tx-{}", Uuid::now_v7());
        let url = format!("http://127.0.0.1:18081/sessions/{sid}/stream.mp4");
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
        req: ServiceRequest<'_, StopTransformSessionRequest>,
    ) -> ServiceResult<impl Encodable<StopTransformSessionResponse> + Send + use<'a>> {
        self.stopped_transforms
            .lock()
            .await
            .push(req.to_owned_message().transform_session_id);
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
            bit_depth: Some(10),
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
#[ignore = "run via tests/container/run.py with a private PostgreSQL TLS fixture"]
async fn postgres_tier5_to_tier6_deferral_probe_and_worker_rejection()
-> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let path = std::env::var("SUYORI_TEST_DATABASE_DSN_FILE")?;
    let dsn = std::fs::read_to_string(path)?;
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

    let plugins = Arc::new(DeferralPlugins {
        supports_probe: AtomicBool::new(true),
        probe_calls: AtomicUsize::new(0),
        start_flags: Mutex::new(Vec::new()),
        stopped_transforms: Mutex::new(Vec::new()),
        released_sources: Mutex::new(Vec::new()),
    });
    let router = PluginServiceExt::register(Arc::new(MockIdentityPlugin), Router::new());
    let router = IdentityPluginServiceExt::register(Arc::new(MockIdentityPlugin), router);
    let router = IndexerPluginServiceExt::register(plugins.clone(), router);
    let router = SourcePluginServiceExt::register(plugins.clone(), router);
    let router = PlaybackTransformPluginServiceExt::register(plugins.clone(), router);

    let bound = Server::bind("127.0.0.1:0".parse::<SocketAddr>()?).await?;
    let addr = bound.local_addr()?;
    let (tx, rx) = oneshot::channel::<()>();
    let server_task = tokio::spawn(async move {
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
  ha_mode: true
  cookie_secure: false
database:
  postgres:
    dsn_file: "file:///run/secrets/pg-dsn"
security:
  token_encryption_key_file: "file:///run/secrets/token-kek"
  session_signing_key_file: "file:///run/secrets/session-key"
media_relay:
  public_base_url: "https://watch.example.test/media"
  internal_base_url: "http://127.0.0.1:8082/media"
  control_endpoint: "http://127.0.0.1:9091"
  ticket_signing_key_file: "file:///run/secrets/relay-signing-key"
  ticket_ttl_seconds: 900
infrastructure:
  event_bus: {{ backend: postgres }}
  client_transport: {{ backend: websocket }}
  distributed_cache: {{ backend: postgres }}
  presence_store: {{ backend: postgres }}
  outbox_queue: {{ backend: postgres }}
  lease_coordinator: {{ backend: postgres }}
identity:
  default_provider_plugin_id: mock_identity
  rbac:
    roles:
      owner: {{ ops_read: true, multi_profile: true, max_profiles: 4, watch_together_host: true }}
    group_mappings:
      owners: [owner]
delivery_policies:
  default:
    allow_lossless_remux: true
    allow_audio_transcode: true
    allow_video_transcode: true
    max_failover_attempts: 4
plugins:
  - id: mock_identity
    endpoint: "http://{addr}"
    categories: ["identity"]
  - id: deferral_indexer
    endpoint: "http://{addr}"
    categories: ["indexer"]
  - id: deferral_source
    endpoint: "http://{addr}"
    categories: ["source"]
  - id: deferral_worker
    endpoint: "http://{addr}"
    categories: ["playback_transform"]
    circuit_breaker: {{ failure_threshold: 2, cooldown_seconds: 60 }}
"#
    );

    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(dsn.trim())
        .await?;
    run_migrations(&pool).await?;
    let cfg = ServerConfig::from_yaml_str(&yaml)?;
    let state = CoreState::connect_postgres(
        cfg,
        test_presentation(),
        pool.clone(),
        CoreSecrets::default(),
    )
    .await?;

    let media_probe = Uuid::now_v7();
    let media_worker = Uuid::now_v7();
    for id in [media_probe, media_worker] {
        state
            .upsert_canonical_media(seed_frieren(id), vec![])
            .await?;
    }

    let base_uri: Uri = "http://localhost".parse()?;
    let pub_t = ServiceTransport::new(ConnectRpcService::new(build_public_router(state.clone())));
    let ops_t = ServiceTransport::new(ConnectRpcService::new(build_ops_router(state.clone())));
    let auth = AuthServiceClient::new(
        pub_t.clone(),
        ClientConfig::new(base_uri.clone()).with_protocol(Protocol::Connect),
    );
    let (token, _, _) = login_user(&auth, "code-deferral").await?;
    let authed = bearer_cfg(&base_uri, &token)?;
    let profile_id = ProfileServiceClient::new(pub_t.clone(), authed.clone())
        .list_profiles(ListProfilesRequest::default())
        .await?
        .into_view()
        .to_owned_message()
        .profiles[0]
        .profile_id
        .clone();

    let playback = PlaybackServiceClient::new(pub_t, authed);
    let web_client = ClientCapabilities {
        platform: "web".into(),
        player_engine: "html5-video".into(),
        direct_containers: vec!["mp4".into()],
        video_codecs: vec!["h264".into()],
        audio_codecs: vec!["aac".into()],
        max_height: 1080,
        ..Default::default()
    };

    // Path 1: Probe discovers 10-bit H.264 on Tier 5 -> deferred -> Tier 6 succeeds on Postgres.
    let probe_resp = playback
        .resolve_playback(ResolvePlaybackRequest {
            profile_id: profile_id.clone(),
            canonical_media_id: media_probe.to_string(),
            client: MessageField::some(web_client.clone()),
            ..Default::default()
        })
        .await?
        .into_view()
        .to_owned_message();
    let probe_selected = probe_resp
        .alternative_options
        .iter()
        .find(|o| o.option_id == probe_resp.selected_option_id)
        .ok_or("missing probe selected option")?;
    assert!(probe_selected.release_title.contains("1080p"));
    let probe_stream = probe_resp
        .primary_stream
        .into_option()
        .ok_or("missing probe primary_stream")?;
    assert_eq!(
        probe_stream.delivery_mode,
        EnumValue::from(ProtoDeliveryMode::DELIVERY_MODE_VIDEO_TRANSCODE)
    );
    assert_eq!(plugins.probe_calls.load(Ordering::SeqCst), 1);
    assert_eq!(plugins.start_flags.lock().await.as_slice(), &[true]);
    playback
        .stop_playback_session(StopPlaybackSessionRequest {
            profile_id: profile_id.clone(),
            playback_session_id: probe_stream.session_id,
            ..Default::default()
        })
        .await?;

    // Path 2: Worker StartTransformSession returns FailedPrecondition in Tier 5 -> deferred -> Tier 6 succeeds.
    plugins.supports_probe.store(false, Ordering::SeqCst);
    plugins.start_flags.lock().await.clear();
    let worker_resp = playback
        .resolve_playback(ResolvePlaybackRequest {
            profile_id: profile_id.clone(),
            canonical_media_id: media_worker.to_string(),
            client: MessageField::some(web_client),
            ..Default::default()
        })
        .await?
        .into_view()
        .to_owned_message();
    let worker_selected = worker_resp
        .alternative_options
        .iter()
        .find(|o| o.option_id == worker_resp.selected_option_id)
        .ok_or("missing worker selected option")?;
    assert!(worker_selected.release_title.contains("1080p"));
    let worker_stream = worker_resp
        .primary_stream
        .into_option()
        .ok_or("missing worker primary_stream")?;
    assert_eq!(
        worker_stream.delivery_mode,
        EnumValue::from(ProtoDeliveryMode::DELIVERY_MODE_VIDEO_TRANSCODE)
    );
    assert_eq!(plugins.start_flags.lock().await.as_slice(), &[false, true]);
    playback
        .stop_playback_session(StopPlaybackSessionRequest {
            profile_id,
            playback_session_id: worker_stream.session_id,
            ..Default::default()
        })
        .await?;

    let traces = OpsServiceClient::new(
        ops_t,
        ClientConfig::new(base_uri).with_protocol(Protocol::Connect),
    )
    .list_playback_traces(ListPlaybackTracesRequest::default())
    .await?
    .into_view()
    .to_owned_message()
    .traces;
    assert!(
        traces
            .iter()
            .filter(|t| t.selected_mode
                == EnumValue::from(ProtoDeliveryMode::DELIVERY_MODE_VIDEO_TRANSCODE))
            .count()
            >= 2
    );
    assert_eq!(plugins.stopped_transforms.lock().await.len(), 2);
    assert!(plugins.released_sources.lock().await.len() >= 4);

    let _ = tx.send(());
    let _ = server_task.await;
    pool.close().await;
    Ok(())
}
