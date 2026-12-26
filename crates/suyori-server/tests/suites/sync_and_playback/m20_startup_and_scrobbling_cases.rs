//! Integration tests for M20 startup latency & scrobbling fixes (#63):
//! 1. Client-agnostic discovery cache shared across distinct `ClientCapabilities` (WebGPU vs HTML5/HLS).
//! 2. Concurrent execution of subtitle lookup, playback enrichment segments, and direct-play trickplay,
//!    with bounded best-effort timeouts and leak-free cleanup of late trickplay leases.
//! 3. Transitioning `Paused` library entries back to `Watching` on progress/completion and to
//!    `Completed` on the final episode.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use http::Uri;
use suyori_config::{EffectiveConfig, ServerConfig};
use suyori_contracts::buffa::{EnumValue, MessageField};
use suyori_contracts::buffa_types::google::protobuf::Timestamp;
use suyori_contracts::connectrpc::client::ServiceTransport;
use suyori_contracts::connectrpc::{
    ConnectError, ConnectRpcService, Encodable, RequestContext, Response, Router, ServiceRequest,
    ServiceResult,
};
use suyori_contracts::suyori::api::v1::{
    GetLibraryEntryRequest, LibraryServiceClient, ListPlaybackOptionsRequest,
    PlaybackServiceClient, ReportPlaybackProgressRequest, ResolvePlaybackRequest,
    StopPlaybackSessionRequest, UpdateLibraryEntryRequest,
};
use suyori_contracts::suyori::common::v1::{
    ClientCapabilities, DeliveryMode as ProtoDeliveryMode, HardwareAccelKind, HdrProfile,
    WatchStatus as ProtoWatchStatus,
};
use suyori_contracts::suyori::plugin::v1::{
    AvailabilityState, CandidateAvailability, CheckAvailabilityRequest, CheckAvailabilityResponse,
    EnrichmentCapabilities, FetchReleasePayloadRequest, FetchReleasePayloadResponse,
    FetchSubtitleRequest, FetchSubtitleResponse, GenerateTrickplayRequest,
    GenerateTrickplayResponse, GetChaptersRequest, GetChaptersResponse,
    GetEnrichmentCapabilitiesRequest, GetEnrichmentCapabilitiesResponse,
    GetIndexerCapabilitiesRequest, GetIndexerCapabilitiesResponse, GetPlaybackSegmentsRequest,
    GetPlaybackSegmentsResponse, GetSourceCapabilitiesRequest, GetSourceCapabilitiesResponse,
    GetSubtitleCapabilitiesRequest, GetSubtitleCapabilitiesResponse,
    GetTransformCapabilitiesRequest, GetTransformCapabilitiesResponse, GetTrickplayRequest,
    GetTrickplayResponse, IndexerCapabilities, IndexerPluginService, IndexerPluginServiceExt,
    MediaSegment, MediaSegmentKind, MediaStreamDescriptor, PlanTransformRequest,
    PlanTransformResponse, PlaybackEnrichmentPluginService, PlaybackEnrichmentPluginServiceExt,
    PlaybackTransformPluginService, PlaybackTransformPluginServiceExt, PrewarmCandidateRequest,
    PrewarmCandidateResponse, ProbeMediaRequest, ProbeMediaResponse, ReleaseCandidate,
    ReleaseProtocol, ReleaseSourceSessionRequest, ReleaseSourceSessionResponse,
    ResolveStreamRequest, ResolveStreamResponse, SearchByIdsRequest, SearchByIdsResponse,
    SearchSubtitlesRequest, SearchSubtitlesResponse, SourceCapabilities, SourcePluginService,
    SourcePluginServiceExt, StartTransformSessionRequest, StartTransformSessionResponse,
    StopTransformSessionRequest, StopTransformSessionResponse, SubtitleCapabilities, SubtitleTrack,
    SubtitlesPluginService, SubtitlesPluginServiceExt, TransformCapabilities, TrickplaySheet,
};
use suyori_domain::media::{
    AnimeFormat, CanonicalEpisode, CanonicalMedia, EpisodeKind, MediaDomain, ReleaseStatus,
};
use suyori_server::state::LoadedPresentation;
use suyori_server::{CoreSecrets, CoreState, build_public_router};
use time::OffsetDateTime;
use tokio::sync::{Barrier, Notify};
use uuid::Uuid;

use super::{
    IdentityPluginServiceExt, MockAuthPlugin, PluginServiceExt, login_owner, spawn_router,
};

fn build_config(plugins_yaml: &str) -> EffectiveConfig {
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
    discovery_cache_ttl_seconds: 300
delivery_policies:
  default:
    allow_lossless_remux: true
    allow_audio_transcode: true
    allow_video_transcode: true
    preserve_ass_subtitles: false
    preserve_hdr_metadata: false
    max_concurrent_transforms: 2
    max_failover_attempts: 4
    resolution_deadline_ms: 15000
plugins:
{plugins_yaml}
"#
    );
    ServerConfig::from_yaml_str(&yaml).expect("valid ServerConfig")
}

fn seed_two_episode_show(
    media_id: Uuid,
    ep1: Uuid,
    ep2: Uuid,
) -> (CanonicalMedia, Vec<CanonicalEpisode>) {
    let media = CanonicalMedia {
        canonical_id: media_id,
        domain: MediaDomain::Anime,
        anime_format: Some(AnimeFormat::Tv),
        release_status: ReleaseStatus::Finished,
        primary_title: "Startup Signal Series".into(),
        titles: vec![],
        synopses: vec![],
        release_year: Some(2025),
        started_at: None,
        ended_at: None,
        backdrop_url: None,
        next_airing_episode: None,
        next_airing_at: None,
        total_episodes: Some(2),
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
    let make_ep = |id, num| CanonicalEpisode {
        canonical_episode_id: id,
        canonical_media_id: media_id,
        kind: EpisodeKind::Regular,
        season_number: Some(1),
        episode_number: num,
        absolute_number: Some(num),
        titles: vec![],
        still_url: None,
        is_filler: Some(false),
        is_recap: Some(false),
        external_ids: vec![],
        aired_at: None,
        runtime_seconds: Some(1440),
    };
    (media, vec![make_ep(ep1, 1), make_ep(ep2, 2)])
}

struct CountingIndexer {
    search_calls: Arc<AtomicUsize>,
    candidates: Vec<ReleaseCandidate>,
}

impl IndexerPluginService for CountingIndexer {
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
        self.search_calls.fetch_add(1, Ordering::SeqCst);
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

struct DirectMp4Source;

impl SourcePluginService for DirectMp4Source {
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
                supports_byte_range_stream: true,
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

    async fn resolve_stream<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, ResolveStreamRequest>,
    ) -> ServiceResult<impl Encodable<ResolveStreamResponse> + Send + use<'a>> {
        let expires = OffsetDateTime::now_utc() + time::Duration::hours(1);
        Ok(Response::new(ResolveStreamResponse {
            stream: MessageField::some(MediaStreamDescriptor {
                stream_url: "https://origin.example.test/episode01.mp4".into(),
                container: "mp4".into(),
                video_codec: "h264".into(),
                audio_codec: "aac".into(),
                hdr_profile: EnumValue::from(HdrProfile::HDR_PROFILE_SDR),
                height: 1080,
                supports_byte_range: true,
                session_id: format!("src-{}", Uuid::now_v7()),
                expires_at: MessageField::some(Timestamp {
                    seconds: expires.unix_timestamp(),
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

    async fn prewarm_candidate<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, PrewarmCandidateRequest>,
    ) -> ServiceResult<impl Encodable<PrewarmCandidateResponse> + Send + use<'a>> {
        Ok(Response::new(PrewarmCandidateResponse::default()))
    }
}

struct BarrierSubtitles {
    barrier: Option<Arc<Barrier>>,
}

impl SubtitlesPluginService for BarrierSubtitles {
    async fn get_subtitle_capabilities<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetSubtitleCapabilitiesRequest>,
    ) -> ServiceResult<impl Encodable<GetSubtitleCapabilitiesResponse> + Send + use<'a>> {
        Ok(Response::new(GetSubtitleCapabilitiesResponse {
            capabilities: MessageField::some(SubtitleCapabilities::default()),
            ..Default::default()
        }))
    }

    async fn search_subtitles<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, SearchSubtitlesRequest>,
    ) -> ServiceResult<impl Encodable<SearchSubtitlesResponse> + Send + use<'a>> {
        if let Some(barrier) = &self.barrier {
            tokio::time::timeout(Duration::from_millis(800), barrier.wait())
                .await
                .expect("subtitles search must overlap concurrently with enrichment and trickplay");
        }
        Ok(Response::new(SearchSubtitlesResponse {
            tracks: vec![SubtitleTrack {
                track_id: "sub-en-1".into(),
                language: "en".into(),
                label: "English".into(),
                format: "srt".into(),
                ..Default::default()
            }],
            ..Default::default()
        }))
    }

    async fn fetch_subtitle<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, FetchSubtitleRequest>,
    ) -> ServiceResult<impl Encodable<FetchSubtitleResponse> + Send + use<'a>> {
        Ok(Response::new(FetchSubtitleResponse {
            format: "srt".into(),
            content_type: "text/plain; charset=utf-8".into(),
            payload: b"1\n00:00:00,000 --> 00:00:01,000\nHello\n".to_vec(),
            ..Default::default()
        }))
    }
}

struct ControlledEnrichment {
    barrier: Option<Arc<Barrier>>,
    gate: Option<Arc<Notify>>,
}

impl PlaybackEnrichmentPluginService for ControlledEnrichment {
    async fn get_enrichment_capabilities<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetEnrichmentCapabilitiesRequest>,
    ) -> ServiceResult<impl Encodable<GetEnrichmentCapabilitiesResponse> + Send + use<'a>> {
        Ok(Response::new(GetEnrichmentCapabilitiesResponse {
            capabilities: MessageField::some(EnrichmentCapabilities {
                supports_segments: true,
                ..Default::default()
            }),
            ..Default::default()
        }))
    }

    async fn get_playback_segments<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetPlaybackSegmentsRequest>,
    ) -> ServiceResult<impl Encodable<GetPlaybackSegmentsResponse> + Send + use<'a>> {
        if let Some(barrier) = &self.barrier {
            tokio::time::timeout(Duration::from_millis(800), barrier.wait())
                .await
                .expect("segment lookup must overlap concurrently with subtitles and trickplay");
        }
        if let Some(gate) = &self.gate {
            gate.notified().await;
        }
        Ok(Response::new(GetPlaybackSegmentsResponse {
            segments: vec![MediaSegment {
                kind: EnumValue::from(MediaSegmentKind::MEDIA_SEGMENT_KIND_INTRO),
                start_seconds: 10.0,
                end_seconds: 95.0,
                ..Default::default()
            }],
            ..Default::default()
        }))
    }

    async fn get_chapters<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetChaptersRequest>,
    ) -> ServiceResult<impl Encodable<GetChaptersResponse> + Send + use<'a>> {
        Ok(Response::new(GetChaptersResponse::default()))
    }

    async fn get_trickplay<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetTrickplayRequest>,
    ) -> ServiceResult<impl Encodable<GetTrickplayResponse> + Send + use<'a>> {
        Ok(Response::new(GetTrickplayResponse::default()))
    }
}

struct PreviewWorker {
    barrier: Option<Arc<Barrier>>,
    gate: Option<Arc<Notify>>,
    stop_calls: Arc<AtomicUsize>,
}

impl PlaybackTransformPluginService for PreviewWorker {
    async fn get_transform_capabilities<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetTransformCapabilitiesRequest>,
    ) -> ServiceResult<impl Encodable<GetTransformCapabilitiesResponse> + Send + use<'a>> {
        Ok(Response::new(GetTransformCapabilitiesResponse {
            capabilities: MessageField::some(TransformCapabilities {
                supported_modes: vec![EnumValue::from(
                    ProtoDeliveryMode::DELIVERY_MODE_LOSSLESS_REMUX,
                )],
                hardware_accel: vec![EnumValue::from(HardwareAccelKind::HARDWARE_ACCEL_KIND_NONE)],
                max_concurrent_sessions: 2,
                active_sessions: 0,
                supports_probe_media: false,
                supports_generate_trickplay: true,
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
        Err::<Response<PlanTransformResponse>, _>(ConnectError::unimplemented(
            "plan not used in direct play",
        ))
    }

    async fn start_transform_session<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, StartTransformSessionRequest>,
    ) -> ServiceResult<impl Encodable<StartTransformSessionResponse> + Send + use<'a>> {
        Err::<Response<StartTransformSessionResponse>, _>(ConnectError::unimplemented(
            "transform not used in direct play",
        ))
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
        if let Some(barrier) = &self.barrier {
            tokio::time::timeout(Duration::from_millis(800), barrier.wait())
                .await
                .expect("direct-play trickplay must overlap concurrently with enrichment");
        }
        if let Some(gate) = &self.gate {
            gate.notified().await;
        }
        let expires = OffsetDateTime::now_utc() + time::Duration::minutes(30);
        Ok(Response::new(GenerateTrickplayResponse {
            transform_session_id: format!("preview-{}", Uuid::now_v7()),
            trickplay: MessageField::some(TrickplaySheet {
                interval_seconds: 5,
                tile_width: 160,
                tile_height: 90,
                columns: 5,
                rows: 5,
                sprite_urls: vec!["http://worker.internal:8085/previews/p1/sprite-0.jpg".into()],
                vtt_url: Some("http://worker.internal:8085/previews/p1/trickplay.vtt".into()),
                ..Default::default()
            }),
            expires_at: MessageField::some(Timestamp {
                seconds: expires.unix_timestamp(),
                nanos: 0,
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
        self.stop_calls.fetch_add(1, Ordering::SeqCst);
        Ok(Response::new(StopTransformSessionResponse::default()))
    }
}

#[tokio::test]
async fn client_agnostic_discovery_cache_shared_across_capabilities() {
    let search_calls = Arc::new(AtomicUsize::new(0));
    let indexer = Arc::new(CountingIndexer {
        search_calls: search_calls.clone(),
        candidates: vec![ReleaseCandidate {
            candidate_id: "cand-mp4".into(),
            title: "[Group] Startup Signal Series - 01 [1080p][H264][AAC].mp4".into(),
            protocol: EnumValue::from(ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT),
            size_bytes: 400_000_000,
            ..Default::default()
        }],
    });
    let router = PluginServiceExt::register(Arc::new(MockAuthPlugin), Router::new());
    let router = IdentityPluginServiceExt::register(Arc::new(MockAuthPlugin), router);
    let router = IndexerPluginServiceExt::register(indexer, router);
    let router = SourcePluginServiceExt::register(Arc::new(DirectMp4Source), router);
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
    let state = CoreState::new_in_memory(
        build_config(&plugins_yaml),
        LoadedPresentation::default(),
        CoreSecrets::default(),
    )
    .unwrap();
    let media_id = Uuid::now_v7();
    let ep1 = Uuid::now_v7();
    let ep2 = Uuid::now_v7();
    let (media, episodes) = seed_two_episode_show(media_id, ep1, ep2);
    state.upsert_canonical_media(media, episodes).await.unwrap();

    let pub_t = ServiceTransport::new(ConnectRpcService::new(build_public_router(state.clone())));
    let base_uri: Uri = "http://localhost".parse().unwrap();
    let (owner_cfg, profile_id) = login_owner(&pub_t, &base_uri).await;
    let playback = PlaybackServiceClient::new(pub_t, owner_cfg);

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
    let vp9_only_client = ClientCapabilities {
        platform: "web".into(),
        player_engine: "html5".into(),
        direct_containers: vec!["webm".into()],
        video_codecs: vec!["vp9".into()],
        audio_codecs: vec!["opus".into()],
        max_height: 1080,
        ..Default::default()
    };

    let listed_webgpu = playback
        .list_playback_options(ListPlaybackOptionsRequest {
            profile_id: profile_id.to_string(),
            canonical_media_id: media_id.to_string(),
            canonical_episode_id: Some(ep1.to_string()),
            client: MessageField::some(webgpu_client),
            ..Default::default()
        })
        .await
        .expect("ListPlaybackOptions for WebGPU succeeds")
        .into_view()
        .to_owned_message();
    assert_eq!(listed_webgpu.options.len(), 1);
    assert_eq!(
        listed_webgpu.options[0].predicted_mode,
        EnumValue::from(ProtoDeliveryMode::DELIVERY_MODE_DIRECT_STREAM)
    );
    assert_eq!(search_calls.load(Ordering::SeqCst), 1);

    let resolved_html5 = playback
        .resolve_playback(ResolvePlaybackRequest {
            profile_id: profile_id.to_string(),
            canonical_media_id: media_id.to_string(),
            canonical_episode_id: Some(ep1.to_string()),
            client: MessageField::some(html5_hls_client),
            ..Default::default()
        })
        .await
        .expect("ResolvePlayback for HTML5/HLS hits shared discovery cache")
        .into_view()
        .to_owned_message();
    assert_eq!(
        resolved_html5.selected_option_id,
        listed_webgpu.options[0].option_id
    );
    assert_eq!(
        search_calls.load(Ordering::SeqCst),
        1,
        "HTML5/HLS resolve must reuse WebGPU discovery cache entry"
    );

    let listed_vp9 = playback
        .list_playback_options(ListPlaybackOptionsRequest {
            profile_id: profile_id.to_string(),
            canonical_media_id: media_id.to_string(),
            canonical_episode_id: Some(ep1.to_string()),
            client: MessageField::some(vp9_only_client),
            ..Default::default()
        })
        .await
        .expect("ListPlaybackOptions for VP9-only client succeeds")
        .into_view()
        .to_owned_message();
    assert_ne!(
        listed_vp9.options[0].predicted_mode, listed_webgpu.options[0].predicted_mode,
        "predicted_mode must still be recomputed dynamically per client"
    );
    assert_eq!(
        search_calls.load(Ordering::SeqCst),
        1,
        "VP9-only client must still hit shared discovery cache"
    );

    let _ = tx.send(());
    let _ = task.await;
}

#[tokio::test]
async fn enrichment_and_direct_play_trickplay_run_concurrently() {
    let barrier = Arc::new(Barrier::new(3));
    let stop_calls = Arc::new(AtomicUsize::new(0));
    let indexer = Arc::new(CountingIndexer {
        search_calls: Arc::new(AtomicUsize::new(0)),
        candidates: vec![ReleaseCandidate {
            candidate_id: "cand-mp4".into(),
            title: "[Group] Startup Signal Series - 01 [1080p][H264][AAC].mp4".into(),
            protocol: EnumValue::from(ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT),
            size_bytes: 400_000_000,
            ..Default::default()
        }],
    });
    let worker = Arc::new(PreviewWorker {
        barrier: Some(barrier.clone()),
        gate: None,
        stop_calls: stop_calls.clone(),
    });
    let router = PluginServiceExt::register(Arc::new(MockAuthPlugin), Router::new());
    let router = IdentityPluginServiceExt::register(Arc::new(MockAuthPlugin), router);
    let router = IndexerPluginServiceExt::register(indexer, router);
    let router = SourcePluginServiceExt::register(Arc::new(DirectMp4Source), router);
    let router = SubtitlesPluginServiceExt::register(
        Arc::new(BarrierSubtitles {
            barrier: Some(barrier.clone()),
        }),
        router,
    );
    let router = PlaybackEnrichmentPluginServiceExt::register(
        Arc::new(ControlledEnrichment {
            barrier: Some(barrier),
            gate: None,
        }),
        router,
    );
    let router = PlaybackTransformPluginServiceExt::register(worker, router);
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
  - id: sub_mock
    endpoint: "http://{addr}"
    categories: ["subtitles"]
  - id: enrich_mock
    endpoint: "http://{addr}"
    categories: ["playback_enrichment"]
  - id: worker_mock
    endpoint: "http://{addr}"
    categories: ["playback_transform"]"#
    );
    let state = CoreState::new_in_memory(
        build_config(&plugins_yaml),
        LoadedPresentation::default(),
        CoreSecrets::default(),
    )
    .unwrap();
    let media_id = Uuid::now_v7();
    let ep1 = Uuid::now_v7();
    let ep2 = Uuid::now_v7();
    let (media, episodes) = seed_two_episode_show(media_id, ep1, ep2);
    state.upsert_canonical_media(media, episodes).await.unwrap();

    let pub_t = ServiceTransport::new(ConnectRpcService::new(build_public_router(state.clone())));
    let base_uri: Uri = "http://localhost".parse().unwrap();
    let (owner_cfg, profile_id) = login_owner(&pub_t, &base_uri).await;
    let playback = PlaybackServiceClient::new(pub_t, owner_cfg);

    let resolved = playback
        .resolve_playback(ResolvePlaybackRequest {
            profile_id: profile_id.to_string(),
            canonical_media_id: media_id.to_string(),
            canonical_episode_id: Some(ep1.to_string()),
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
        .expect("direct play resolve with concurrent subtitles, enrichment, and trickplay succeeds")
        .into_view()
        .to_owned_message();

    assert_eq!(resolved.subtitles.len(), 1);
    assert_eq!(resolved.subtitles[0].source_plugin_id, "sub_mock");
    assert_eq!(resolved.segments.len(), 1);
    assert_eq!(resolved.segments[0].source_plugin_id, "enrich_mock");
    assert_eq!(resolved.segments[0].start_seconds, 10.0);
    assert_eq!(resolved.segments[0].end_seconds, 95.0);

    let trickplay = resolved
        .trickplay
        .into_option()
        .expect("fast concurrent direct-play trickplay must be attached");
    assert!(
        trickplay
            .vtt_url
            .as_deref()
            .unwrap()
            .starts_with("https://watch.example.test/media/assets/")
    );
    assert!(trickplay.sprite_urls[0].starts_with("https://watch.example.test/media/assets/"));

    let session_id = resolved.primary_stream.into_option().unwrap().session_id;
    let stopped = playback
        .stop_playback_session(StopPlaybackSessionRequest {
            profile_id: profile_id.to_string(),
            playback_session_id: session_id,
            ..Default::default()
        })
        .await
        .expect("StopPlaybackSession succeeds")
        .into_view()
        .to_owned_message();
    assert!(stopped.released);
    assert_eq!(
        stop_calls.load(Ordering::SeqCst),
        1,
        "stopping playback must release the preview transform session"
    );

    let _ = tx.send(());
    let _ = task.await;
}

#[tokio::test]
async fn slow_enrichment_and_trickplay_are_bounded_and_release_late_preview() {
    let slow_enrich_gate = Arc::new(Notify::new());
    let slow_preview_gate = Arc::new(Notify::new());
    let stop_calls = Arc::new(AtomicUsize::new(0));
    let indexer = Arc::new(CountingIndexer {
        search_calls: Arc::new(AtomicUsize::new(0)),
        candidates: vec![ReleaseCandidate {
            candidate_id: "cand-mp4".into(),
            title: "[Group] Startup Signal Series - 01 [1080p][H264][AAC].mp4".into(),
            protocol: EnumValue::from(ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT),
            size_bytes: 400_000_000,
            ..Default::default()
        }],
    });
    let worker = Arc::new(PreviewWorker {
        barrier: None,
        gate: Some(slow_preview_gate.clone()),
        stop_calls: stop_calls.clone(),
    });
    let router = PluginServiceExt::register(Arc::new(MockAuthPlugin), Router::new());
    let router = IdentityPluginServiceExt::register(Arc::new(MockAuthPlugin), router);
    let router = IndexerPluginServiceExt::register(indexer, router);
    let router = SourcePluginServiceExt::register(Arc::new(DirectMp4Source), router);
    let router =
        SubtitlesPluginServiceExt::register(Arc::new(BarrierSubtitles { barrier: None }), router);
    let router = PlaybackEnrichmentPluginServiceExt::register(
        Arc::new(ControlledEnrichment {
            barrier: None,
            gate: Some(slow_enrich_gate.clone()),
        }),
        router,
    );
    let router = PlaybackTransformPluginServiceExt::register(worker, router);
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
  - id: sub_fast
    endpoint: "http://{addr}"
    categories: ["subtitles"]
    timeout_ms: 8000
  - id: enrich_slow
    endpoint: "http://{addr}"
    categories: ["playback_enrichment"]
    timeout_ms: 8000
  - id: worker_slow
    endpoint: "http://{addr}"
    categories: ["playback_transform"]
    timeout_ms: 8000"#
    );
    let state = CoreState::new_in_memory(
        build_config(&plugins_yaml),
        LoadedPresentation::default(),
        CoreSecrets::default(),
    )
    .unwrap();
    let media_id = Uuid::now_v7();
    let ep1 = Uuid::now_v7();
    let ep2 = Uuid::now_v7();
    let (media, episodes) = seed_two_episode_show(media_id, ep1, ep2);
    state.upsert_canonical_media(media, episodes).await.unwrap();

    let pub_t = ServiceTransport::new(ConnectRpcService::new(build_public_router(state.clone())));
    let base_uri: Uri = "http://localhost".parse().unwrap();
    let (owner_cfg, profile_id) = login_owner(&pub_t, &base_uri).await;
    let playback = PlaybackServiceClient::new(pub_t, owner_cfg);

    let started = Instant::now();
    let resolved = playback
        .resolve_playback(ResolvePlaybackRequest {
            profile_id: profile_id.to_string(),
            canonical_media_id: media_id.to_string(),
            canonical_episode_id: Some(ep1.to_string()),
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
        .expect("ResolvePlayback must succeed despite slow enrichment and slow trickplay")
        .into_view()
        .to_owned_message();
    let elapsed = started.elapsed();

    assert!(
        elapsed < Duration::from_millis(2500),
        "best-effort enrichment and trickplay must overlap within bounded timeouts, took {elapsed:?}"
    );
    assert_eq!(resolved.subtitles.len(), 1);
    assert_eq!(resolved.subtitles[0].source_plugin_id, "sub_fast");
    assert!(resolved.segments.is_empty());
    assert!(resolved.trickplay.as_option().is_none());

    // Release the late trickplay reply and verify the detached cleanup guard stops it.
    slow_preview_gate.notify_waiters();
    slow_enrich_gate.notify_waiters();
    let deadline = Instant::now() + Duration::from_secs(2);
    while stop_calls.load(Ordering::SeqCst) == 0 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        stop_calls.load(Ordering::SeqCst),
        1,
        "late trickplay lease must be stopped automatically when dropped"
    );

    let _ = tx.send(());
    let _ = task.await;
}

#[tokio::test]
async fn paused_library_entry_resumes_to_watching_and_completes_on_final_episode() {
    let router = PluginServiceExt::register(Arc::new(MockAuthPlugin), Router::new());
    let router = IdentityPluginServiceExt::register(Arc::new(MockAuthPlugin), router);
    let (addr, tx, task) = spawn_router(router).await;

    let plugins_yaml = format!(
        r#"  - id: mock_identity
    endpoint: "http://{addr}"
    categories: ["identity"]"#
    );
    let state = CoreState::new_in_memory(
        build_config(&plugins_yaml),
        LoadedPresentation::default(),
        CoreSecrets::default(),
    )
    .unwrap();
    let media_id = Uuid::now_v7();
    let ep1 = Uuid::now_v7();
    let ep2 = Uuid::now_v7();
    let (media, episodes) = seed_two_episode_show(media_id, ep1, ep2);
    state.upsert_canonical_media(media, episodes).await.unwrap();

    let pub_t = ServiceTransport::new(ConnectRpcService::new(build_public_router(state.clone())));
    let base_uri: Uri = "http://localhost".parse().unwrap();
    let (owner_cfg, profile_id) = login_owner(&pub_t, &base_uri).await;
    let playback = PlaybackServiceClient::new(pub_t.clone(), owner_cfg.clone());
    let library = LibraryServiceClient::new(pub_t, owner_cfg);

    // Pause the title in the profile's library.
    library
        .update_library_entry(UpdateLibraryEntryRequest {
            profile_id: profile_id.to_string(),
            canonical_media_id: media_id.to_string(),
            status: Some(EnumValue::from(ProtoWatchStatus::WATCH_STATUS_PAUSED)),
            progress_count: Some(0),
            ..Default::default()
        })
        .await
        .expect("set entry to Paused");

    // Partial progress on episode 1 transitions Paused -> Watching.
    playback
        .report_playback_progress(ReportPlaybackProgressRequest {
            profile_id: profile_id.to_string(),
            canonical_media_id: media_id.to_string(),
            canonical_episode_id: Some(ep1.to_string()),
            position_seconds: 120.0,
            duration_seconds: 1440.0,
            idempotency_key: "paused-partial-ep1".into(),
            ..Default::default()
        })
        .await
        .expect("report partial progress");
    let after_partial = library
        .get_library_entry(GetLibraryEntryRequest {
            profile_id: profile_id.to_string(),
            canonical_media_id: media_id.to_string(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_view()
        .to_owned_message()
        .entry
        .into_option()
        .unwrap();
    assert_eq!(
        after_partial.status,
        EnumValue::from(ProtoWatchStatus::WATCH_STATUS_WATCHING)
    );
    assert_eq!(after_partial.progress_count, 0);

    // Pause again, then complete episode 1 (1/2) -> transitions Paused -> Watching.
    library
        .update_library_entry(UpdateLibraryEntryRequest {
            profile_id: profile_id.to_string(),
            canonical_media_id: media_id.to_string(),
            status: Some(EnumValue::from(ProtoWatchStatus::WATCH_STATUS_PAUSED)),
            ..Default::default()
        })
        .await
        .expect("re-pause entry");
    let ep1_resp = playback
        .report_playback_progress(ReportPlaybackProgressRequest {
            profile_id: profile_id.to_string(),
            canonical_media_id: media_id.to_string(),
            canonical_episode_id: Some(ep1.to_string()),
            position_seconds: 1300.0,
            duration_seconds: 1440.0,
            idempotency_key: "paused-complete-ep1".into(),
            ..Default::default()
        })
        .await
        .expect("report ep1 completion")
        .into_view()
        .to_owned_message();
    assert!(ep1_resp.auto_marked_watched);
    let after_ep1 = library
        .get_library_entry(GetLibraryEntryRequest {
            profile_id: profile_id.to_string(),
            canonical_media_id: media_id.to_string(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_view()
        .to_owned_message()
        .entry
        .into_option()
        .unwrap();
    assert_eq!(
        after_ep1.status,
        EnumValue::from(ProtoWatchStatus::WATCH_STATUS_WATCHING)
    );
    assert_eq!(after_ep1.progress_count, 1);
    assert!(after_ep1.completed_at.as_option().is_none());

    // Completing the final episode (2/2) transitions Watching -> Completed.
    let ep2_resp = playback
        .report_playback_progress(ReportPlaybackProgressRequest {
            profile_id: profile_id.to_string(),
            canonical_media_id: media_id.to_string(),
            canonical_episode_id: Some(ep2.to_string()),
            position_seconds: 1300.0,
            duration_seconds: 1440.0,
            idempotency_key: "watching-complete-ep2".into(),
            ..Default::default()
        })
        .await
        .expect("report ep2 completion")
        .into_view()
        .to_owned_message();
    assert!(ep2_resp.auto_marked_watched);
    let after_ep2 = library
        .get_library_entry(GetLibraryEntryRequest {
            profile_id: profile_id.to_string(),
            canonical_media_id: media_id.to_string(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_view()
        .to_owned_message()
        .entry
        .into_option()
        .unwrap();
    assert_eq!(
        after_ep2.status,
        EnumValue::from(ProtoWatchStatus::WATCH_STATUS_COMPLETED)
    );
    assert_eq!(after_ep2.progress_count, 2);
    assert!(after_ep2.completed_at.as_option().is_some());

    let _ = tx.send(());
    let _ = task.await;
}
