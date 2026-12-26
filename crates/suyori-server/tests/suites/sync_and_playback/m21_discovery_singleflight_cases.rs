//! End-to-end integration tests for M21 discovery singleflight coalescing (#65):
//! When a client prewarms `ListPlaybackOptions` and immediately clicks Play
//! (`ResolvePlayback`) while the first discovery fan-out is still in-flight,
//! both RPCs coalesce onto the single in-flight discovery without firing
//! duplicate indexer/source RPCs.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use http::Uri;
use suyori_config::{EffectiveConfig, ServerConfig};
use suyori_contracts::buffa::{EnumValue, MessageField};
use suyori_contracts::buffa_types::google::protobuf::Timestamp;
use suyori_contracts::connectrpc::client::ServiceTransport;
use suyori_contracts::connectrpc::{
    ConnectRpcService, Encodable, RequestContext, Response, Router, ServiceRequest, ServiceResult,
};
use suyori_contracts::suyori::api::v1::{
    ListPlaybackOptionsRequest, PlaybackServiceClient, ResolvePlaybackRequest,
};
use suyori_contracts::suyori::common::v1::{ClientCapabilities, HdrProfile};
use suyori_contracts::suyori::plugin::v1::{
    AvailabilityState, CandidateAvailability, CheckAvailabilityRequest, CheckAvailabilityResponse,
    FetchReleasePayloadRequest, FetchReleasePayloadResponse, GetIndexerCapabilitiesRequest,
    GetIndexerCapabilitiesResponse, GetSourceCapabilitiesRequest, GetSourceCapabilitiesResponse,
    IndexerCapabilities, IndexerPluginService, IndexerPluginServiceExt, MediaStreamDescriptor,
    PrewarmCandidateRequest, PrewarmCandidateResponse, ReleaseCandidate, ReleaseProtocol,
    ReleaseSourceSessionRequest, ReleaseSourceSessionResponse, ResolveStreamRequest,
    ResolveStreamResponse, SearchByIdsRequest, SearchByIdsResponse, SourceCapabilities,
    SourcePluginService, SourcePluginServiceExt,
};
use suyori_domain::media::{
    AnimeFormat, CanonicalEpisode, CanonicalMedia, EpisodeKind, MediaDomain, ReleaseStatus,
};
use suyori_server::state::LoadedPresentation;
use suyori_server::{CoreSecrets, CoreState, build_public_router};
use time::OffsetDateTime;
use tokio::sync::Notify;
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

struct GatedSingleflightIndexer {
    search_calls: Arc<AtomicUsize>,
    first_started: Arc<Notify>,
    release_first: Arc<Notify>,
    candidates: Vec<ReleaseCandidate>,
}

impl IndexerPluginService for GatedSingleflightIndexer {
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
        let call = self.search_calls.fetch_add(1, Ordering::SeqCst);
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
        _ctx: RequestContext,
        _req: ServiceRequest<'_, FetchReleasePayloadRequest>,
    ) -> ServiceResult<impl Encodable<FetchReleasePayloadResponse> + Send + use<'a>> {
        Ok(Response::new(FetchReleasePayloadResponse::default()))
    }
}

struct CountingDirectSource {
    availability_calls: Arc<AtomicUsize>,
}

impl SourcePluginService for CountingDirectSource {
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
        self.availability_calls.fetch_add(1, Ordering::SeqCst);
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
                stream_url: "https://origin.example.test/singleflight-e01.mp4".into(),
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

#[tokio::test]
async fn concurrent_list_options_and_resolve_playback_coalesce_singleflight() {
    let auth = Arc::new(MockAuthPlugin);
    let auth_router = PluginServiceExt::register(
        auth.clone(),
        IdentityPluginServiceExt::register(auth, Router::new()),
    );
    let (auth_addr, auth_tx, auth_handle) = spawn_router(auth_router).await;

    let search_calls = Arc::new(AtomicUsize::new(0));
    let first_started = Arc::new(Notify::new());
    let release_first = Arc::new(Notify::new());
    let availability_calls = Arc::new(AtomicUsize::new(0));

    let indexer = Arc::new(GatedSingleflightIndexer {
        search_calls: search_calls.clone(),
        first_started: first_started.clone(),
        release_first: release_first.clone(),
        candidates: vec![ReleaseCandidate {
            candidate_id: "sf-rel-01".into(),
            title: "Singleflight Series E01 1080p H264 AAC.mp4".into(),
            indexer_name: "mock_indexer".into(),
            protocol: EnumValue::from(ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT),
            payload_uri: "https://origin.example.test/singleflight-e01.mp4".into(),
            size_bytes: 700_000_000,
            ..Default::default()
        }],
    });
    let source = Arc::new(CountingDirectSource {
        availability_calls: availability_calls.clone(),
    });
    let plugin_router = SourcePluginServiceExt::register(
        source,
        IndexerPluginServiceExt::register(indexer, Router::new()),
    );
    let (plugin_addr, plugin_tx, plugin_handle) = spawn_router(plugin_router).await;

    let plugins_yaml = format!(
        r#"
  - id: mock_identity
    endpoint: "http://{auth_addr}"
    categories: ["identity"]
  - id: mock_indexer
    endpoint: "http://{plugin_addr}"
    categories: ["indexer"]
    timeout_ms: 5000
  - id: mock_source
    endpoint: "http://{plugin_addr}"
    categories: ["source"]
    timeout_ms: 5000
"#
    );
    let cfg = build_config(&plugins_yaml);
    let state =
        CoreState::new_in_memory(cfg, LoadedPresentation::default(), CoreSecrets::default())
            .expect("CoreState");

    let media_id = Uuid::now_v7();
    let ep_id = Uuid::now_v7();
    let media = CanonicalMedia {
        canonical_id: media_id,
        domain: MediaDomain::Anime,
        anime_format: Some(AnimeFormat::Tv),
        release_status: ReleaseStatus::Finished,
        primary_title: "Singleflight Series".into(),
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
        canonical_episode_id: ep_id,
        canonical_media_id: media_id,
        kind: EpisodeKind::Regular,
        season_number: Some(1),
        episode_number: 1,
        absolute_number: Some(1),
        titles: vec![],
        still_url: None,
        is_filler: Some(false),
        is_recap: Some(false),
        external_ids: vec![],
        aired_at: None,
        runtime_seconds: Some(1440),
    };
    state
        .upsert_canonical_media(media, vec![episode])
        .await
        .expect("seed media");

    let state_for_check = state.clone();
    let transport = ServiceTransport::new(ConnectRpcService::new(build_public_router(state)));
    let base_uri: Uri = "http://localhost".parse().unwrap();
    let (authed_cfg, profile_id) = login_owner(&transport, &base_uri).await;

    let webgpu_caps = ClientCapabilities {
        platform: "web".into(),
        player_engine: "webgpu".into(),
        direct_containers: vec!["mp4".into(), "mkv".into()],
        video_codecs: vec!["h264".into(), "hevc".into()],
        audio_codecs: vec!["aac".into(), "opus".into()],
        max_height: 2160,
        supports_webgpu: true,
        ..Default::default()
    };
    let html5_caps = ClientCapabilities {
        platform: "web".into(),
        player_engine: "html5".into(),
        direct_containers: vec!["mp4".into()],
        video_codecs: vec!["h264".into()],
        audio_codecs: vec!["aac".into()],
        max_height: 1080,
        supports_webgpu: false,
        ..Default::default()
    };

    let started = first_started.notified();
    tokio::pin!(started);
    started.as_mut().enable();

    let list_client = PlaybackServiceClient::new(transport.clone(), authed_cfg.clone());
    let list_task = tokio::spawn({
        let profile_id = profile_id.to_string();
        let media_id = media_id.to_string();
        let ep_id = ep_id.to_string();
        async move {
            list_client
                .list_playback_options(ListPlaybackOptionsRequest {
                    profile_id,
                    canonical_media_id: media_id,
                    canonical_episode_id: Some(ep_id),
                    client: MessageField::some(webgpu_caps),
                    bypass_discovery_cache: false,
                    ..Default::default()
                })
                .await
                .expect("ListPlaybackOptions succeeds")
                .into_view()
                .to_owned_message()
        }
    });

    tokio::time::timeout(Duration::from_secs(5), started)
        .await
        .expect("ListPlaybackOptions entered indexer search");

    let resolve_client = PlaybackServiceClient::new(transport.clone(), authed_cfg.clone());
    let resolve_task = tokio::spawn({
        let profile_id = profile_id.to_string();
        let media_id = media_id.to_string();
        let ep_id = ep_id.to_string();
        let html5_caps = html5_caps.clone();
        async move {
            resolve_client
                .resolve_playback(ResolvePlaybackRequest {
                    profile_id,
                    canonical_media_id: media_id,
                    canonical_episode_id: Some(ep_id),
                    client: MessageField::some(html5_caps),
                    bypass_discovery_cache: false,
                    ..Default::default()
                })
                .await
                .expect("ResolvePlayback succeeds")
                .into_view()
                .to_owned_message()
        }
    });

    // Deterministically wait until ResolvePlayback has attached as a singleflight follower.
    tokio::time::timeout(Duration::from_secs(5), async {
        while state_for_check.discovery_inflight_followers() < 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("ResolvePlayback attached to in-flight discovery slot");
    assert_eq!(
        search_calls.load(Ordering::SeqCst),
        1,
        "ResolvePlayback arriving while ListPlaybackOptions is in-flight must coalesce"
    );

    release_first.notify_waiters();

    let (listed, resolved) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(list_task, resolve_task)
    })
    .await
    .expect("both RPCs complete cleanly");
    let listed = listed.expect("list_task join");
    let resolved = resolved.expect("resolve_task join");

    assert_eq!(search_calls.load(Ordering::SeqCst), 1);
    assert_eq!(availability_calls.load(Ordering::SeqCst), 1);
    assert_eq!(listed.options.len(), 1);
    assert_eq!(resolved.selected_option_id, listed.options[0].option_id);
    assert!(resolved.primary_stream.as_option().is_some());

    // Explicit cache bypass still triggers a fresh discovery search.
    let bypass_client = PlaybackServiceClient::new(transport, authed_cfg);
    let refreshed = bypass_client
        .list_playback_options(ListPlaybackOptionsRequest {
            profile_id: profile_id.to_string(),
            canonical_media_id: media_id.to_string(),
            canonical_episode_id: Some(ep_id.to_string()),
            client: MessageField::some(html5_caps),
            bypass_discovery_cache: true,
            ..Default::default()
        })
        .await
        .expect("bypass ListPlaybackOptions succeeds")
        .into_view()
        .to_owned_message();
    assert_eq!(refreshed.options.len(), 1);
    assert_eq!(search_calls.load(Ordering::SeqCst), 2);
    assert_eq!(availability_calls.load(Ordering::SeqCst), 2);

    let _ = plugin_tx.send(());
    let _ = plugin_handle.await;
    let _ = auth_tx.send(());
    let _ = auth_handle.await;
}
