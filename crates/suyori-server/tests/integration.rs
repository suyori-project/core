use std::net::SocketAddr;
use std::sync::Arc;

use http::Uri;
use suyori_config::{ServerConfig, ShelfBundle, SmartViewBundle};
use suyori_contracts::buffa::{EnumValue, MessageField};
use suyori_contracts::buffa_types::google::protobuf::Timestamp;
use suyori_contracts::connectrpc::client::{ClientConfig, ServiceTransport};
use suyori_contracts::connectrpc::{
    ConnectRpcService, Encodable, Protocol, RequestContext, Response, Router, Server,
    ServiceRequest, ServiceResult,
};
use suyori_contracts::suyori::api::v1::{
    CreateProfileRequest, CreateWatchTogetherRoomRequest, EvaluateSmartViewRequest,
    GetLayoutRequest, JoinWatchTogetherRoomRequest, LibraryServiceClient, ProfileServiceClient,
    SyncWatchTogetherStateRequest, UpdateLibraryEntryRequest, ViewServiceClient,
    WatchTogetherServiceClient,
};
use suyori_contracts::suyori::common::v1::{
    CircuitBreakerState, HealthState, MediaDomain as ProtoMediaDomain,
    WatchStatus as ProtoWatchStatus,
};
use suyori_contracts::suyori::ops::v1::{
    GetEffectiveConfigRequest, GetInfrastructureStatusRequest, GetSystemOverviewRequest,
    ListPluginStatusesRequest, OpsServiceClient,
};
use suyori_contracts::suyori::plugin::v1::{
    GetManifestRequest, GetManifestResponse, GetRateLimitStatusRequest, GetRateLimitStatusResponse,
    HealthCheckRequest, HealthCheckResponse, PluginCategory, PluginManifest, PluginService,
    PluginServiceExt, ValidateConfigRequest, ValidateConfigResponse,
};
use suyori_domain::media::{AnimeFormat, CanonicalMedia, MediaDomain, ReleaseStatus};
use suyori_server::state::LoadedPresentation;
use suyori_server::{CoreState, build_ops_router, build_public_router};
use time::OffsetDateTime;
use tokio::sync::oneshot;
use uuid::Uuid;

struct MockPlugin;

impl PluginService for MockPlugin {
    async fn get_manifest<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetManifestRequest>,
    ) -> ServiceResult<impl Encodable<GetManifestResponse> + Send + use<'a>> {
        Ok(Response::new(GetManifestResponse {
            manifest: MessageField::some(PluginManifest {
                id: "mock_metadata".into(),
                name: "Mock Metadata".into(),
                version: "0.1.0".into(),
                contract_version: "v1".into(),
                license_spdx: "AGPL-3.0-or-later".into(),
                categories: vec![EnumValue::from(PluginCategory::PLUGIN_CATEGORY_METADATA)],
                supported_domains: vec![EnumValue::from(ProtoMediaDomain::MEDIA_DOMAIN_ANIME)],
                ..Default::default()
            }),
            ..Default::default()
        }))
    }

    async fn health_check<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, HealthCheckRequest>,
    ) -> ServiceResult<impl Encodable<HealthCheckResponse> + Send + use<'a>> {
        Ok(Response::new(HealthCheckResponse {
            state: EnumValue::from(HealthState::HEALTH_STATE_HEALTHY),
            message: "ok".into(),
            checked_at: MessageField::some(Timestamp {
                seconds: OffsetDateTime::now_utc().unix_timestamp(),
                nanos: 0,
                ..Default::default()
            }),
            ..Default::default()
        }))
    }

    async fn validate_config<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, ValidateConfigRequest>,
    ) -> ServiceResult<impl Encodable<ValidateConfigResponse> + Send + use<'a>> {
        Ok(Response::new(ValidateConfigResponse {
            valid: true,
            ..Default::default()
        }))
    }

    async fn get_rate_limit_status<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetRateLimitStatusRequest>,
    ) -> ServiceResult<impl Encodable<GetRateLimitStatusResponse> + Send + use<'a>> {
        Ok(Response::new(GetRateLimitStatusResponse::default()))
    }
}

fn minimal_single_node_yaml(plugin_endpoint: &str, dead_endpoint: &str) -> String {
    format!(
        r#"
apiVersion: suyori.io/v1
kind: ServerConfig
server:
  public_listen: "127.0.0.1:0"
  ops_listen: "127.0.0.1:0"
  ha_mode: false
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
plugins:
  - id: mock_metadata
    endpoint: "{plugin_endpoint}"
    categories: ["metadata"]
    timeout_ms: 2000
    max_concurrency: 4
    circuit_breaker:
      failure_threshold: 2
      cooldown_seconds: 60
  - id: unreachable_plugin
    endpoint: "{dead_endpoint}"
    categories: ["indexer"]
    timeout_ms: 300
    max_concurrency: 2
    circuit_breaker:
      failure_threshold: 1
      cooldown_seconds: 60
"#
    )
}

#[tokio::test]
async fn public_api_and_isolated_ops_service_work_end_to_end() {
    // 1. Spawn a real out-of-process ConnectRPC mock plugin on loopback TCP.
    let bound = Server::bind("127.0.0.1:0".parse::<SocketAddr>().unwrap())
        .await
        .expect("bind mock plugin");
    let plugin_addr = bound.local_addr().unwrap();
    let (tx, rx) = oneshot::channel::<()>();
    let plugin_router = Arc::new(MockPlugin).register(Router::new());
    let plugin_task = tokio::spawn(async move {
        let _ = bound
            .serve_with_graceful_shutdown(plugin_router, async {
                let _ = rx.await;
            })
            .await;
    });

    // 2. Load validated ServerConfig + SmartView + Shelf bundles.
    let cfg = ServerConfig::from_yaml_str(&minimal_single_node_yaml(
        &format!("http://{plugin_addr}"),
        "http://127.0.0.1:1",
    ))
    .expect("valid single-node ServerConfig");

    let sv_bundle = SmartViewBundle::from_yaml_str(
        r#"
apiVersion: suyori.io/v1
kind: SmartViewBundle
views:
  - id: watching_anime
    title: Watching Anime
    domain: anime
    uses: [home]
    filter:
      field: library.status
      op: eq
      value: watching
    limit: 20
"#,
    )
    .expect("valid SmartViewBundle");
    let shelf_bundle = ShelfBundle::from_yaml_str(
        r#"
apiVersion: suyori.io/v1
kind: ShelfBundle
policy:
  allow_profile_overrides: true
  locked_shelf_ids: []
layouts:
  - placement: home
    shelves:
      - id: shelf_watching
        title: Watching Anime
        source:
          smart_view_ref: watching_anime
        max_items: 10
"#,
    )
    .expect("valid ShelfBundle");

    let mut pres = LoadedPresentation::default();
    for v in sv_bundle.views {
        pres.smart_views.insert(v.id.clone(), v);
    }
    pres.shelf_policy = shelf_bundle.policy;
    for l in shelf_bundle.layouts {
        pres.layouts.insert(l.placement.clone(), l);
    }

    let state = CoreState::new(cfg, pres, None).expect("CoreState initializes cleanly");
    state.plugins.probe_all().await;

    // Seed one canonical anime item.
    let anime_id = Uuid::now_v7();
    state
        .upsert_canonical_media(
            CanonicalMedia {
                canonical_id: anime_id,
                domain: MediaDomain::Anime,
                anime_format: Some(AnimeFormat::Tv),
                release_status: ReleaseStatus::Finished,
                primary_title: "Frieren: Beyond Journey's End".into(),
                titles: vec![],
                synopses: vec![],
                release_year: Some(2023),
                started_at: None,
                ended_at: None,
                total_episodes: Some(28),
                runtime_seconds: Some(1440),
                genres: vec!["Fantasy".into()],
                tags: vec![],
                studios: vec!["Madhouse".into()],
                community_score: Some(93.0),
                artwork: vec![],
                is_adult: false,
                franchise_root_id: None,
                external_ids: vec![],
                relations: vec![],
                updated_at: OffsetDateTime::now_utc(),
            },
            vec![],
        )
        .await;

    // 3. Exercise Public API via in-memory ConnectRPC ServiceTransport.
    let pub_transport =
        ServiceTransport::new(ConnectRpcService::new(build_public_router(state.clone())));
    let base_uri: Uri = "http://localhost".parse().unwrap();
    let client_cfg = ClientConfig::new(base_uri.clone()).with_protocol(Protocol::Connect);

    let profiles = ProfileServiceClient::new(pub_transport.clone(), client_cfg.clone());
    let created = profiles
        .create_profile(CreateProfileRequest {
            name: "Owner".into(),
            ..Default::default()
        })
        .await
        .expect("CreateProfile succeeds")
        .into_view()
        .to_owned_message();
    let profile_id = created.profile.into_option().unwrap().profile_id;

    let library = LibraryServiceClient::new(pub_transport.clone(), client_cfg.clone());
    let updated = library
        .update_library_entry(UpdateLibraryEntryRequest {
            profile_id: profile_id.clone(),
            canonical_media_id: anime_id.to_string(),
            status: Some(EnumValue::from(ProtoWatchStatus::WATCH_STATUS_WATCHING)),
            score_normalized: Some(95),
            idempotency_key: "req-1".into(),
            ..Default::default()
        })
        .await
        .expect("UpdateLibraryEntry succeeds")
        .into_view()
        .to_owned_message();
    assert_eq!(
        updated.entry.into_option().unwrap().score_normalized,
        Some(95)
    );

    let views = ViewServiceClient::new(pub_transport.clone(), client_cfg.clone());
    let sv_res = views
        .evaluate_smart_view(EvaluateSmartViewRequest {
            profile_id: profile_id.clone(),
            view_id: "watching_anime".into(),
            ..Default::default()
        })
        .await
        .expect("EvaluateSmartView succeeds")
        .into_view()
        .to_owned_message();
    assert_eq!(sv_res.items.len(), 1);

    let layout_res = views
        .get_layout(GetLayoutRequest {
            profile_id: profile_id.clone(),
            placement: "home".into(),
            items_per_shelf: 10,
            ..Default::default()
        })
        .await
        .expect("GetLayout succeeds")
        .into_view()
        .to_owned_message();
    assert_eq!(layout_res.shelves.len(), 1);
    assert_eq!(layout_res.shelves[0].items.len(), 1);

    let wt = WatchTogetherServiceClient::new(pub_transport, client_cfg.clone());
    let room = wt
        .create_watch_together_room(CreateWatchTogetherRoomRequest {
            profile_id: profile_id.clone(),
            canonical_media_id: anime_id.to_string(),
            ..Default::default()
        })
        .await
        .expect("CreateWatchTogetherRoom succeeds")
        .into_view()
        .to_owned_message()
        .room
        .into_option()
        .unwrap();
    let guest_id = Uuid::now_v7().to_string();
    let joined = wt
        .join_watch_together_room(JoinWatchTogetherRoomRequest {
            profile_id: guest_id,
            room_id: room.room_id.clone(),
            ..Default::default()
        })
        .await
        .expect("JoinWatchTogetherRoom succeeds")
        .into_view()
        .to_owned_message()
        .room
        .into_option()
        .unwrap();
    assert_eq!(joined.revision, 2);

    let synced = wt
        .sync_watch_together_state(SyncWatchTogetherStateRequest {
            profile_id: profile_id.clone(),
            room_id: room.room_id,
            playing: true,
            position_seconds: 42.5,
            playback_rate: 1.0,
            expected_revision: 2,
            ..Default::default()
        })
        .await
        .expect("SyncWatchTogetherState succeeds")
        .into_view()
        .to_owned_message()
        .room
        .into_option()
        .unwrap();
    assert!(synced.playing);
    assert_eq!(synced.revision, 3);

    // 4. Exercise isolated read-only OpsService on its own separate Router.
    let ops_transport =
        ServiceTransport::new(ConnectRpcService::new(build_ops_router(state.clone())));
    let ops = OpsServiceClient::new(ops_transport, client_cfg);

    let overview = ops
        .get_system_overview(GetSystemOverviewRequest::default())
        .await
        .expect("OpsService.GetSystemOverview succeeds")
        .into_view()
        .to_owned_message();
    assert_eq!(overview.plugins_total, 2);
    assert_eq!(overview.plugins_unhealthy, 1);
    assert_eq!(overview.active_watch_together_rooms, 1);

    let statuses = ops
        .list_plugin_statuses(ListPluginStatusesRequest::default())
        .await
        .expect("OpsService.ListPluginStatuses succeeds")
        .into_view()
        .to_owned_message();
    let healthy_mock = statuses
        .plugins
        .iter()
        .find(|p| {
            p.manifest
                .as_option()
                .is_some_and(|m| m.id == "mock_metadata")
        })
        .expect("mock_metadata present");
    assert_eq!(
        healthy_mock.health,
        EnumValue::from(HealthState::HEALTH_STATE_HEALTHY)
    );
    let dead_plugin = statuses
        .plugins
        .iter()
        .find(|p| {
            p.manifest
                .as_option()
                .is_some_and(|m| m.id == "unreachable_plugin")
        })
        .expect("unreachable_plugin present");
    assert_eq!(
        dead_plugin.circuit_breaker,
        EnumValue::from(CircuitBreakerState::CIRCUIT_BREAKER_STATE_OPEN)
    );

    let eff = ops
        .get_effective_config(GetEffectiveConfigRequest::default())
        .await
        .expect("OpsService.GetEffectiveConfig succeeds")
        .into_view()
        .to_owned_message();
    assert!(!eff.redacted_yaml.contains("/run/secrets/pg-dsn"));
    assert!(eff.redacted_yaml.contains("[REDACTED]"));

    let infra = ops
        .get_infrastructure_status(GetInfrastructureStatusRequest::default())
        .await
        .expect("OpsService.GetInfrastructureStatus succeeds")
        .into_view()
        .to_owned_message();
    assert_eq!(infra.backends.len(), 6);

    let _ = tx.send(());
    let _ = plugin_task.await;
}
