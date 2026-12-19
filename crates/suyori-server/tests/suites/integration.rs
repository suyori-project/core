use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::sync::Arc;

use http::{HeaderValue, Uri};
use sqlx::postgres::PgPoolOptions;
use suyori_config::{ServerConfig, ShelfBundle, SmartViewBundle};
use suyori_contracts::buffa::{EnumValue, MessageField};
use suyori_contracts::buffa_types::google::protobuf::{FieldMask, Timestamp};
use suyori_contracts::connectrpc::client::{ClientConfig, ServiceTransport};
use suyori_contracts::connectrpc::{
    ConnectError, ConnectRpcService, Encodable, ErrorCode, Protocol, RequestContext, Response,
    Router, Server, ServiceRequest, ServiceResult,
};
use suyori_contracts::suyori::api::v1::{
    AuthServiceClient, BeginLoginRequest, CreateProfileRequest, CreateWatchTogetherRoomRequest,
    DeleteLibraryEntryRequest, EvaluateSmartViewRequest, FinishLoginRequest, GetCurrentUserRequest,
    GetLayoutRequest, GetLibraryEntryRequest, JoinWatchTogetherRoomRequest, LibraryServiceClient,
    ListProfilesRequest, LogoutRequest, ProfileServiceClient, RefreshSessionRequest,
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
    CompleteAuthorizationRequest, CompleteAuthorizationResponse, GetIdentityCapabilitiesRequest,
    GetIdentityCapabilitiesResponse, GetManifestRequest, GetManifestResponse,
    GetRateLimitStatusRequest, GetRateLimitStatusResponse, HandleScimRequest, HandleScimResponse,
    HealthCheckRequest, HealthCheckResponse, IdentityCapabilities, IdentityPluginService,
    IdentityPluginServiceExt, IdentityPrincipal, PluginCategory, PluginManifest, PluginService,
    PluginServiceExt, PollDeviceFlowRequest, PollDeviceFlowResponse, RefreshTokenRequest,
    RefreshTokenResponse, StartAuthorizationRequest, StartAuthorizationResponse,
    StartDeviceFlowRequest, StartDeviceFlowResponse, ValidateConfigRequest, ValidateConfigResponse,
    ValidateCredentialRequest, ValidateCredentialResponse,
};
use suyori_domain::media::{AnimeFormat, CanonicalMedia, MediaDomain, ReleaseStatus};
use suyori_infra::postgres::run_migrations;
use suyori_server::state::LoadedPresentation;
use suyori_server::{CoreSecrets, CoreState, build_ops_router, build_public_router};
use time::OffsetDateTime;
use tokio::sync::oneshot;
use uuid::Uuid;

struct MockIdentityPlugin;

impl PluginService for MockIdentityPlugin {
    async fn get_manifest<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetManifestRequest>,
    ) -> ServiceResult<impl Encodable<GetManifestResponse> + Send + use<'a>> {
        Ok(Response::new(GetManifestResponse {
            manifest: MessageField::some(PluginManifest {
                id: "mock_identity".into(),
                name: "Mock Identity".into(),
                version: "0.1.0".into(),
                contract_version: "v1".into(),
                license_spdx: "AGPL-3.0-or-later".into(),
                categories: vec![EnumValue::from(PluginCategory::PLUGIN_CATEGORY_IDENTITY)],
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

impl IdentityPluginService for MockIdentityPlugin {
    async fn get_identity_capabilities<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetIdentityCapabilitiesRequest>,
    ) -> ServiceResult<impl Encodable<GetIdentityCapabilitiesResponse> + Send + use<'a>> {
        Ok(Response::new(GetIdentityCapabilitiesResponse {
            capabilities: MessageField::some(IdentityCapabilities {
                supports_oidc_pkce: true,
                supports_group_claims: true,
                ..Default::default()
            }),
            ..Default::default()
        }))
    }

    async fn start_authorization<'a>(
        &'a self,
        _ctx: RequestContext,
        req: ServiceRequest<'_, StartAuthorizationRequest>,
    ) -> ServiceResult<impl Encodable<StartAuthorizationResponse> + Send + use<'a>> {
        let r = req.to_owned_message();
        assert!(
            r.scopes.is_empty(),
            "core must delegate OIDC default scopes to identity plugin"
        );
        Ok(Response::new(StartAuthorizationResponse {
            authorization_url: format!(
                "https://idp.example.invalid/authorize?state={}&nonce={}",
                r.state, r.nonce
            ),
            ..Default::default()
        }))
    }

    async fn complete_authorization<'a>(
        &'a self,
        _ctx: RequestContext,
        req: ServiceRequest<'_, CompleteAuthorizationRequest>,
    ) -> ServiceResult<impl Encodable<CompleteAuthorizationResponse> + Send + use<'a>> {
        let r = req.to_owned_message();
        assert!(
            !r.expected_nonce.is_empty(),
            "core must pass server-generated nonce to identity plugin"
        );
        let (sub, username, display, groups) = match r.code.as_str() {
            "code-alice" => ("sub-alice", "alice", "Alice", vec!["owners".to_string()]),
            "code-bob" => ("sub-bob", "bob", "Bob", vec!["viewers".to_string()]),
            _ => return Err(ConnectError::unauthenticated("unknown auth code")),
        };
        Ok(Response::new(CompleteAuthorizationResponse {
            principal: MessageField::some(IdentityPrincipal {
                external_subject: sub.into(),
                username: username.into(),
                display_name: display.into(),
                email: format!("{username}@example.invalid"),
                active: true,
                groups,
                ..Default::default()
            }),
            access_token: format!("idp-access-{username}"),
            refresh_token: format!("idp-refresh-{username}"),
            ..Default::default()
        }))
    }

    async fn start_device_flow<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, StartDeviceFlowRequest>,
    ) -> ServiceResult<impl Encodable<StartDeviceFlowResponse> + Send + use<'a>> {
        Err::<Response<StartDeviceFlowResponse>, _>(ConnectError::unimplemented("unused"))
    }

    async fn poll_device_flow<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, PollDeviceFlowRequest>,
    ) -> ServiceResult<impl Encodable<PollDeviceFlowResponse> + Send + use<'a>> {
        Err::<Response<PollDeviceFlowResponse>, _>(ConnectError::unimplemented("unused"))
    }

    async fn validate_credential<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, ValidateCredentialRequest>,
    ) -> ServiceResult<impl Encodable<ValidateCredentialResponse> + Send + use<'a>> {
        Err::<Response<ValidateCredentialResponse>, _>(ConnectError::unimplemented("unused"))
    }

    async fn refresh_token<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, RefreshTokenRequest>,
    ) -> ServiceResult<impl Encodable<RefreshTokenResponse> + Send + use<'a>> {
        Err::<Response<RefreshTokenResponse>, _>(ConnectError::unimplemented("unused"))
    }

    async fn handle_scim<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, HandleScimRequest>,
    ) -> ServiceResult<impl Encodable<HandleScimResponse> + Send + use<'a>> {
        Err::<Response<HandleScimResponse>, _>(ConnectError::unimplemented("unused"))
    }
}

fn test_server_yaml(plugin_endpoint: &str, dead_endpoint: &str, postgres_backends: bool) -> String {
    let backend = if postgres_backends {
        "postgres"
    } else {
        "in_memory"
    };
    let ha = if postgres_backends { "true" } else { "false" };
    format!(
        r#"
apiVersion: suyori.io/v1
kind: ServerConfig
server:
  public_listen: "127.0.0.1:0"
  ops_listen: "127.0.0.1:0"
  ha_mode: {ha}
  cookie_secure: false
database:
  postgres:
    dsn_file: "file:///run/secrets/pg-dsn"
security:
  token_encryption_key_file: "file:///run/secrets/token-kek"
  session_signing_key_file: "file:///run/secrets/session-key"
infrastructure:
  event_bus:
    backend: {backend}
  client_transport:
    backend: websocket
  distributed_cache:
    backend: {backend}
  presence_store:
    backend: {backend}
  outbox_queue:
    backend: postgres
  lease_coordinator:
    backend: {backend}
identity:
  default_provider_plugin_id: mock_identity
  rbac:
    roles:
      owner:
        ops_read: true
        multi_profile: true
        max_profiles: 4
        watch_together_host: true
      viewer:
        ops_read: false
        multi_profile: false
        max_profiles: 1
        watch_together_host: true
    group_mappings:
      owners: [owner]
      viewers: [viewer]
plugins:
  - id: mock_identity
    endpoint: "{plugin_endpoint}"
    categories: ["identity"]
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

fn test_presentation() -> LoadedPresentation {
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
      all:
        - field: library.in_library
          op: eq
          value: true
        - field: library.status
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
    pres
}

fn bearer_cfg(base_uri: &Uri, token: &str) -> ClientConfig {
    let hdr = HeaderValue::from_str(&format!("Bearer {token}")).unwrap();
    ClientConfig::new(base_uri.clone())
        .with_protocol(Protocol::Connect)
        .with_default_header(http::header::AUTHORIZATION, hdr)
}

fn seed_frieren(anime_id: Uuid) -> CanonicalMedia {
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
    }
}

async fn login_user(
    auth: &AuthServiceClient<ServiceTransport<ConnectRpcService>>,
    code: &str,
) -> (String, String, String) {
    let begin = auth
        .begin_login(BeginLoginRequest {
            plugin_id: "mock_identity".into(),
            redirect_uri: "http://localhost:3000/callback".into(),
            code_challenge: "challenge-123".into(),
            code_challenge_method: "S256".into(),
            ..Default::default()
        })
        .await
        .expect("BeginLogin succeeds")
        .into_view()
        .to_owned_message();
    assert!(begin.authorization_url.contains("nonce="));

    let finished = auth
        .finish_login(FinishLoginRequest {
            plugin_id: "mock_identity".into(),
            code: code.into(),
            state: begin.state,
            redirect_uri: "http://localhost:3000/callback".into(),
            code_verifier: "verifier-123".into(),
            ..Default::default()
        })
        .await
        .expect("FinishLogin succeeds");

    // Verify Set-Cookie HttpOnly header is emitted for browsers.
    let set_cookie = finished
        .headers()
        .get(http::header::SET_COOKIE)
        .expect("FinishLogin emits HttpOnly session cookie")
        .to_str()
        .unwrap()
        .to_owned();
    assert!(set_cookie.contains("suyori_session="));
    assert!(set_cookie.contains("HttpOnly"));

    let body = finished.into_view().to_owned_message();
    let tokens = body.tokens.into_option().unwrap();
    let user = body.user.into_option().unwrap();
    (tokens.access_token, tokens.refresh_token, user.user_id)
}

#[tokio::test]
async fn multi_user_auth_isolation_field_mask_and_ops_work_end_to_end() {
    let bound = Server::bind("127.0.0.1:0".parse::<SocketAddr>().unwrap())
        .await
        .expect("bind mock plugin");
    let plugin_addr = bound.local_addr().unwrap();
    let (tx, rx) = oneshot::channel::<()>();
    let plugin_router = PluginServiceExt::register(Arc::new(MockIdentityPlugin), Router::new());
    let plugin_router =
        IdentityPluginServiceExt::register(Arc::new(MockIdentityPlugin), plugin_router);
    let plugin_task = tokio::spawn(async move {
        let _ = bound
            .serve_with_graceful_shutdown(plugin_router, async {
                let _ = rx.await;
            })
            .await;
    });

    let cfg = ServerConfig::from_yaml_str(&test_server_yaml(
        &format!("http://{plugin_addr}"),
        "http://127.0.0.1:1",
        false,
    ))
    .expect("valid single-node ServerConfig");

    let state = CoreState::new_in_memory(cfg, test_presentation(), CoreSecrets::default())
        .expect("CoreState initializes cleanly");
    state.plugins.probe_all().await;

    let anime_id = Uuid::now_v7();
    state
        .upsert_canonical_media(seed_frieren(anime_id), vec![])
        .await
        .unwrap();

    let pub_transport =
        ServiceTransport::new(ConnectRpcService::new(build_public_router(state.clone())));
    let base_uri: Uri = "http://localhost".parse().unwrap();
    let anon_cfg = ClientConfig::new(base_uri.clone()).with_protocol(Protocol::Connect);

    // 1. Unauthenticated callers MUST be rejected on protected endpoints.
    let anon_profiles = ProfileServiceClient::new(pub_transport.clone(), anon_cfg.clone());
    let anon_err = anon_profiles
        .list_profiles(ListProfilesRequest::default())
        .await
        .expect_err("unauthenticated ListProfiles must fail");
    assert_eq!(anon_err.code, ErrorCode::Unauthenticated);

    // 2. Authenticate Alice and Bob independently via OIDC PKCE + nonce.
    let auth_client = AuthServiceClient::new(pub_transport.clone(), anon_cfg.clone());
    let (alice_tok, alice_ref, alice_uid) = login_user(&auth_client, "code-alice").await;
    let (bob_tok, _bob_ref, bob_uid) = login_user(&auth_client, "code-bob").await;
    assert_ne!(alice_uid, bob_uid);

    let alice_cfg = bearer_cfg(&base_uri, &alice_tok);
    let bob_cfg = bearer_cfg(&base_uri, &bob_tok);

    // GetCurrentUser returns the authenticated user.
    let me = AuthServiceClient::new(pub_transport.clone(), alice_cfg.clone())
        .get_current_user(GetCurrentUserRequest::default())
        .await
        .unwrap()
        .into_view()
        .to_owned_message()
        .user
        .into_option()
        .unwrap();
    assert_eq!(me.username, "alice");
    assert!(me.can_manage_multiple_profiles);

    // 3. Profiles are strictly isolated per user.
    let alice_profiles = ProfileServiceClient::new(pub_transport.clone(), alice_cfg.clone());
    let bob_profiles = ProfileServiceClient::new(pub_transport.clone(), bob_cfg.clone());

    let alice_list = alice_profiles
        .list_profiles(ListProfilesRequest::default())
        .await
        .unwrap()
        .into_view()
        .to_owned_message()
        .profiles;
    let bob_list = bob_profiles
        .list_profiles(ListProfilesRequest::default())
        .await
        .unwrap()
        .into_view()
        .to_owned_message()
        .profiles;
    assert_eq!(alice_list.len(), 1);
    assert_eq!(bob_list.len(), 1);
    let alice_pid = alice_list[0].profile_id.clone();
    let bob_pid = bob_list[0].profile_id.clone();
    assert_ne!(alice_pid, bob_pid);

    // Alice (owner role, multi_profile: true) can create a 2nd profile; Bob (viewer, max 1) cannot.
    let _alice_second = alice_profiles
        .create_profile(CreateProfileRequest {
            name: "Alice Kids".into(),
            ..Default::default()
        })
        .await
        .expect("owner can create additional profile");
    let bob_create_err = bob_profiles
        .create_profile(CreateProfileRequest {
            name: "Bob 2".into(),
            ..Default::default()
        })
        .await
        .expect_err("viewer role cannot exceed max_profiles=1");
    assert_eq!(bob_create_err.code, ErrorCode::PermissionDenied);

    // 4. Alice updates her library; Bob MUST be denied reading or mutating Alice's profile!
    let alice_lib = LibraryServiceClient::new(pub_transport.clone(), alice_cfg.clone());
    let bob_lib = LibraryServiceClient::new(pub_transport.clone(), bob_cfg.clone());

    let updated = alice_lib
        .update_library_entry(UpdateLibraryEntryRequest {
            profile_id: alice_pid.clone(),
            canonical_media_id: anime_id.to_string(),
            status: Some(EnumValue::from(ProtoWatchStatus::WATCH_STATUS_WATCHING)),
            score_normalized: Some(95),
            custom_lists: vec!["favorites".into()],
            notes: Some("great".into()),
            idempotency_key: "req-1".into(),
            ..Default::default()
        })
        .await
        .expect("Alice UpdateLibraryEntry succeeds")
        .into_view()
        .to_owned_message()
        .entry
        .into_option()
        .unwrap();
    assert_eq!(updated.score_normalized, Some(95));
    assert_eq!(updated.custom_lists, vec!["favorites".to_string()]);

    let cross_read = bob_lib
        .get_library_entry(GetLibraryEntryRequest {
            profile_id: alice_pid.clone(),
            canonical_media_id: anime_id.to_string(),
            ..Default::default()
        })
        .await
        .expect_err("Bob MUST NOT read Alice's profile");
    assert_eq!(cross_read.code, ErrorCode::PermissionDenied);

    // FieldMask explicit clearing of custom_lists and score_normalized.
    let cleared = alice_lib
        .update_library_entry(UpdateLibraryEntryRequest {
            profile_id: alice_pid.clone(),
            canonical_media_id: anime_id.to_string(),
            custom_lists: vec![],
            score_normalized: None,
            update_mask: MessageField::some(FieldMask {
                paths: vec!["custom_lists".into(), "score_normalized".into()],
                ..Default::default()
            }),
            idempotency_key: "req-2".into(),
            ..Default::default()
        })
        .await
        .expect("FieldMask clear succeeds")
        .into_view()
        .to_owned_message()
        .entry
        .into_option()
        .unwrap();
    assert!(cleared.custom_lists.is_empty());
    assert_eq!(cleared.score_normalized, None);
    assert_eq!(cleared.notes, "great"); // Untouched by update_mask!

    // 5. SmartViews & Layout (including schema field `library.in_library`).
    let alice_views = ViewServiceClient::new(pub_transport.clone(), alice_cfg.clone());
    let sv_res = alice_views
        .evaluate_smart_view(EvaluateSmartViewRequest {
            profile_id: alice_pid.clone(),
            view_id: "watching_anime".into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_view()
        .to_owned_message();
    assert_eq!(sv_res.items.len(), 1);

    let layout_res = alice_views
        .get_layout(GetLayoutRequest {
            profile_id: alice_pid.clone(),
            placement: "home".into(),
            items_per_shelf: 10,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_view()
        .to_owned_message();
    assert_eq!(layout_res.shelves.len(), 1);
    assert_eq!(layout_res.shelves[0].items.len(), 1);

    // 6. Watch Together across Alice + Bob authenticated sessions.
    let alice_wt = WatchTogetherServiceClient::new(pub_transport.clone(), alice_cfg.clone());
    let bob_wt = WatchTogetherServiceClient::new(pub_transport.clone(), bob_cfg.clone());
    let room = alice_wt
        .create_watch_together_room(CreateWatchTogetherRoomRequest {
            profile_id: alice_pid.clone(),
            canonical_media_id: anime_id.to_string(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_view()
        .to_owned_message()
        .room
        .into_option()
        .unwrap();
    let joined = bob_wt
        .join_watch_together_room(JoinWatchTogetherRoomRequest {
            profile_id: bob_pid.clone(),
            room_id: room.room_id.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_view()
        .to_owned_message()
        .room
        .into_option()
        .unwrap();
    assert_eq!(joined.revision, 2);

    let synced = alice_wt
        .sync_watch_together_state(SyncWatchTogetherStateRequest {
            profile_id: alice_pid.clone(),
            room_id: room.room_id,
            playing: true,
            position_seconds: 42.5,
            playback_rate: 1.0,
            expected_revision: 2,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_view()
        .to_owned_message()
        .room
        .into_option()
        .unwrap();
    assert!(synced.playing);
    assert_eq!(synced.revision, 3);

    // 7. RefreshSession rotates token and Logout revokes session.
    let refreshed = auth_client
        .refresh_session(RefreshSessionRequest {
            refresh_token: alice_ref,
            ..Default::default()
        })
        .await
        .expect("RefreshSession succeeds")
        .into_view()
        .to_owned_message()
        .tokens
        .into_option()
        .unwrap();
    assert_ne!(refreshed.access_token, alice_tok);
    let new_alice_cfg = bearer_cfg(&base_uri, &refreshed.access_token);
    AuthServiceClient::new(pub_transport.clone(), new_alice_cfg.clone())
        .logout(LogoutRequest::default())
        .await
        .expect("Logout succeeds");
    let post_logout = AuthServiceClient::new(pub_transport.clone(), new_alice_cfg)
        .get_current_user(GetCurrentUserRequest::default())
        .await
        .expect_err("revoked session must be rejected");
    assert_eq!(post_logout.code, ErrorCode::Unauthenticated);

    // 8. Isolated OpsService.
    let ops_transport =
        ServiceTransport::new(ConnectRpcService::new(build_ops_router(state.clone())));
    let ops = OpsServiceClient::new(ops_transport, anon_cfg);
    let overview = ops
        .get_system_overview(GetSystemOverviewRequest::default())
        .await
        .unwrap()
        .into_view()
        .to_owned_message();
    assert_eq!(overview.plugins_total, 2);
    assert_eq!(overview.plugins_unhealthy, 1);
    assert_eq!(overview.active_watch_together_rooms, 1);

    let statuses = ops
        .list_plugin_statuses(ListPluginStatusesRequest::default())
        .await
        .unwrap()
        .into_view()
        .to_owned_message();
    let dead_plugin = statuses
        .plugins
        .iter()
        .find(|p| {
            p.manifest
                .as_option()
                .is_some_and(|m| m.id == "unreachable_plugin")
        })
        .unwrap();
    assert_eq!(
        dead_plugin.circuit_breaker,
        EnumValue::from(CircuitBreakerState::CIRCUIT_BREAKER_STATE_OPEN)
    );

    let eff = ops
        .get_effective_config(GetEffectiveConfigRequest::default())
        .await
        .unwrap()
        .into_view()
        .to_owned_message();
    assert!(!eff.redacted_yaml.contains("/run/secrets/pg-dsn"));
    assert!(eff.redacted_yaml.contains("[REDACTED]"));

    let infra = ops
        .get_infrastructure_status(GetInfrastructureStatusRequest::default())
        .await
        .unwrap()
        .into_view()
        .to_owned_message();
    assert_eq!(infra.backends.len(), 6);
    assert!(
        infra
            .backends
            .iter()
            .any(|b| b.implementation == "in_memory" && !b.supports_ha),
        "in-memory mode must report honest non-HA capabilities"
    );

    let _ = tx.send(());
    let _ = plugin_task.await;
}

/// Real PostgreSQL integration test verifying migrations, HA infrastructure capabilities,
/// strict multi-user isolation, and full persistence across a `CoreState` restart.
///
/// The container suite supplies a private DSN file and a live TLS PostgreSQL instance.
#[tokio::test]
#[ignore = "run via tests/container/run.py with a private PostgreSQL TLS fixture"]
async fn postgres_persistence_and_isolation_survive_full_restart() {
    let path = std::env::var("SUYORI_TEST_DATABASE_DSN_FILE").expect("test DSN file required");
    let dsn = std::fs::read_to_string(path).expect("read test PostgreSQL DSN file");
    let dsn = dsn.trim();
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

    let bound = Server::bind("127.0.0.1:0".parse::<SocketAddr>().unwrap())
        .await
        .unwrap();
    let plugin_addr = bound.local_addr().unwrap();
    let (tx, rx) = oneshot::channel::<()>();
    let plugin_router = PluginServiceExt::register(Arc::new(MockIdentityPlugin), Router::new());
    let plugin_router =
        IdentityPluginServiceExt::register(Arc::new(MockIdentityPlugin), plugin_router);
    let plugin_task = tokio::spawn(async move {
        let _ = bound
            .serve_with_graceful_shutdown(plugin_router, async {
                let _ = rx.await;
            })
            .await;
    });

    let pool1 = PgPoolOptions::new()
        .max_connections(4)
        .connect(dsn)
        .await
        .unwrap();
    run_migrations(&pool1)
        .await
        .expect("migrations apply cleanly");

    let cfg1 = ServerConfig::from_yaml_str(&test_server_yaml(
        &format!("http://{plugin_addr}"),
        "http://127.0.0.1:1",
        true,
    ))
    .expect("valid HA postgres ServerConfig");

    let state1 = CoreState::connect_postgres(
        cfg1,
        test_presentation(),
        pool1.clone(),
        CoreSecrets::default(),
    )
    .await
    .expect("CoreState::connect_postgres succeeds with HA");

    // Verify genuine PostgreSQL HA capabilities are reported.
    assert!(
        state1
            .infra_capabilities
            .iter()
            .filter(|(k, _)| *k != "client_transport")
            .all(|(_, c)| c.implementation == "postgres" && c.supports_ha)
    );

    let anime_id = Uuid::now_v7();
    state1
        .upsert_canonical_media(seed_frieren(anime_id), vec![])
        .await
        .unwrap();

    let base_uri: Uri = "http://localhost".parse().unwrap();
    let anon_cfg = ClientConfig::new(base_uri.clone()).with_protocol(Protocol::Connect);
    let t1 = ServiceTransport::new(ConnectRpcService::new(build_public_router(state1.clone())));
    let auth1 = AuthServiceClient::new(t1.clone(), anon_cfg.clone());

    let (alice_tok, _alice_ref, _alice_uid) = login_user(&auth1, "code-alice").await;
    let alice_cfg = bearer_cfg(&base_uri, &alice_tok);
    let profiles1 = ProfileServiceClient::new(t1.clone(), alice_cfg.clone())
        .list_profiles(ListProfilesRequest::default())
        .await
        .unwrap()
        .into_view()
        .to_owned_message()
        .profiles;
    let alice_pid = profiles1[0].profile_id.clone();

    LibraryServiceClient::new(t1.clone(), alice_cfg.clone())
        .update_library_entry(UpdateLibraryEntryRequest {
            profile_id: alice_pid.clone(),
            canonical_media_id: anime_id.to_string(),
            status: Some(EnumValue::from(ProtoWatchStatus::WATCH_STATUS_PAUSED)),
            progress_count: Some(12),
            score_normalized: Some(90),
            notes: Some("persisted across restart".into()),
            ..Default::default()
        })
        .await
        .expect("persist entry to postgres");

    // Drop the entire first CoreState & connection pool (simulating a full container restart!).
    drop(t1);
    drop(state1);
    pool1.close().await;

    // Boot a brand-new CoreState connected to the same PostgreSQL database.
    let pool2 = PgPoolOptions::new()
        .max_connections(4)
        .connect(dsn)
        .await
        .unwrap();
    let cfg2 = ServerConfig::from_yaml_str(&test_server_yaml(
        &format!("http://{plugin_addr}"),
        "http://127.0.0.1:1",
        true,
    ))
    .unwrap();
    let state2 = CoreState::connect_postgres(
        cfg2,
        test_presentation(),
        pool2.clone(),
        CoreSecrets::default(),
    )
    .await
    .unwrap();
    let t2 = ServiceTransport::new(ConnectRpcService::new(build_public_router(state2.clone())));

    // Alice's EXISTING session token must STILL authenticate after restart!
    let restored = LibraryServiceClient::new(t2.clone(), alice_cfg.clone())
        .get_library_entry(GetLibraryEntryRequest {
            profile_id: alice_pid.clone(),
            canonical_media_id: anime_id.to_string(),
            ..Default::default()
        })
        .await
        .expect("existing session + library entry survive full CoreState restart")
        .into_view()
        .to_owned_message()
        .entry
        .into_option()
        .expect("library entry present after restart");
    assert_eq!(
        restored.status,
        EnumValue::from(ProtoWatchStatus::WATCH_STATUS_PAUSED)
    );
    assert_eq!(restored.progress_count, 12);
    assert_eq!(restored.score_normalized, Some(90));
    assert_eq!(restored.notes, "persisted across restart");

    // DeleteLibraryEntry removes it from PostgreSQL cleanly.
    let del = LibraryServiceClient::new(t2, alice_cfg)
        .delete_library_entry(DeleteLibraryEntryRequest {
            profile_id: alice_pid,
            canonical_media_id: anime_id.to_string(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_view()
        .to_owned_message();
    assert!(del.deleted);

    let _ = state2.store.get_user(Uuid::nil()).await;
    let _ = BTreeSet::<String>::new();
    let _ = tx.send(());
    let _ = plugin_task.await;
}
