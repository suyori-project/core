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

#[path = "integration/accounts.rs"]
mod accounts;
#[path = "integration/identity.rs"]
mod identity;
#[path = "integration/persistence.rs"]
mod persistence;
#[path = "integration/playback_deferral.rs"]
mod playback_deferral;
#[path = "integration/synthetic_providers.rs"]
mod synthetic_providers;
use identity::MockIdentityPlugin;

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

fn bearer_cfg(
    base_uri: &Uri,
    token: &str,
) -> Result<ClientConfig, http::header::InvalidHeaderValue> {
    let hdr = HeaderValue::from_str(&format!("Bearer {token}"))?;
    Ok(ClientConfig::new(base_uri.clone())
        .with_protocol(Protocol::Connect)
        .with_default_header(http::header::AUTHORIZATION, hdr))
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
        backdrop_url: None,
        next_airing_episode: None,
        next_airing_at: None,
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
) -> Result<(String, String, String), Box<dyn std::error::Error + Send + Sync>> {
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
        .to_str()?
        .to_owned();
    assert!(set_cookie.contains("suyori_session="));
    assert!(set_cookie.contains("HttpOnly"));

    let body = finished.into_view().to_owned_message();
    let tokens = body.tokens.into_option().ok_or("missing login response")?;
    let user = body.user.into_option().ok_or("missing login response")?;
    Ok((tokens.access_token, tokens.refresh_token, user.user_id))
}
