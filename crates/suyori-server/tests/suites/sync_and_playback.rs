use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use http::{HeaderValue, Uri};
use suyori_config::{EffectiveConfig, ServerConfig};
use suyori_contracts::buffa::{EnumValue, MessageField};
use suyori_contracts::buffa_types::google::protobuf::Timestamp;
use suyori_contracts::connectrpc::client::{ClientConfig, ServiceTransport};
use suyori_contracts::connectrpc::{
    ConnectError, ConnectRpcService, Encodable, ErrorCode, Protocol, RequestContext, Response,
    Router, Server, ServiceRequest, ServiceResult,
};
use suyori_contracts::suyori::api::v1::{
    AuthServiceClient, BeginLoginRequest, FinishLoginRequest, LibraryServiceClient,
    ListProfilesRequest, PlaybackServiceClient, ProfileServiceClient, ResolvePlaybackRequest,
    TriggerLibrarySyncRequest,
};
use suyori_contracts::suyori::common::v1::{
    AnimeFormat as ProtoAnimeFormat, Artwork as ProtoArtwork, ClientCapabilities,
    DeliveryMode as ProtoDeliveryMode, ExternalId, HdrProfile, HealthState, LocalizedText,
    MediaDomain as ProtoMediaDomain, ReleaseStatus as ProtoReleaseStatus,
    WatchStatus as ProtoWatchStatus,
};
use suyori_contracts::suyori::ops::v1::{ListPlaybackTracesRequest, OpsServiceClient};
use suyori_contracts::suyori::plugin::v1::{
    AvailabilityState, BatchGetMediaMetadataRequest, BatchGetMediaMetadataResponse,
    CandidateAvailability, CheckAvailabilityRequest, CheckAvailabilityResponse,
    CompleteAuthorizationRequest, CompleteAuthorizationResponse, DeleteRemoteEntriesRequest,
    DeleteRemoteEntriesResponse, ExchangeTrackerOAuthRequest, ExchangeTrackerOAuthResponse,
    FetchReleasePayloadRequest, FetchReleasePayloadResponse, GetActivityWatermarkRequest,
    GetActivityWatermarkResponse, GetEpisodesMetadataRequest, GetEpisodesMetadataResponse,
    GetIdentityCapabilitiesRequest, GetIdentityCapabilitiesResponse, GetIndexerCapabilitiesRequest,
    GetIndexerCapabilitiesResponse, GetLibraryCapabilitiesRequest, GetLibraryCapabilitiesResponse,
    GetManifestRequest, GetManifestResponse, GetMediaMetadataRequest, GetMediaMetadataResponse,
    GetMetadataCapabilitiesRequest, GetMetadataCapabilitiesResponse, GetRateLimitStatusRequest,
    GetRateLimitStatusResponse, GetSourceCapabilitiesRequest, GetSourceCapabilitiesResponse,
    HandleScimRequest, HandleScimResponse, HealthCheckRequest, HealthCheckResponse,
    IdentityCapabilities, IdentityPluginService, IdentityPluginServiceExt, IdentityPrincipal,
    IndexerPluginService, IndexerPluginServiceExt, LibraryCapabilities, LibraryPluginService,
    LibraryPluginServiceExt, ListRemoteDeltaRequest, ListRemoteDeltaResponse,
    ListRemoteEntriesRequest, ListRemoteEntriesResponse, MediaMetadata, MediaStreamDescriptor,
    MetadataCapabilities, MetadataPluginService, MetadataPluginServiceExt, PluginCategory,
    PluginManifest, PluginService, PluginServiceExt, PollDeviceFlowRequest, PollDeviceFlowResponse,
    PrewarmCandidateRequest, PrewarmCandidateResponse, RefreshTokenRequest, RefreshTokenResponse,
    RefreshTrackerOAuthRequest, RefreshTrackerOAuthResponse, ReleaseCandidate, ReleaseProtocol,
    ReleaseSourceSessionRequest, ReleaseSourceSessionResponse, RemoteLibraryEntry,
    ResolveStreamRequest, ResolveStreamResponse, SearchByIdsRequest, SearchByIdsResponse,
    SearchMediaMetadataRequest, SearchMediaMetadataResponse, SourcePluginService,
    SourcePluginServiceExt, StartAuthorizationRequest, StartAuthorizationResponse,
    StartDeviceFlowRequest, StartDeviceFlowResponse, StartTrackerOAuthRequest,
    StartTrackerOAuthResponse, UpsertRemoteEntriesRequest, UpsertRemoteEntriesResponse,
    ValidateConfigRequest, ValidateConfigResponse, ValidateCredentialRequest,
    ValidateCredentialResponse,
};
use suyori_domain::media::{AnimeFormat, CanonicalMedia, EpisodeKind, MediaDomain, ReleaseStatus};
use suyori_server::api::sync_runtime::resolve_or_ingest_media_batch;
use suyori_server::state::LoadedPresentation;
use suyori_server::store::{StoredTrackerLink, TrackerTokenSecret};
use suyori_server::{CoreSecrets, CoreState, build_ops_router, build_public_router};
use time::OffsetDateTime;
use tokio::sync::{Mutex, oneshot};
use uuid::Uuid;

fn build_test_config(plugins_yaml: &str, trackers_yaml: &str) -> EffectiveConfig {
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
library_sync:
  trackers:
{trackers_yaml}
plugins:
{plugins_yaml}
"#
    );
    ServerConfig::from_yaml_str(&yaml).expect("valid test ServerConfig")
}

async fn login_owner(
    transport: &ServiceTransport<ConnectRpcService>,
    base_uri: &Uri,
) -> (ClientConfig, Uuid) {
    let anon_cfg = ClientConfig::new(base_uri.clone()).with_protocol(Protocol::Connect);
    let auth = AuthServiceClient::new(transport.clone(), anon_cfg);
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
    let finished = auth
        .finish_login(FinishLoginRequest {
            plugin_id: "mock_identity".into(),
            code: "code-owner".into(),
            state: begin.state,
            redirect_uri: "http://localhost:3000/callback".into(),
            code_verifier: "verifier-123".into(),
            ..Default::default()
        })
        .await
        .expect("FinishLogin succeeds")
        .into_view()
        .to_owned_message();
    let token = finished.tokens.into_option().unwrap().access_token;
    let hdr = HeaderValue::from_str(&format!("Bearer {token}")).unwrap();
    let authed_cfg = ClientConfig::new(base_uri.clone())
        .with_protocol(Protocol::Connect)
        .with_default_header(http::header::AUTHORIZATION, hdr);
    let profiles = ProfileServiceClient::new(transport.clone(), authed_cfg.clone())
        .list_profiles(ListProfilesRequest::default())
        .await
        .expect("ListProfiles succeeds")
        .into_view()
        .to_owned_message()
        .profiles;
    let profile_id = Uuid::parse_str(&profiles[0].profile_id).unwrap();
    (authed_cfg, profile_id)
}

async fn spawn_router(
    router: Router,
) -> (SocketAddr, oneshot::Sender<()>, tokio::task::JoinHandle<()>) {
    let bound = Server::bind("127.0.0.1:0".parse::<SocketAddr>().unwrap())
        .await
        .expect("bind mock plugin server");
    let addr = bound.local_addr().unwrap();
    let (tx, rx) = oneshot::channel::<()>();
    let handle = tokio::spawn(async move {
        let _ = bound
            .serve_with_graceful_shutdown(router, async {
                let _ = rx.await;
            })
            .await;
    });
    (addr, tx, handle)
}

#[path = "sync_and_playback/identity.rs"]
mod identity;
use identity::*;

#[path = "sync_and_playback/providers.rs"]
mod providers;
use providers::*;

#[path = "sync_and_playback/sources.rs"]
mod sources;
use sources::*;

#[path = "sync_and_playback/sync_cases.rs"]
mod sync_cases;

#[path = "sync_and_playback/ingest_cases.rs"]
mod ingest_cases;

#[path = "sync_and_playback/playback_cases.rs"]
mod playback_cases;

#[path = "sync_and_playback/relay_cases.rs"]
mod relay_cases;

#[path = "sync_and_playback/transform_cases.rs"]
mod transform_cases;

#[path = "sync_and_playback/tier6_deferral_cases.rs"]
mod tier6_deferral_cases;

#[path = "sync_and_playback/hls_preemption_breaker_cases.rs"]
mod hls_preemption_breaker_cases;

#[path = "sync_and_playback/m20_startup_and_scrobbling_cases.rs"]
mod m20_startup_and_scrobbling_cases;

#[path = "sync_and_playback/m21_discovery_singleflight_cases.rs"]
mod m21_discovery_singleflight_cases;

#[path = "sync_and_playback/m23_strict_release_matching_cases.rs"]
mod m23_strict_release_matching_cases;
