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

struct MockAuthPlugin;

impl PluginService for MockAuthPlugin {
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

impl IdentityPluginService for MockAuthPlugin {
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
        _req: ServiceRequest<'_, CompleteAuthorizationRequest>,
    ) -> ServiceResult<impl Encodable<CompleteAuthorizationResponse> + Send + use<'a>> {
        Ok(Response::new(CompleteAuthorizationResponse {
            principal: MessageField::some(IdentityPrincipal {
                external_subject: "sub-owner".into(),
                username: "owner".into(),
                display_name: "Owner".into(),
                email: "owner@example.invalid".into(),
                active: true,
                groups: vec!["owners".into()],
                ..Default::default()
            }),
            access_token: "idp-access-owner".into(),
            refresh_token: "idp-refresh-owner".into(),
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

struct MockLibraryPlugin {
    entries: Vec<RemoteLibraryEntry>,
}

impl LibraryPluginService for MockLibraryPlugin {
    async fn get_library_capabilities<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetLibraryCapabilitiesRequest>,
    ) -> ServiceResult<impl Encodable<GetLibraryCapabilitiesResponse> + Send + use<'a>> {
        Ok(Response::new(GetLibraryCapabilitiesResponse {
            capabilities: MessageField::some(LibraryCapabilities {
                supported_domains: vec![EnumValue::from(ProtoMediaDomain::MEDIA_DOMAIN_ANIME)],
                supported_statuses: vec![
                    EnumValue::from(ProtoWatchStatus::WATCH_STATUS_WATCHING),
                    EnumValue::from(ProtoWatchStatus::WATCH_STATUS_COMPLETED),
                ],
                supports_pull: true,
                supports_push: false,
                ..Default::default()
            }),
            ..Default::default()
        }))
    }

    async fn get_activity_watermark<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetActivityWatermarkRequest>,
    ) -> ServiceResult<impl Encodable<GetActivityWatermarkResponse> + Send + use<'a>> {
        Err::<Response<GetActivityWatermarkResponse>, _>(ConnectError::unimplemented("unused"))
    }

    async fn list_remote_entries<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, ListRemoteEntriesRequest>,
    ) -> ServiceResult<impl Encodable<ListRemoteEntriesResponse> + Send + use<'a>> {
        Err::<Response<ListRemoteEntriesResponse>, _>(ConnectError::unimplemented("unused"))
    }

    async fn list_remote_delta<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, ListRemoteDeltaRequest>,
    ) -> ServiceResult<impl Encodable<ListRemoteDeltaResponse> + Send + use<'a>> {
        Ok(Response::new(ListRemoteDeltaResponse {
            upserted: self.entries.clone(),
            is_full_snapshot: true,
            next_cursor: "cursor-v1".into(),
            ..Default::default()
        }))
    }

    async fn upsert_remote_entries<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, UpsertRemoteEntriesRequest>,
    ) -> ServiceResult<impl Encodable<UpsertRemoteEntriesResponse> + Send + use<'a>> {
        Ok(Response::new(UpsertRemoteEntriesResponse::default()))
    }

    async fn delete_remote_entries<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, DeleteRemoteEntriesRequest>,
    ) -> ServiceResult<impl Encodable<DeleteRemoteEntriesResponse> + Send + use<'a>> {
        Ok(Response::new(DeleteRemoteEntriesResponse::default()))
    }

    async fn start_tracker_o_auth<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, StartTrackerOAuthRequest>,
    ) -> ServiceResult<impl Encodable<StartTrackerOAuthResponse> + Send + use<'a>> {
        Err::<Response<StartTrackerOAuthResponse>, _>(ConnectError::unimplemented("unused"))
    }

    async fn exchange_tracker_o_auth<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, ExchangeTrackerOAuthRequest>,
    ) -> ServiceResult<impl Encodable<ExchangeTrackerOAuthResponse> + Send + use<'a>> {
        Err::<Response<ExchangeTrackerOAuthResponse>, _>(ConnectError::unimplemented("unused"))
    }

    async fn refresh_tracker_o_auth<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, RefreshTrackerOAuthRequest>,
    ) -> ServiceResult<impl Encodable<RefreshTrackerOAuthResponse> + Send + use<'a>> {
        Err::<Response<RefreshTrackerOAuthResponse>, _>(ConnectError::unimplemented("unused"))
    }
}

struct MockMetadataPlugin {
    fail_batch_with_rate_limit: AtomicBool,
    batch_unimplemented: bool,
    batch_calls: AtomicUsize,
    single_calls: AtomicUsize,
    episode_calls: AtomicUsize,
    catalog: Vec<(String, String, u32)>, // (ext_value, title, total_episodes)
}

impl MockMetadataPlugin {
    fn build_item(&self, value: &str) -> Option<MediaMetadata> {
        let (_, title, total_eps) = self.catalog.iter().find(|(v, _, _)| v == value)?;
        Some(MediaMetadata {
            domain: EnumValue::from(ProtoMediaDomain::MEDIA_DOMAIN_ANIME),
            external_ids: vec![ExternalId {
                provider: "anilist".into(),
                domain: EnumValue::from(ProtoMediaDomain::MEDIA_DOMAIN_ANIME),
                value: value.to_owned(),
                confidence: 1.0,
                ..Default::default()
            }],
            anime_format: EnumValue::from(ProtoAnimeFormat::ANIME_FORMAT_TV),
            release_status: EnumValue::from(ProtoReleaseStatus::RELEASE_STATUS_FINISHED),
            titles: vec![LocalizedText {
                language: "en".into(),
                value: title.clone(),
                ..Default::default()
            }],
            synopses: vec![LocalizedText {
                language: "en".into(),
                value: format!("Synopsis for {title}"),
                ..Default::default()
            }],
            total_episodes: Some(*total_eps),
            runtime_seconds: Some(1440),
            artwork: vec![ProtoArtwork {
                kind: "poster".into(),
                url: format!("https://img.example.invalid/{value}.jpg"),
                language: "en".into(),
                width: Some(460),
                height: Some(650),
                ..Default::default()
            }],
            ..Default::default()
        })
    }
}

impl MetadataPluginService for MockMetadataPlugin {
    async fn get_metadata_capabilities<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetMetadataCapabilitiesRequest>,
    ) -> ServiceResult<impl Encodable<GetMetadataCapabilitiesResponse> + Send + use<'a>> {
        Ok(Response::new(GetMetadataCapabilitiesResponse {
            capabilities: MessageField::some(MetadataCapabilities {
                supported_domains: vec![EnumValue::from(ProtoMediaDomain::MEDIA_DOMAIN_ANIME)],
                supported_id_providers: vec!["anilist".into()],
                supports_episodes: true,
                max_batch_size: 50,
                ..Default::default()
            }),
            ..Default::default()
        }))
    }

    async fn get_media_metadata<'a>(
        &'a self,
        _ctx: RequestContext,
        req: ServiceRequest<'_, GetMediaMetadataRequest>,
    ) -> ServiceResult<impl Encodable<GetMediaMetadataResponse> + Send + use<'a>> {
        self.single_calls.fetch_add(1, Ordering::SeqCst);
        let r = req.to_owned_message();
        let ext = r
            .external_id
            .into_option()
            .ok_or_else(|| ConnectError::invalid_argument("missing external_id"))?;
        let meta = self
            .build_item(&ext.value)
            .ok_or_else(|| ConnectError::not_found("not found"))?;
        Ok(Response::new(GetMediaMetadataResponse {
            metadata: MessageField::some(meta),
            ..Default::default()
        }))
    }

    async fn batch_get_media_metadata<'a>(
        &'a self,
        _ctx: RequestContext,
        req: ServiceRequest<'_, BatchGetMediaMetadataRequest>,
    ) -> ServiceResult<impl Encodable<BatchGetMediaMetadataResponse> + Send + use<'a>> {
        self.batch_calls.fetch_add(1, Ordering::SeqCst);
        if self.batch_unimplemented {
            return Err(ConnectError::unimplemented(
                "BatchGetMediaMetadata is not implemented by this plugin",
            ));
        }
        if self.fail_batch_with_rate_limit.load(Ordering::SeqCst) {
            return Err(ConnectError::resource_exhausted("upstream rate limited"));
        }
        let r = req.to_owned_message();
        let items: Vec<MediaMetadata> = r
            .external_ids
            .iter()
            .filter_map(|e| self.build_item(&e.value))
            .collect();
        Ok(Response::new(BatchGetMediaMetadataResponse {
            items,
            ..Default::default()
        }))
    }

    async fn get_episodes_metadata<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetEpisodesMetadataRequest>,
    ) -> ServiceResult<impl Encodable<GetEpisodesMetadataResponse> + Send + use<'a>> {
        self.episode_calls.fetch_add(1, Ordering::SeqCst);
        Ok(Response::new(GetEpisodesMetadataResponse::default()))
    }

    async fn search_media_metadata<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, SearchMediaMetadataRequest>,
    ) -> ServiceResult<impl Encodable<SearchMediaMetadataResponse> + Send + use<'a>> {
        Ok(Response::new(SearchMediaMetadataResponse::default()))
    }
}

struct MockIndexerPlugin {
    candidates: Vec<ReleaseCandidate>,
}

impl IndexerPluginService for MockIndexerPlugin {
    async fn get_indexer_capabilities<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetIndexerCapabilitiesRequest>,
    ) -> ServiceResult<impl Encodable<GetIndexerCapabilitiesResponse> + Send + use<'a>> {
        Ok(Response::new(GetIndexerCapabilitiesResponse::default()))
    }

    async fn search_by_ids<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, SearchByIdsRequest>,
    ) -> ServiceResult<impl Encodable<SearchByIdsResponse> + Send + use<'a>> {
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
        Err::<Response<FetchReleasePayloadResponse>, _>(ConnectError::unimplemented("unused"))
    }
}

struct MockSourcePlugin {
    resolved_candidates: Mutex<Vec<String>>,
    released_sessions: Mutex<Vec<String>>,
    stream_container_override: Option<String>,
}

impl SourcePluginService for MockSourcePlugin {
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
        let r = req.to_owned_message();
        let items = r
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
        Err::<Response<PrewarmCandidateResponse>, _>(ConnectError::unimplemented(
            "prewarm not supported",
        ))
    }

    async fn resolve_stream<'a>(
        &'a self,
        _ctx: RequestContext,
        req: ServiceRequest<'_, ResolveStreamRequest>,
    ) -> ServiceResult<impl Encodable<ResolveStreamResponse> + Send + use<'a>> {
        let r = req.to_owned_message();
        let cand = r
            .candidate
            .into_option()
            .ok_or_else(|| ConnectError::invalid_argument("missing candidate"))?;
        self.resolved_candidates
            .lock()
            .await
            .push(cand.candidate_id.clone());

        let container = self.stream_container_override.clone().unwrap_or_else(|| {
            if cand.title.to_ascii_lowercase().contains(".mp4") {
                "mp4".into()
            } else {
                "mkv".into()
            }
        });
        let session_id = format!("src-sess-{}", cand.candidate_id);

        Ok(Response::new(ResolveStreamResponse {
            stream: MessageField::some(MediaStreamDescriptor {
                session_id,
                delivery_mode: EnumValue::from(ProtoDeliveryMode::DELIVERY_MODE_DIRECT_REDIRECT),
                stream_url: format!(
                    "https://cdn.example.invalid/secret-token/{}.{}",
                    cand.candidate_id, container
                ),
                container,
                video_codec: "h264".into(),
                audio_codec: "aac".into(),
                hdr_profile: EnumValue::from(HdrProfile::HDR_PROFILE_SDR),
                width: 1280,
                height: 720,
                size_bytes: cand.size_bytes,
                supports_byte_range: true,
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
        let r = req.to_owned_message();
        self.released_sessions.lock().await.push(r.session_id);
        Ok(Response::new(ReleaseSourceSessionResponse::default()))
    }
}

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

#[tokio::test]
async fn sync_batches_metadata_heals_placeholders_and_synthesizes_episodes() {
    let remote_entries = vec![
        ("101", "ep-101", 4),
        ("102", "ep-102", 12),
        ("103", "ep-103", 1),
    ]
    .into_iter()
    .map(|(val, rem_id, prog)| RemoteLibraryEntry {
        external_id: MessageField::some(ExternalId {
            provider: "anilist".into(),
            domain: EnumValue::from(ProtoMediaDomain::MEDIA_DOMAIN_ANIME),
            value: val.into(),
            confidence: 1.0,
            ..Default::default()
        }),
        status: EnumValue::from(ProtoWatchStatus::WATCH_STATUS_WATCHING),
        progress_count: prog,
        remote_entry_id: rem_id.into(),
        ..Default::default()
    })
    .collect();

    let mock_meta = Arc::new(MockMetadataPlugin {
        fail_batch_with_rate_limit: AtomicBool::new(true),
        batch_unimplemented: false,
        batch_calls: AtomicUsize::new(0),
        single_calls: AtomicUsize::new(0),
        episode_calls: AtomicUsize::new(0),
        catalog: vec![
            ("101".into(), "Frieren: Beyond Journey's End".into(), 28),
            ("102".into(), "Dungeon Meshi".into(), 24),
            ("103".into(), "Mushishi".into(), 26),
        ],
    });
    let mock_lib = Arc::new(MockLibraryPlugin {
        entries: remote_entries,
    });

    let router = PluginServiceExt::register(Arc::new(MockAuthPlugin), Router::new());
    let router = IdentityPluginServiceExt::register(Arc::new(MockAuthPlugin), router);
    let router = LibraryPluginServiceExt::register(mock_lib, router);
    let router = MetadataPluginServiceExt::register(mock_meta.clone(), router);
    let (addr, tx, task) = spawn_router(router).await;

    let plugins_yaml = format!(
        r#"  - id: mock_identity
    endpoint: "http://{addr}"
    categories: ["identity"]
    timeout_ms: 2000
    max_concurrency: 4
    circuit_breaker:
      failure_threshold: 5
      cooldown_seconds: 60
  - id: library_mock
    endpoint: "http://{addr}"
    categories: ["library"]
    timeout_ms: 2000
    max_concurrency: 4
    circuit_breaker:
      failure_threshold: 5
      cooldown_seconds: 60
  - id: metadata_mock
    endpoint: "http://{addr}"
    categories: ["metadata"]
    timeout_ms: 2000
    max_concurrency: 4
    circuit_breaker:
      failure_threshold: 5
      cooldown_seconds: 60"#
    );
    let trackers_yaml = r#"    - plugin_id: library_mock
      domains: ["anime"]
      sync_role: pull_only"#;

    let cfg = build_test_config(&plugins_yaml, trackers_yaml);
    let state =
        CoreState::new_in_memory(cfg, LoadedPresentation::default(), CoreSecrets::default())
            .expect("CoreState initializes");
    let transport =
        ServiceTransport::new(ConnectRpcService::new(build_public_router(state.clone())));
    let base_uri: Uri = "http://localhost".parse().unwrap();
    let (owner_cfg, profile_id) = login_owner(&transport, &base_uri).await;

    // Link mock tracker with AEAD-encrypted token.
    let aad = format!("tracker:{profile_id}:library_mock");
    let raw_secret = serde_json::to_vec(&TrackerTokenSecret {
        access_token: "tracker-access".into(),
        refresh_token: None,
        expires_at_unix: None,
    })
    .unwrap();
    let (ct, nonce) = state
        .secrets
        .cipher
        .encrypt(&raw_secret, aad.as_bytes())
        .unwrap();
    state
        .store
        .upsert_tracker_link(StoredTrackerLink {
            profile_id,
            plugin_id: "library_mock".into(),
            account_handle: "owner".into(),
            encrypted_tokens_aead: ct,
            aead_nonce: nonce,
            declaratively_managed: false,
            last_watermark: None,
            last_synced_at: None,
        })
        .await
        .unwrap();

    let lib_client = LibraryServiceClient::new(transport.clone(), owner_cfg);

    // 1. First sync while metadata plugin is rate-limited: imports all 3 entries as placeholders.
    let first_sync = lib_client
        .trigger_library_sync(TriggerLibrarySyncRequest {
            profile_id: profile_id.to_string(),
            pull_remote: true,
            push_local: false,
            ..Default::default()
        })
        .await
        .expect("first TriggerLibrarySync succeeds with placeholder fallback")
        .into_view()
        .to_owned_message();
    assert_eq!(first_sync.imported_entries, 3);
    assert_eq!(mock_meta.batch_calls.load(Ordering::SeqCst), 1);
    assert_eq!(mock_meta.single_calls.load(Ordering::SeqCst), 0);
    assert_eq!(mock_meta.episode_calls.load(Ordering::SeqCst), 0);

    let id_101 = state
        .store
        .find_media_by_external_id("anilist", MediaDomain::Anime, "101")
        .await
        .unwrap()
        .expect("placeholder 101 stored");
    let placeholder_101 = state.store.get_media(id_101).await.unwrap().unwrap();
    assert_eq!(placeholder_101.primary_title, "anilist:101");
    assert!(placeholder_101.artwork.is_empty());
    assert!(placeholder_101.synopses.is_empty());

    // 2. Metadata plugin recovers; second sync heals all 3 placeholders in ONE BatchGetMediaMetadata RPC.
    mock_meta
        .fail_batch_with_rate_limit
        .store(false, Ordering::SeqCst);
    lib_client
        .trigger_library_sync(TriggerLibrarySyncRequest {
            profile_id: profile_id.to_string(),
            pull_remote: true,
            push_local: false,
            ..Default::default()
        })
        .await
        .expect("second TriggerLibrarySync heals placeholders");

    assert_eq!(mock_meta.batch_calls.load(Ordering::SeqCst), 2);
    assert_eq!(mock_meta.single_calls.load(Ordering::SeqCst), 0);
    assert_eq!(mock_meta.episode_calls.load(Ordering::SeqCst), 0);

    let healed_id_101 = state
        .store
        .find_media_by_external_id("anilist", MediaDomain::Anime, "101")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        healed_id_101, id_101,
        "placeholder healing must preserve existing canonical_id"
    );
    let healed_101 = state.store.get_media(id_101).await.unwrap().unwrap();
    assert_eq!(healed_101.primary_title, "Frieren: Beyond Journey's End");
    assert_eq!(healed_101.artwork.len(), 1);
    assert_eq!(healed_101.synopses.len(), 1);

    let eps_101 = state.store.list_episodes(id_101).await.unwrap();
    assert_eq!(eps_101.len(), 28);
    assert_eq!(eps_101[0].kind, EpisodeKind::Regular);
    assert_eq!(eps_101[0].season_number, Some(1));
    assert_eq!(eps_101[0].episode_number, 1);
    assert_eq!(eps_101[0].absolute_number, Some(1));
    assert_eq!(eps_101[27].episode_number, 28);
    assert_eq!(eps_101[27].absolute_number, Some(28));

    // 3. Third sync skips all 3 healed titles completely (zero additional metadata calls).
    lib_client
        .trigger_library_sync(TriggerLibrarySyncRequest {
            profile_id: profile_id.to_string(),
            pull_remote: true,
            push_local: false,
            ..Default::default()
        })
        .await
        .expect("third TriggerLibrarySync succeeds");
    assert_eq!(mock_meta.batch_calls.load(Ordering::SeqCst), 2);
    assert_eq!(mock_meta.single_calls.load(Ordering::SeqCst), 0);
    assert_eq!(mock_meta.episode_calls.load(Ordering::SeqCst), 0);

    let _ = tx.send(());
    let _ = task.await;
}

#[tokio::test]
async fn batch_ingest_falls_back_to_get_media_metadata_when_batch_is_unimplemented() {
    let mock_meta = Arc::new(MockMetadataPlugin {
        fail_batch_with_rate_limit: AtomicBool::new(false),
        batch_unimplemented: true,
        batch_calls: AtomicUsize::new(0),
        single_calls: AtomicUsize::new(0),
        episode_calls: AtomicUsize::new(0),
        catalog: vec![
            ("201".into(), "Bocchi the Rock!".into(), 12),
            ("202".into(), "Ping Pong the Animation".into(), 11),
        ],
    });

    let router = MetadataPluginServiceExt::register(mock_meta.clone(), Router::new());
    let (addr, tx, task) = spawn_router(router).await;

    let plugins_yaml = format!(
        r#"  - id: mock_identity
    endpoint: "http://{addr}"
    categories: ["identity"]
    timeout_ms: 2000
    max_concurrency: 4
    circuit_breaker:
      failure_threshold: 1
      cooldown_seconds: 60
  - id: metadata_unimpl
    endpoint: "http://{addr}"
    categories: ["metadata"]
    timeout_ms: 2000
    max_concurrency: 4
    circuit_breaker:
      failure_threshold: 1
      cooldown_seconds: 60"#
    );
    let cfg = build_test_config(&plugins_yaml, "    []");
    let state =
        CoreState::new_in_memory(cfg, LoadedPresentation::default(), CoreSecrets::default())
            .expect("CoreState initializes");

    let ext_ids = vec![
        ExternalId {
            provider: "anilist".into(),
            domain: EnumValue::from(ProtoMediaDomain::MEDIA_DOMAIN_ANIME),
            value: "201".into(),
            confidence: 1.0,
            ..Default::default()
        },
        ExternalId {
            provider: "anilist".into(),
            domain: EnumValue::from(ProtoMediaDomain::MEDIA_DOMAIN_ANIME),
            value: "202".into(),
            confidence: 1.0,
            ..Default::default()
        },
    ];

    let resolved = resolve_or_ingest_media_batch(&state, MediaDomain::Anime, &ext_ids)
        .await
        .expect("batch ingest with unimplemented fallback succeeds");

    assert_eq!(resolved.len(), 2);
    assert_eq!(mock_meta.batch_calls.load(Ordering::SeqCst), 1);
    assert_eq!(mock_meta.single_calls.load(Ordering::SeqCst), 2);
    assert_eq!(mock_meta.episode_calls.load(Ordering::SeqCst), 0);

    let id_201 = resolved[&("anilist".into(), "201".into())];
    let media_201 = state.store.get_media(id_201).await.unwrap().unwrap();
    assert_eq!(media_201.primary_title, "Bocchi the Rock!");
    assert_eq!(state.store.list_episodes(id_201).await.unwrap().len(), 12);

    let _ = tx.send(());
    let _ = task.await;
}

#[tokio::test]
async fn batch_ingest_chunks_over_50_and_preserves_existing_episodes() {
    let catalog: Vec<(String, String, u32)> = (1..=55)
        .map(|n| (n.to_string(), format!("Anime Title {n}"), 12))
        .collect();
    let mock_meta = Arc::new(MockMetadataPlugin {
        fail_batch_with_rate_limit: AtomicBool::new(false),
        batch_unimplemented: false,
        batch_calls: AtomicUsize::new(0),
        single_calls: AtomicUsize::new(0),
        episode_calls: AtomicUsize::new(0),
        catalog,
    });

    let router = MetadataPluginServiceExt::register(mock_meta.clone(), Router::new());
    let (addr, tx, task) = spawn_router(router).await;

    let plugins_yaml = format!(
        r#"  - id: mock_identity
    endpoint: "http://{addr}"
    categories: ["identity"]
    timeout_ms: 2000
    max_concurrency: 4
  - id: metadata_mock
    endpoint: "http://{addr}"
    categories: ["metadata"]
    timeout_ms: 2000
    max_concurrency: 4"#
    );
    let cfg = build_test_config(&plugins_yaml, "    []");
    let state =
        CoreState::new_in_memory(cfg, LoadedPresentation::default(), CoreSecrets::default())
            .expect("CoreState initializes");

    // Pre-seed item "1" as a placeholder with a custom rich episode so healing must preserve it.
    let existing_id = Uuid::now_v7();
    let custom_ep_id = Uuid::now_v7();
    state
        .upsert_canonical_media(
            CanonicalMedia {
                canonical_id: existing_id,
                domain: MediaDomain::Anime,
                anime_format: None,
                release_status: ReleaseStatus::Unknown,
                primary_title: "anilist:1".into(),
                titles: Vec::new(),
                synopses: Vec::new(),
                release_year: None,
                started_at: None,
                ended_at: None,
                total_episodes: None,
                runtime_seconds: None,
                genres: Vec::new(),
                tags: Vec::new(),
                studios: Vec::new(),
                community_score: None,
                artwork: Vec::new(),
                is_adult: false,
                franchise_root_id: None,
                external_ids: vec![suyori_domain::media::ExternalId {
                    provider: "anilist".into(),
                    domain: MediaDomain::Anime,
                    value: "1".into(),
                    confidence: 1.0,
                    source_plugin_id: "library_sync".into(),
                }],
                relations: Vec::new(),
                updated_at: OffsetDateTime::now_utc(),
            },
            vec![suyori_domain::media::CanonicalEpisode {
                canonical_episode_id: custom_ep_id,
                canonical_media_id: existing_id,
                kind: EpisodeKind::Regular,
                season_number: Some(1),
                episode_number: 1,
                absolute_number: Some(1),
                titles: vec![suyori_domain::media::LocalizedText {
                    language: "en".into(),
                    value: "Rich Existing Episode Title".into(),
                }],
                aired_at: None,
                runtime_seconds: Some(1500),
            }],
        )
        .await
        .unwrap();

    let ext_ids: Vec<ExternalId> = (1..=55)
        .map(|n| ExternalId {
            provider: "anilist".into(),
            domain: EnumValue::from(ProtoMediaDomain::MEDIA_DOMAIN_ANIME),
            value: n.to_string(),
            confidence: 1.0,
            ..Default::default()
        })
        .collect();

    let resolved = resolve_or_ingest_media_batch(&state, MediaDomain::Anime, &ext_ids)
        .await
        .expect("55-item batch ingest succeeds");

    assert_eq!(resolved.len(), 55);
    assert_eq!(
        mock_meta.batch_calls.load(Ordering::SeqCst),
        2,
        "55 items must be split into two chunks of 50 and 5"
    );
    assert_eq!(mock_meta.single_calls.load(Ordering::SeqCst), 0);
    assert_eq!(mock_meta.episode_calls.load(Ordering::SeqCst), 0);

    // Healed item 1 kept its canonical_id and its existing rich episode list untouched.
    assert_eq!(resolved[&("anilist".into(), "1".into())], existing_id);
    let healed_1 = state.store.get_media(existing_id).await.unwrap().unwrap();
    assert_eq!(healed_1.primary_title, "Anime Title 1");
    let eps_1 = state.store.list_episodes(existing_id).await.unwrap();
    assert_eq!(eps_1.len(), 1);
    assert_eq!(eps_1[0].canonical_episode_id, custom_ep_id);
    assert_eq!(eps_1[0].titles[0].value, "Rich Existing Episode Title");

    // Newly ingested item 55 got 12 synthesized regular episodes.
    let id_55 = resolved[&("anilist".into(), "55".into())];
    assert_eq!(state.store.list_episodes(id_55).await.unwrap().len(), 12);

    let _ = tx.send(());
    let _ = task.await;
}

fn seed_anime(media_id: Uuid) -> CanonicalMedia {
    CanonicalMedia {
        canonical_id: media_id,
        domain: MediaDomain::Anime,
        anime_format: Some(AnimeFormat::Tv),
        release_status: ReleaseStatus::Finished,
        primary_title: "Frieren: Beyond Journey's End".into(),
        titles: Vec::new(),
        synopses: Vec::new(),
        release_year: Some(2023),
        started_at: None,
        ended_at: None,
        total_episodes: Some(28),
        runtime_seconds: Some(1440),
        genres: vec!["Fantasy".into()],
        tags: Vec::new(),
        studios: vec!["Madhouse".into()],
        community_score: Some(93.0),
        artwork: Vec::new(),
        is_adult: false,
        franchise_root_id: None,
        external_ids: Vec::new(),
        relations: Vec::new(),
        updated_at: OffsetDateTime::now_utc(),
    }
}

#[tokio::test]
async fn playback_prefers_direct_playable_candidate_without_transform_worker() {
    // Candidate 1 scores higher via BluRay + 1080p + H264 + AAC, but is MKV (needs LosslessRemux
    // on a web browser that only supports mp4/webm). Wait: rank_candidates gives DirectRedirect
    // +150 vs LosslessRemux +40 (110 pt gap), so give the MKV BluRay Remux a higher resolution
    // and BluRay bonus, or disable prefer_direct_redirect so 1080p BluRay MKV beats 480p MP4!
    // Check scores:
    // - 2160p BluRay Remux MKV: InstantCached(300) + 2160p(120) + Remux(40) + LosslessRemux(40) = 500
    // - 480p MP4 H264 AAC (no redirect): InstantCached(300) + 480p(20) + DirectStream(120) = 440
    let indexer = Arc::new(MockIndexerPlugin {
        candidates: vec![
            ReleaseCandidate {
                candidate_id: "cand-mkv-uhd".into(),
                title: "[Group] Frieren - 01 [2160p][BluRay][Remux][H264][AAC].mkv".into(),
                protocol: EnumValue::from(ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT),
                indexer_name: "mock_indexer".into(),
                size_bytes: 5_000_000_000,
                ..Default::default()
            },
            ReleaseCandidate {
                candidate_id: "cand-mp4-direct".into(),
                title: "[Group] Frieren - 01 [480p][H264][AAC].mp4".into(),
                protocol: EnumValue::from(ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT),
                indexer_name: "mock_indexer".into(),
                size_bytes: 400_000_000,
                ..Default::default()
            },
        ],
    });
    let source = Arc::new(MockSourcePlugin {
        resolved_candidates: Mutex::new(Vec::new()),
        released_sessions: Mutex::new(Vec::new()),
        stream_container_override: None,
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
    timeout_ms: 2000
    max_concurrency: 4
  - id: indexer_mock
    endpoint: "http://{addr}"
    categories: ["indexer"]
    timeout_ms: 2000
    max_concurrency: 4
  - id: source_mock
    endpoint: "http://{addr}"
    categories: ["source"]
    timeout_ms: 2000
    max_concurrency: 4"#
    );
    let cfg = build_test_config(&plugins_yaml, "    []");
    let state =
        CoreState::new_in_memory(cfg, LoadedPresentation::default(), CoreSecrets::default())
            .expect("CoreState initializes");
    let media_id = Uuid::now_v7();
    state
        .upsert_canonical_media(seed_anime(media_id), Vec::new())
        .await
        .unwrap();

    let transport =
        ServiceTransport::new(ConnectRpcService::new(build_public_router(state.clone())));
    let base_uri: Uri = "http://localhost".parse().unwrap();
    let (owner_cfg, profile_id) = login_owner(&transport, &base_uri).await;

    let playback = PlaybackServiceClient::new(transport, owner_cfg);
    let resp = playback
        .resolve_playback(ResolvePlaybackRequest {
            profile_id: profile_id.to_string(),
            canonical_media_id: media_id.to_string(),
            client: MessageField::some(ClientCapabilities {
                direct_containers: vec!["mp4".into(), "webm".into()],
                video_codecs: vec!["h264".into()],
                audio_codecs: vec!["aac".into()],
                max_height: 2160,
                supports_direct_redirect: false,
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .expect("ResolvePlayback picks direct-playable MP4 over higher-scored MKV")
        .into_view()
        .to_owned_message();

    // Verify top ranked option was MKV, yet MP4 was chosen and resolved!
    assert_eq!(resp.alternative_options.len(), 2);
    assert_eq!(resp.fallback_options.len(), 1);
    assert_eq!(
        resp.alternative_options[0].option_id,
        resp.fallback_options[0].option_id
    );
    assert_eq!(
        resp.alternative_options[1].option_id,
        resp.selected_option_id
    );
    let resolved = source.resolved_candidates.lock().await;
    assert_eq!(resolved.as_slice(), &["cand-mp4-direct"]);

    let stream = resp.primary_stream.into_option().unwrap();
    assert_eq!(stream.container, "mp4");
    assert_eq!(
        stream.delivery_mode,
        EnumValue::from(ProtoDeliveryMode::DELIVERY_MODE_DIRECT_STREAM)
    );

    let trace = resp.trace.into_option().unwrap();
    assert!(
        trace
            .decisions
            .iter()
            .any(|d| d.step == "direct_play_preference" && d.outcome == "selected"),
        "FallbackTrace should record direct-play preference decision"
    );

    let _ = tx.send(());
    let _ = task.await;
}

#[tokio::test]
async fn playback_negotiation_failure_releases_source_session_and_records_trace() {
    let indexer = Arc::new(MockIndexerPlugin {
        candidates: vec![ReleaseCandidate {
            candidate_id: "cand-mkv-only".into(),
            title: "[Group] Frieren - 01 [1080p][H264][AAC].mkv".into(),
            protocol: EnumValue::from(ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT),
            indexer_name: "mock_indexer".into(),
            size_bytes: 1_200_000_000,
            ..Default::default()
        }],
    });
    let source = Arc::new(MockSourcePlugin {
        resolved_candidates: Mutex::new(Vec::new()),
        released_sessions: Mutex::new(Vec::new()),
        stream_container_override: Some("mkv".into()),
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
    timeout_ms: 2000
    max_concurrency: 4
  - id: indexer_mock
    endpoint: "http://{addr}"
    categories: ["indexer"]
    timeout_ms: 2000
    max_concurrency: 4
  - id: source_mock
    endpoint: "http://{addr}"
    categories: ["source"]
    timeout_ms: 2000
    max_concurrency: 4"#
    );
    let cfg = build_test_config(&plugins_yaml, "    []");
    let state =
        CoreState::new_in_memory(cfg, LoadedPresentation::default(), CoreSecrets::default())
            .expect("CoreState initializes");
    let media_id = Uuid::now_v7();
    state
        .upsert_canonical_media(seed_anime(media_id), Vec::new())
        .await
        .unwrap();

    let pub_transport =
        ServiceTransport::new(ConnectRpcService::new(build_public_router(state.clone())));
    let ops_transport =
        ServiceTransport::new(ConnectRpcService::new(build_ops_router(state.clone())));
    let base_uri: Uri = "http://localhost".parse().unwrap();
    let (owner_cfg, profile_id) = login_owner(&pub_transport, &base_uri).await;

    let playback = PlaybackServiceClient::new(pub_transport, owner_cfg);
    let err = playback
        .resolve_playback(ResolvePlaybackRequest {
            profile_id: profile_id.to_string(),
            canonical_media_id: media_id.to_string(),
            client: MessageField::some(ClientCapabilities {
                direct_containers: vec!["mp4".into()],
                video_codecs: vec!["h264".into()],
                audio_codecs: vec!["aac".into()],
                max_height: 1080,
                supports_direct_redirect: true,
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .expect_err("MKV without transform worker must fail negotiation");
    assert_eq!(err.code, ErrorCode::FailedPrecondition);

    // 1. Source session opened by ResolveStream MUST be released!
    let released = source.released_sessions.lock().await;
    assert_eq!(released.as_slice(), &["src-sess-cand-mkv-only"]);
    assert!(
        state.store.active_playback_count().await.unwrap() == 0,
        "failed playback resolution must not leave an active session behind"
    );

    // 2. Failure FallbackTrace MUST be persisted and exposed via OpsService without any stream URL!
    let ops_cfg = ClientConfig::new(base_uri).with_protocol(Protocol::Connect);
    let ops = OpsServiceClient::new(ops_transport, ops_cfg);
    let traces = ops
        .list_playback_traces(ListPlaybackTracesRequest::default())
        .await
        .expect("ListPlaybackTraces succeeds")
        .into_view()
        .to_owned_message()
        .traces;
    assert_eq!(traces.len(), 1);
    let trace = &traces[0];
    assert_eq!(trace.selected_source_plugin_id, "source_mock");
    assert!(trace.decisions.iter().any(|d| d.step == "ranking"));
    assert!(trace.decisions.iter().any(|d| {
        d.step == "direct_play" && d.outcome == "skipped" && d.reason.contains("container_ok=false")
    }));
    assert!(trace.decisions.iter().any(|d| {
        d.step == "negotiation"
            && d.outcome == "rejected"
            && d.reason.contains("no playback_transform worker")
    }));
    for decision in &trace.decisions {
        assert!(
            !decision.reason.contains("secret-token")
                && !decision.reason.contains("cdn.example.invalid"),
            "FallbackTrace must never persist stream URLs: {:?}",
            decision
        );
    }

    let _ = tx.send(());
    let _ = task.await;
}
