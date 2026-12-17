//! Public Client ConnectRPC API (`suyori.api.v1.*`) mounted on `server.public_listen`.
//!
//! Covers `AuthService`, `ProfileService`, `LibraryService`, `MediaService`, `ViewService`,
//! `PlaybackService`, and `WatchTogetherService`. Contains zero operational/admin config endpoints.

use std::collections::BTreeSet;
use std::sync::Arc;

use serde_json::json;
use suyori_contracts::buffa::{EnumValue, MessageField};
use suyori_contracts::connectrpc::client::HttpClient;
use suyori_contracts::connectrpc::{
    ConnectError, Encodable, RequestContext, Response, Router, ServiceRequest, ServiceResult,
};
use suyori_contracts::suyori::api::v1::{
    AuthProviderInfo, AuthService, AuthServiceExt, BeginDeviceLoginRequest,
    BeginDeviceLoginResponse, BeginLoginRequest, BeginLoginResponse, CanonicalMedia as ProtoMedia,
    CompleteProfileTrackerOAuthRequest, CompleteProfileTrackerOAuthResponse, CreateProfileRequest,
    CreateProfileResponse, CreateWatchTogetherRoomRequest, CreateWatchTogetherRoomResponse,
    EvaluateSmartViewRequest, EvaluateSmartViewResponse, FinishLoginRequest, FinishLoginResponse,
    GetLayoutRequest, GetLayoutResponse, GetLibraryEntryRequest, GetLibraryEntryResponse,
    GetMediaRequest, GetMediaResponse, JoinWatchTogetherRoomRequest, JoinWatchTogetherRoomResponse,
    LeaveWatchTogetherRoomRequest, LeaveWatchTogetherRoomResponse, LibraryEntry, LibraryService,
    LibraryServiceExt, ListAuthProvidersRequest, ListAuthProvidersResponse,
    ListLibraryEntriesRequest, ListLibraryEntriesResponse, ListProfilesRequest,
    ListProfilesResponse, MarkEpisodeWatchedRequest, MarkEpisodeWatchedResponse, MediaService,
    MediaServiceExt, PlaybackPreferences, PlaybackService, PlaybackServiceExt,
    PollDeviceLoginRequest, PollDeviceLoginResponse, Profile, ProfileService, ProfileServiceExt,
    RankedStreamOption, RenderedShelf, ReportPlaybackProgressRequest,
    ReportPlaybackProgressResponse, ResolvePlaybackRequest, ResolvePlaybackResponse,
    ResolveSyncConflictRequest, ResolveSyncConflictResponse, SearchMediaRequest,
    SearchMediaResponse, SessionTokens, StartProfileTrackerOAuthRequest,
    StartProfileTrackerOAuthResponse, SyncWatchTogetherStateRequest,
    SyncWatchTogetherStateResponse, TrackerLinkSummary, UnlinkProfileTrackerRequest,
    UnlinkProfileTrackerResponse, UpdateLibraryEntryRequest, UpdateLibraryEntryResponse,
    UpdatePlaybackPreferencesRequest, UpdatePlaybackPreferencesResponse, UserAccount, ViewService,
    ViewServiceExt, WatchTogetherRoom, WatchTogetherService, WatchTogetherServiceExt,
};
use suyori_contracts::suyori::common::v1::{
    AnimeFormat as ProtoAnimeFormat, Artwork as ProtoArtwork, CanonicalRef,
    ConflictPolicy as ProtoConflictPolicy, DeliveryMode as ProtoDeliveryMode,
    EpisodeKind as ProtoEpisodeKind, EpisodeRef, ExternalId as ProtoExternalId, FallbackDecision,
    FallbackTrace, HardwareAccelKind as ProtoHwAccelKind, HdrProfile as ProtoHdrProfile,
    LocalizedText as ProtoLocalizedText, MediaDomain as ProtoMediaDomain, PageResponse,
    ReleaseStatus as ProtoReleaseStatus, SyncRole as ProtoSyncRole,
    WatchStatus as ProtoWatchStatus,
};
use suyori_contracts::suyori::plugin::v1::{
    AnalyzeCandidatesRequest, AvailabilityState, CheckAvailabilityRequest,
    CompleteAuthorizationRequest, EpisodeMetadata, ExchangeTrackerOAuthRequest, GetChaptersRequest,
    GetIdentityCapabilitiesRequest, GetPlaybackSegmentsRequest, GetTransformCapabilitiesRequest,
    GetTrickplayRequest, IdentityPluginServiceClient, IndexerPluginServiceClient,
    LibraryPluginServiceClient, MediaMetadata, MediaStreamDescriptor,
    PlaybackEnrichmentPluginServiceClient, PlaybackTransformPluginServiceClient,
    PollDeviceFlowRequest, ReleaseIntelligencePluginServiceClient, ReleaseProtocol,
    ResolveStreamRequest, SearchByIdsRequest, SearchSubtitlesRequest, SourcePluginServiceClient,
    StartAuthorizationRequest, StartDeviceFlowRequest, StartTrackerOAuthRequest,
    StartTransformSessionRequest, SubtitlesPluginServiceClient, TransformPolicyLimits,
};
use suyori_domain::DomainError;
use suyori_domain::media::{
    AnimeFormat, CanonicalEpisode, CanonicalMedia, EpisodeKind, MediaDomain, ReleaseStatus,
};
use suyori_domain::playback::{
    CandidateAvailabilityState, CandidateInput, ClientProfile, DeliveryMode, IntelSignal,
    StreamSpec, TransformWorkerSnapshot, negotiate_delivery, rank_candidates,
};
use suyori_domain::smart_view::{evaluate_layout, evaluate_smart_view_in_memory};
use suyori_domain::sync::{LibraryEntryState, WatchStatus};
use suyori_domain::watch_together::{LeaveOutcome, WatchTogetherRoomState};
use suyori_infra::{EventBus, EventEnvelope};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::ops::{to_proto_delivery_mode, to_proto_domain};
use crate::registry::chrono_to_proto_ts;
use crate::state::{CoreState, ProfileRecord, TrackerLinkInfo};

const AUTO_WATCHED_THRESHOLD_RATIO: f64 = 0.85;

/// Public API ConnectRPC service handler shared across all 7 client services.
pub struct PublicApiHandler {
    state: Arc<CoreState>,
}

impl PublicApiHandler {
    /// Construct handler backed by shared [`CoreState`].
    pub fn new(state: Arc<CoreState>) -> Self {
        Self { state }
    }
}

/// Assemble the Public Client API ConnectRPC router (`server.public_listen`).
pub fn build_public_router(state: Arc<CoreState>) -> Router {
    let handler = Arc::new(PublicApiHandler::new(state));
    let router = Router::new();
    let router = AuthServiceExt::register(handler.clone(), router);
    let router = ProfileServiceExt::register(handler.clone(), router);
    let router = LibraryServiceExt::register(handler.clone(), router);
    let router = MediaServiceExt::register(handler.clone(), router);
    let router = ViewServiceExt::register(handler.clone(), router);
    let router = PlaybackServiceExt::register(handler.clone(), router);
    WatchTogetherServiceExt::register(handler, router)
}

// ---------------------------------------------------------------------------
// 1. AuthService (delegates to modular out-of-process IdentityPluginService)
// ---------------------------------------------------------------------------
impl AuthService for PublicApiHandler {
    async fn list_auth_providers<'a>(
        &'a self,
        _ctx: RequestContext,
        _request: ServiceRequest<'_, ListAuthProvidersRequest>,
    ) -> ServiceResult<impl Encodable<ListAuthProvidersResponse> + Send + use<'a>> {
        let mut providers = Vec::new();
        for plugin in self.state.plugins.by_category("identity") {
            let pid = plugin.config.id.clone();
            let caps = self
                .state
                .plugins
                .execute_guarded(&pid, |cfg| async move {
                    let client = IdentityPluginServiceClient::new(HttpClient::plaintext(), cfg);
                    let resp = client
                        .get_identity_capabilities(GetIdentityCapabilitiesRequest::default())
                        .await
                        .map_err(|e| e.to_string())?
                        .into_view()
                        .to_owned_message();
                    Ok(resp.capabilities.into_option())
                })
                .await
                .ok()
                .flatten();

            providers.push(AuthProviderInfo {
                plugin_id: pid.clone(),
                display_name: pid,
                supports_oidc_pkce: caps.as_ref().is_some_and(|c| c.supports_oidc_pkce),
                supports_device_flow: caps.as_ref().is_some_and(|c| c.supports_device_flow),
                ..Default::default()
            });
        }
        Ok(Response::new(ListAuthProvidersResponse {
            providers,
            ..Default::default()
        }))
    }

    async fn begin_login<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, BeginLoginRequest>,
    ) -> ServiceResult<impl Encodable<BeginLoginResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let state_token = Uuid::now_v7().to_string();
        let state_clone = state_token.clone();
        let redirect_uri = req.redirect_uri;
        let code_challenge = req.code_challenge;

        let auth_url = self
            .state
            .plugins
            .execute_guarded(&req.plugin_id, |cfg| async move {
                let client = IdentityPluginServiceClient::new(HttpClient::plaintext(), cfg);
                let resp = client
                    .start_authorization(StartAuthorizationRequest {
                        redirect_uri,
                        state: state_clone,
                        code_challenge,
                        code_challenge_method: "S256".into(),
                        scopes: vec!["openid".into(), "profile".into(), "email".into()],
                        ..Default::default()
                    })
                    .await
                    .map_err(|e| e.to_string())?
                    .into_view()
                    .to_owned_message();
                Ok(resp.authorization_url)
            })
            .await
            .map_err(|e| ConnectError::unavailable(e.to_string()))?;

        Ok(Response::new(BeginLoginResponse {
            authorization_url: auth_url,
            state: state_token,
            ..Default::default()
        }))
    }

    async fn finish_login<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, FinishLoginRequest>,
    ) -> ServiceResult<impl Encodable<FinishLoginResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let code = req.code;
        let redirect_uri = req.redirect_uri;
        let code_verifier = req.code_verifier;

        let completed = self
            .state
            .plugins
            .execute_guarded(&req.plugin_id, |cfg| async move {
                let client = IdentityPluginServiceClient::new(HttpClient::plaintext(), cfg);
                let resp = client
                    .complete_authorization(CompleteAuthorizationRequest {
                        code,
                        redirect_uri,
                        code_verifier,
                        ..Default::default()
                    })
                    .await
                    .map_err(|e| e.to_string())?
                    .into_view()
                    .to_owned_message();
                Ok(resp)
            })
            .await
            .map_err(|e| ConnectError::unauthenticated(e.to_string()))?;

        let principal = completed.principal.into_option().ok_or_else(|| {
            ConnectError::unauthenticated("identity plugin returned no principal")
        })?;
        let roles = resolve_roles_from_groups(&self.state, &principal.groups);
        let can_multi = roles.iter().any(|r| {
            self.state
                .effective_config
                .config
                .identity
                .rbac
                .roles
                .get(r)
                .is_some_and(|rc| rc.multi_profile)
        });
        let user_id = Uuid::now_v7();

        Ok(Response::new(FinishLoginResponse {
            tokens: MessageField::some(SessionTokens {
                access_token: completed.access_token,
                refresh_token: completed.refresh_token,
                expires_at: completed.expires_at,
                ..Default::default()
            }),
            user: MessageField::some(UserAccount {
                user_id: user_id.to_string(),
                username: principal.username,
                display_name: principal.display_name,
                roles: roles.into_iter().collect(),
                can_manage_multiple_profiles: can_multi,
                ..Default::default()
            }),
            ..Default::default()
        }))
    }

    async fn begin_device_login<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, BeginDeviceLoginRequest>,
    ) -> ServiceResult<impl Encodable<BeginDeviceLoginResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let started = self
            .state
            .plugins
            .execute_guarded(&req.plugin_id, |cfg| async move {
                let client = IdentityPluginServiceClient::new(HttpClient::plaintext(), cfg);
                let resp = client
                    .start_device_flow(StartDeviceFlowRequest {
                        scopes: vec!["openid".into(), "profile".into()],
                        ..Default::default()
                    })
                    .await
                    .map_err(|e| e.to_string())?
                    .into_view()
                    .to_owned_message();
                Ok(resp)
            })
            .await
            .map_err(|e| ConnectError::unavailable(e.to_string()))?;

        Ok(Response::new(BeginDeviceLoginResponse {
            device_code: started.device_code,
            user_code: started.user_code,
            verification_uri: started.verification_uri,
            verification_uri_complete: started.verification_uri_complete,
            expires_in_seconds: started.expires_in_seconds,
            poll_interval_seconds: started.poll_interval_seconds,
            ..Default::default()
        }))
    }

    async fn poll_device_login<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, PollDeviceLoginRequest>,
    ) -> ServiceResult<impl Encodable<PollDeviceLoginResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let device_code = req.device_code;
        let polled = self
            .state
            .plugins
            .execute_guarded(&req.plugin_id, |cfg| async move {
                let client = IdentityPluginServiceClient::new(HttpClient::plaintext(), cfg);
                let resp = client
                    .poll_device_flow(PollDeviceFlowRequest {
                        device_code,
                        ..Default::default()
                    })
                    .await
                    .map_err(|e| e.to_string())?
                    .into_view()
                    .to_owned_message();
                Ok(resp)
            })
            .await
            .map_err(|e| ConnectError::unavailable(e.to_string()))?;

        if polled.pending || !polled.authorized {
            return Ok(Response::new(PollDeviceLoginResponse {
                pending: true,
                ..Default::default()
            }));
        }

        let user = polled.principal.into_option().map(|p| {
            let roles = resolve_roles_from_groups(&self.state, &p.groups);
            UserAccount {
                user_id: Uuid::now_v7().to_string(),
                username: p.username,
                display_name: p.display_name,
                roles: roles.into_iter().collect(),
                can_manage_multiple_profiles: false,
                ..Default::default()
            }
        });

        Ok(Response::new(PollDeviceLoginResponse {
            pending: false,
            tokens: MessageField::some(SessionTokens {
                access_token: polled.access_token,
                refresh_token: polled.refresh_token,
                expires_at: polled.expires_at,
                ..Default::default()
            }),
            user: user.map(MessageField::some).unwrap_or_default(),
            ..Default::default()
        }))
    }
}

// ---------------------------------------------------------------------------
// 2. ProfileService (1 User -> 1-to-N Profiles; tracker OAuth & playback prefs)
// ---------------------------------------------------------------------------
impl ProfileService for PublicApiHandler {
    async fn list_profiles<'a>(
        &'a self,
        _ctx: RequestContext,
        _request: ServiceRequest<'_, ListProfilesRequest>,
    ) -> ServiceResult<impl Encodable<ListProfilesResponse> + Send + use<'a>> {
        let store = self.state.store.read().await;
        let profiles = store
            .profiles
            .values()
            .map(|p| profile_to_proto(&self.state, p))
            .collect();
        Ok(Response::new(ListProfilesResponse {
            profiles,
            ..Default::default()
        }))
    }

    async fn create_profile<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, CreateProfileRequest>,
    ) -> ServiceResult<impl Encodable<CreateProfileResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let name = req.name.trim().to_string();
        if name.is_empty() {
            return Err(ConnectError::invalid_argument(
                "profile name must not be empty",
            ));
        }

        let mut store = self.state.store.write().await;
        let user_id = store
            .profiles
            .values()
            .next()
            .map(|p| p.user_id)
            .unwrap_or_else(Uuid::now_v7);
        let is_default = store.profiles.is_empty();
        let record = ProfileRecord {
            profile_id: Uuid::now_v7(),
            user_id,
            name,
            is_default,
            roles: BTreeSet::from(["viewer".to_string()]),
            preferred_audio_languages: vec!["ja".into(), "en".into()],
            preferred_subtitle_languages: vec!["en".into()],
            auto_skip_intro: false,
            auto_skip_outro: false,
            prefer_original_audio: true,
            tracker_links: Vec::new(),
        };
        let proto = profile_to_proto(&self.state, &record);
        store.profiles.insert(record.profile_id, record);

        Ok(Response::new(CreateProfileResponse {
            profile: MessageField::some(proto),
            ..Default::default()
        }))
    }

    async fn update_playback_preferences<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, UpdatePlaybackPreferencesRequest>,
    ) -> ServiceResult<impl Encodable<UpdatePlaybackPreferencesResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let profile_id = parse_uuid(&req.profile_id, "profile_id")?;
        let prefs = req
            .preferences
            .into_option()
            .ok_or_else(|| ConnectError::invalid_argument("preferences required"))?;

        let mut store = self.state.store.write().await;
        let profile = store
            .profiles
            .get_mut(&profile_id)
            .ok_or_else(|| ConnectError::not_found("profile not found"))?;
        profile.preferred_audio_languages = prefs.preferred_audio_languages;
        profile.preferred_subtitle_languages = prefs.preferred_subtitle_languages;
        profile.auto_skip_intro = prefs.auto_skip_intro;
        profile.auto_skip_outro = prefs.auto_skip_outro;
        profile.prefer_original_audio = prefs.prefer_original_audio;

        let proto = profile_to_proto(&self.state, profile);
        Ok(Response::new(UpdatePlaybackPreferencesResponse {
            profile: MessageField::some(proto),
            ..Default::default()
        }))
    }

    async fn start_profile_tracker_o_auth<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, StartProfileTrackerOAuthRequest>,
    ) -> ServiceResult<impl Encodable<StartProfileTrackerOAuthResponse> + Send + use<'a>> {
        if !self
            .state
            .effective_config
            .config
            .identity
            .self_service_tracker_oauth
        {
            return Err(ConnectError::permission_denied(
                "self-service tracker OAuth is disabled by operator policy",
            ));
        }
        let req = request.to_owned_message();
        let _profile_id = parse_uuid(&req.profile_id, "profile_id")?;
        let oauth_state = Uuid::now_v7().to_string();
        let state_copy = oauth_state.clone();
        let redirect_uri = req.redirect_uri;

        let auth_url = self
            .state
            .plugins
            .execute_guarded(&req.plugin_id, |cfg| async move {
                let client = LibraryPluginServiceClient::new(HttpClient::plaintext(), cfg);
                let resp = client
                    .start_tracker_o_auth(StartTrackerOAuthRequest {
                        redirect_uri,
                        state: state_copy,
                        ..Default::default()
                    })
                    .await
                    .map_err(|e| e.to_string())?
                    .into_view()
                    .to_owned_message();
                Ok(resp.authorization_url)
            })
            .await
            .map_err(|e| ConnectError::unavailable(e.to_string()))?;

        Ok(Response::new(StartProfileTrackerOAuthResponse {
            authorization_url: auth_url,
            state: oauth_state,
            ..Default::default()
        }))
    }

    async fn complete_profile_tracker_o_auth<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, CompleteProfileTrackerOAuthRequest>,
    ) -> ServiceResult<impl Encodable<CompleteProfileTrackerOAuthResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let profile_id = parse_uuid(&req.profile_id, "profile_id")?;
        let code = req.code;
        let redirect_uri = req.redirect_uri;
        let plugin_id = req.plugin_id.clone();

        let exchanged = self
            .state
            .plugins
            .execute_guarded(&plugin_id, |cfg| async move {
                let client = LibraryPluginServiceClient::new(HttpClient::plaintext(), cfg);
                let resp = client
                    .exchange_tracker_o_auth(ExchangeTrackerOAuthRequest {
                        code,
                        redirect_uri,
                        ..Default::default()
                    })
                    .await
                    .map_err(|e| e.to_string())?
                    .into_view()
                    .to_owned_message();
                Ok(resp.auth.into_option())
            })
            .await
            .map_err(|e| ConnectError::unavailable(e.to_string()))?;

        let handle = exchanged
            .map(|a| a.account_handle)
            .filter(|h| !h.is_empty())
            .unwrap_or_else(|| "linked-account".into());

        let mut store = self.state.store.write().await;
        let profile = store
            .profiles
            .get_mut(&profile_id)
            .ok_or_else(|| ConnectError::not_found("profile not found"))?;
        profile.tracker_links.retain(|l| l.plugin_id != plugin_id);
        let link = TrackerLinkInfo {
            plugin_id: plugin_id.clone(),
            account_handle: handle,
            declaratively_managed: false,
            last_synced_at: None,
        };
        let summary = tracker_link_to_proto(&self.state, &link);
        profile.tracker_links.push(link);

        Ok(Response::new(CompleteProfileTrackerOAuthResponse {
            link: MessageField::some(summary),
            ..Default::default()
        }))
    }

    async fn unlink_profile_tracker<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, UnlinkProfileTrackerRequest>,
    ) -> ServiceResult<impl Encodable<UnlinkProfileTrackerResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let profile_id = parse_uuid(&req.profile_id, "profile_id")?;
        let mut store = self.state.store.write().await;
        let profile = store
            .profiles
            .get_mut(&profile_id)
            .ok_or_else(|| ConnectError::not_found("profile not found"))?;
        if profile
            .tracker_links
            .iter()
            .any(|l| l.plugin_id == req.plugin_id && l.declaratively_managed)
        {
            return Err(ConnectError::permission_denied(
                "cannot unlink declaratively managed tracker link",
            ));
        }
        profile
            .tracker_links
            .retain(|l| l.plugin_id != req.plugin_id);
        Ok(Response::new(UnlinkProfileTrackerResponse::default()))
    }
}

// ---------------------------------------------------------------------------
// 3. LibraryService
// ---------------------------------------------------------------------------
impl LibraryService for PublicApiHandler {
    async fn get_library_entry<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, GetLibraryEntryRequest>,
    ) -> ServiceResult<impl Encodable<GetLibraryEntryResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let profile_id = parse_uuid(&req.profile_id, "profile_id")?;
        let media_id = parse_uuid(&req.canonical_media_id, "canonical_media_id")?;

        let store = self.state.store.read().await;
        let entry = store
            .dataset
            .libraries
            .get(&profile_id)
            .and_then(|l| l.get(&media_id))
            .map(|state| {
                let watched: Vec<String> = store
                    .watched_episodes
                    .get(&(profile_id, media_id))
                    .map(|set| set.iter().map(ToString::to_string).collect())
                    .unwrap_or_default();
                let media_ref = store
                    .dataset
                    .media
                    .get(&media_id)
                    .map(canonical_ref_to_proto)
                    .unwrap_or_else(|| CanonicalRef {
                        canonical_id: media_id.to_string(),
                        ..Default::default()
                    });
                library_entry_to_proto(profile_id, media_ref, state, watched)
            });

        Ok(Response::new(GetLibraryEntryResponse {
            entry: entry.map(MessageField::some).unwrap_or_default(),
            ..Default::default()
        }))
    }

    async fn list_library_entries<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, ListLibraryEntriesRequest>,
    ) -> ServiceResult<impl Encodable<ListLibraryEntriesResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let profile_id = parse_uuid(&req.profile_id, "profile_id")?;
        let domain_filter = req.domain.and_then(|d| from_proto_domain(d.as_known()?));
        let status_filters: BTreeSet<WatchStatus> = req
            .statuses
            .iter()
            .filter_map(|s| from_proto_watch_status(s.as_known()?))
            .collect();
        let page_size = req
            .page
            .as_option()
            .map(|p| p.page_size)
            .filter(|&n| n > 0)
            .unwrap_or(50) as usize;

        let store = self.state.store.read().await;
        let mut entries = Vec::new();
        if let Some(lib) = store.dataset.libraries.get(&profile_id) {
            for (media_id, state) in lib {
                if !status_filters.is_empty() && !status_filters.contains(&state.status) {
                    continue;
                }
                let media_opt = store.dataset.media.get(media_id);
                if let Some(wanted) = domain_filter
                    && media_opt.is_some_and(|m| m.domain != wanted)
                {
                    continue;
                }
                let watched: Vec<String> = store
                    .watched_episodes
                    .get(&(profile_id, *media_id))
                    .map(|set| set.iter().map(ToString::to_string).collect())
                    .unwrap_or_default();
                let media_ref =
                    media_opt
                        .map(canonical_ref_to_proto)
                        .unwrap_or_else(|| CanonicalRef {
                            canonical_id: media_id.to_string(),
                            ..Default::default()
                        });
                entries.push(library_entry_to_proto(
                    profile_id, media_ref, state, watched,
                ));
            }
        }
        let total = entries.len() as u64;
        entries.truncate(page_size);

        Ok(Response::new(ListLibraryEntriesResponse {
            entries,
            page: MessageField::some(PageResponse {
                next_page_token: String::new(),
                total_size: Some(total),
                ..Default::default()
            }),
            ..Default::default()
        }))
    }

    async fn update_library_entry<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, UpdateLibraryEntryRequest>,
    ) -> ServiceResult<impl Encodable<UpdateLibraryEntryResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let profile_id = parse_uuid(&req.profile_id, "profile_id")?;
        let media_id = parse_uuid(&req.canonical_media_id, "canonical_media_id")?;
        let now = OffsetDateTime::now_utc();

        let mut store = self.state.store.write().await;
        if !req.idempotency_key.is_empty()
            && !store
                .seen_idempotency_keys
                .insert(req.idempotency_key.clone())
            && let Some(existing) = store
                .dataset
                .libraries
                .get(&profile_id)
                .and_then(|l| l.get(&media_id))
        {
            let media_ref = store
                .dataset
                .media
                .get(&media_id)
                .map(canonical_ref_to_proto)
                .unwrap_or_else(|| CanonicalRef {
                    canonical_id: media_id.to_string(),
                    ..Default::default()
                });
            let watched: Vec<String> = store
                .watched_episodes
                .get(&(profile_id, media_id))
                .map(|set| set.iter().map(ToString::to_string).collect())
                .unwrap_or_default();
            return Ok(Response::new(UpdateLibraryEntryResponse {
                entry: MessageField::some(library_entry_to_proto(
                    profile_id, media_ref, existing, watched,
                )),
                ..Default::default()
            }));
        }

        let entry = store
            .dataset
            .libraries
            .entry(profile_id)
            .or_default()
            .entry(media_id)
            .or_insert_with(|| LibraryEntryState {
                status: WatchStatus::PlanToWatch,
                progress_count: 0,
                rewatch_count: 0,
                score_normalized: None,
                started_at: None,
                completed_at: None,
                notes: String::new(),
                is_private: false,
                custom_lists: Vec::new(),
                updated_at: now,
            });

        if let Some(status) = req
            .status
            .and_then(|s| from_proto_watch_status(s.as_known()?))
        {
            entry.status = status;
            if status == WatchStatus::Watching && entry.started_at.is_none() {
                entry.started_at = Some(now);
            }
            if status == WatchStatus::Completed {
                entry.completed_at = Some(now);
            }
        }
        if let Some(score) = req.score_normalized {
            if score > 100 {
                return Err(ConnectError::invalid_argument(
                    "score_normalized must be within 0..=100",
                ));
            }
            entry.score_normalized = Some(score as u8);
        }
        if let Some(rewatch) = req.rewatch_count {
            entry.rewatch_count = rewatch;
        }
        if let Some(notes) = req.notes {
            entry.notes = notes;
        }
        if let Some(is_priv) = req.is_private {
            entry.is_private = is_priv;
        }
        if !req.custom_lists.is_empty() {
            entry.custom_lists = req.custom_lists;
        }
        entry.updated_at = now;

        let cloned_entry = entry.clone();
        let media_ref = store
            .dataset
            .media
            .get(&media_id)
            .map(canonical_ref_to_proto)
            .unwrap_or_else(|| CanonicalRef {
                canonical_id: media_id.to_string(),
                ..Default::default()
            });
        let watched: Vec<String> = store
            .watched_episodes
            .get(&(profile_id, media_id))
            .map(|set| set.iter().map(ToString::to_string).collect())
            .unwrap_or_default();
        drop(store);

        let _ = self
            .state
            .event_bus
            .publish(EventEnvelope {
                id: Uuid::now_v7(),
                topic: format!("library:{profile_id}"),
                payload: json!({
                    "canonical_media_id": media_id,
                    "status": cloned_entry.status.as_str(),
                    "progress_count": cloned_entry.progress_count,
                }),
                emitted_at: now,
            })
            .await;

        Ok(Response::new(UpdateLibraryEntryResponse {
            entry: MessageField::some(library_entry_to_proto(
                profile_id,
                media_ref,
                &cloned_entry,
                watched,
            )),
            ..Default::default()
        }))
    }

    async fn mark_episode_watched<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, MarkEpisodeWatchedRequest>,
    ) -> ServiceResult<impl Encodable<MarkEpisodeWatchedResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let profile_id = parse_uuid(&req.profile_id, "profile_id")?;
        let media_id = parse_uuid(&req.canonical_media_id, "canonical_media_id")?;
        let episode_id = parse_uuid(&req.canonical_episode_id, "canonical_episode_id")?;
        let now = OffsetDateTime::now_utc();

        let mut store = self.state.store.write().await;
        let watched_set = store
            .watched_episodes
            .entry((profile_id, media_id))
            .or_default();
        if req.watched {
            watched_set.insert(episode_id);
        } else {
            watched_set.remove(&episode_id);
        }
        let count = watched_set.len() as u32;
        let watched_vec: Vec<String> = watched_set.iter().map(ToString::to_string).collect();
        let total_eps = store
            .dataset
            .media
            .get(&media_id)
            .and_then(|m| m.total_episodes);

        let entry = store
            .dataset
            .libraries
            .entry(profile_id)
            .or_default()
            .entry(media_id)
            .or_insert_with(|| LibraryEntryState {
                status: WatchStatus::Watching,
                progress_count: 0,
                rewatch_count: 0,
                score_normalized: None,
                started_at: Some(now),
                completed_at: None,
                notes: String::new(),
                is_private: false,
                custom_lists: Vec::new(),
                updated_at: now,
            });
        entry.progress_count = count;
        if total_eps.is_some_and(|total| total > 0 && count >= total) {
            entry.status = WatchStatus::Completed;
            entry.completed_at = Some(now);
        } else if count > 0 && entry.status == WatchStatus::PlanToWatch {
            entry.status = WatchStatus::Watching;
            entry.started_at.get_or_insert(now);
        }
        entry.updated_at = now;
        let cloned_entry = entry.clone();
        store
            .dataset
            .last_watched
            .insert((profile_id, media_id), now);

        let media_ref = store
            .dataset
            .media
            .get(&media_id)
            .map(canonical_ref_to_proto)
            .unwrap_or_else(|| CanonicalRef {
                canonical_id: media_id.to_string(),
                ..Default::default()
            });

        Ok(Response::new(MarkEpisodeWatchedResponse {
            entry: MessageField::some(library_entry_to_proto(
                profile_id,
                media_ref,
                &cloned_entry,
                watched_vec,
            )),
            ..Default::default()
        }))
    }

    async fn resolve_sync_conflict<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, ResolveSyncConflictRequest>,
    ) -> ServiceResult<impl Encodable<ResolveSyncConflictResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let conflict_id = parse_uuid(&req.conflict_id, "conflict_id")?;
        let resolution = req
            .resolution
            .as_known()
            .unwrap_or(ProtoConflictPolicy::CONFLICT_POLICY_PREFER_LOCAL);

        let mut store = self.state.store.write().await;
        let conflict = store
            .open_conflicts
            .remove(&conflict_id)
            .ok_or_else(|| ConnectError::not_found("sync conflict not found"))?;

        if resolution == ProtoConflictPolicy::CONFLICT_POLICY_PREFER_REMOTE
            && let Some(entry) = store
                .dataset
                .libraries
                .get_mut(&conflict.profile_id)
                .and_then(|l| l.get_mut(&conflict.canonical_media_id))
        {
            match conflict.field_name.as_str() {
                "status" => {
                    if let Some(st) = WatchStatus::parse(&conflict.remote_value) {
                        entry.status = st;
                    }
                }
                "progress_count" => {
                    if let Ok(p) = conflict.remote_value.parse::<u32>() {
                        entry.progress_count = p;
                    }
                }
                "score_normalized" => {
                    if let Ok(s) = conflict.remote_value.parse::<u8>() {
                        entry.score_normalized = Some(s.min(100));
                    }
                }
                _ => {}
            }
            entry.updated_at = OffsetDateTime::now_utc();
        }

        let media_ref = store
            .dataset
            .media
            .get(&conflict.canonical_media_id)
            .map(canonical_ref_to_proto)
            .unwrap_or_else(|| CanonicalRef {
                canonical_id: conflict.canonical_media_id.to_string(),
                ..Default::default()
            });
        let entry = store
            .dataset
            .libraries
            .get(&conflict.profile_id)
            .and_then(|l| l.get(&conflict.canonical_media_id))
            .cloned()
            .unwrap_or(LibraryEntryState {
                status: WatchStatus::PlanToWatch,
                progress_count: 0,
                rewatch_count: 0,
                score_normalized: None,
                started_at: None,
                completed_at: None,
                notes: String::new(),
                is_private: false,
                custom_lists: Vec::new(),
                updated_at: OffsetDateTime::now_utc(),
            });

        Ok(Response::new(ResolveSyncConflictResponse {
            entry: MessageField::some(library_entry_to_proto(
                conflict.profile_id,
                media_ref,
                &entry,
                Vec::new(),
            )),
            ..Default::default()
        }))
    }
}

// ---------------------------------------------------------------------------
// 4. MediaService
// ---------------------------------------------------------------------------
impl MediaService for PublicApiHandler {
    async fn get_media<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, GetMediaRequest>,
    ) -> ServiceResult<impl Encodable<GetMediaResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let profile_id = parse_uuid(&req.profile_id, "profile_id")?;
        let media_id = parse_uuid(&req.canonical_media_id, "canonical_media_id")?;

        let store = self.state.store.read().await;
        let media = store
            .dataset
            .media
            .get(&media_id)
            .ok_or_else(|| ConnectError::not_found("canonical media not found"))?;
        let profile_entry = store
            .dataset
            .libraries
            .get(&profile_id)
            .and_then(|l| l.get(&media_id));
        let watched: Vec<String> = store
            .watched_episodes
            .get(&(profile_id, media_id))
            .map(|set| set.iter().map(ToString::to_string).collect())
            .unwrap_or_default();
        let episodes = store
            .episodes_by_media
            .get(&media_id)
            .map(|eps| eps.iter().map(episode_to_proto).collect())
            .unwrap_or_default();

        Ok(Response::new(GetMediaResponse {
            media: MessageField::some(canonical_media_to_proto(
                media,
                profile_id,
                profile_entry,
                watched,
            )),
            episodes,
            ..Default::default()
        }))
    }

    async fn search_media<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, SearchMediaRequest>,
    ) -> ServiceResult<impl Encodable<SearchMediaResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let profile_id = parse_uuid(&req.profile_id, "profile_id")?;
        let query = req.query.trim().to_ascii_lowercase();
        let domain_filter = req.domain.and_then(|d| from_proto_domain(d.as_known()?));
        let page_size = req
            .page
            .as_option()
            .map(|p| p.page_size)
            .filter(|&n| n > 0)
            .unwrap_or(25) as usize;

        let store = self.state.store.read().await;
        let mut items = Vec::new();
        for media in store.dataset.media.values() {
            if let Some(wanted) = domain_filter
                && media.domain != wanted
            {
                continue;
            }
            let title_match = query.is_empty()
                || media.primary_title.to_ascii_lowercase().contains(&query)
                || media
                    .titles
                    .iter()
                    .any(|t| t.value.to_ascii_lowercase().contains(&query));
            if !title_match {
                continue;
            }
            let entry = store
                .dataset
                .libraries
                .get(&profile_id)
                .and_then(|l| l.get(&media.canonical_id));
            items.push(canonical_media_to_proto(
                media,
                profile_id,
                entry,
                Vec::new(),
            ));
        }
        let total = items.len() as u64;
        items.truncate(page_size);

        Ok(Response::new(SearchMediaResponse {
            items,
            page: MessageField::some(PageResponse {
                next_page_token: String::new(),
                total_size: Some(total),
                ..Default::default()
            }),
            ..Default::default()
        }))
    }
}

// ---------------------------------------------------------------------------
// 5. ViewService (Server-evaluated Catalogs, SmartViews, and Shelves)
// ---------------------------------------------------------------------------
impl ViewService for PublicApiHandler {
    async fn get_layout<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, GetLayoutRequest>,
    ) -> ServiceResult<impl Encodable<GetLayoutResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let profile_id = parse_uuid(&req.profile_id, "profile_id")?;
        let items_override = (req.items_per_shelf > 0).then_some(req.items_per_shelf);

        let pres = self.state.presentation.read().await;
        let layout = pres.layouts.get(&req.placement).ok_or_else(|| {
            ConnectError::not_found(format!("placement `{}` not declared", req.placement))
        })?;

        let store = self.state.store.read().await;
        let roles = store
            .profiles
            .get(&profile_id)
            .map(|p| p.roles.clone())
            .unwrap_or_else(|| BTreeSet::from(["viewer".to_string()]));

        let rendered = evaluate_layout(
            layout,
            &pres.shelf_policy,
            &roles,
            &pres.smart_views,
            &store.dataset,
            profile_id,
            items_override,
        )
        .map_err(domain_err_to_connect)?;

        let shelves = rendered
            .into_iter()
            .map(|sh| {
                let items = sh
                    .items
                    .iter()
                    .filter_map(|id| {
                        let media = store.dataset.media.get(id)?;
                        let entry = store
                            .dataset
                            .libraries
                            .get(&profile_id)
                            .and_then(|l| l.get(id));
                        Some(canonical_media_to_proto(
                            media,
                            profile_id,
                            entry,
                            Vec::new(),
                        ))
                    })
                    .collect();
                RenderedShelf {
                    shelf_id: sh.shelf_id,
                    title: sh.title,
                    placement: sh.placement,
                    degraded: sh.degraded,
                    degradation_reason: sh.degradation_reason,
                    items,
                    page: MessageField::some(PageResponse::default()),
                    ..Default::default()
                }
            })
            .collect();

        Ok(Response::new(GetLayoutResponse {
            shelves,
            profile_customization_allowed: pres.shelf_policy.allow_profile_overrides,
            ..Default::default()
        }))
    }

    async fn evaluate_smart_view<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, EvaluateSmartViewRequest>,
    ) -> ServiceResult<impl Encodable<EvaluateSmartViewResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let profile_id = parse_uuid(&req.profile_id, "profile_id")?;
        let pres = self.state.presentation.read().await;
        let view = pres.smart_views.get(&req.view_id).ok_or_else(|| {
            ConnectError::not_found(format!("SmartView `{}` not declared", req.view_id))
        })?;

        let store = self.state.store.read().await;
        let evaluated =
            evaluate_smart_view_in_memory(view, &store.dataset, profile_id, &pres.smart_views)
                .map_err(domain_err_to_connect)?;
        let degraded = view
            .base_catalog_ref
            .as_ref()
            .is_some_and(|c| store.dataset.degraded_catalogs.contains_key(c));

        let items: Vec<ProtoMedia> = evaluated
            .iter()
            .filter_map(|row| {
                let media = store.dataset.media.get(&row.canonical_id)?;
                let entry = store
                    .dataset
                    .libraries
                    .get(&profile_id)
                    .and_then(|l| l.get(&row.canonical_id));
                Some(canonical_media_to_proto(
                    media,
                    profile_id,
                    entry,
                    Vec::new(),
                ))
            })
            .collect();
        let total = items.len() as u64;

        Ok(Response::new(EvaluateSmartViewResponse {
            view_id: view.id.clone(),
            title: view.title.clone(),
            degraded,
            items,
            page: MessageField::some(PageResponse {
                next_page_token: String::new(),
                total_size: Some(total),
                ..Default::default()
            }),
            ..Default::default()
        }))
    }
}

// ---------------------------------------------------------------------------
// 6. PlaybackService
// ---------------------------------------------------------------------------
impl PlaybackService for PublicApiHandler {
    async fn resolve_playback<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, ResolvePlaybackRequest>,
    ) -> ServiceResult<impl Encodable<ResolvePlaybackResponse> + Send + use<'a>> {
        self.state.metrics.playback_resolutions_total.inc();
        let req = request.to_owned_message();
        let _profile_id = parse_uuid(&req.profile_id, "profile_id")?;
        let media_id = parse_uuid(&req.canonical_media_id, "canonical_media_id")?;
        let ep_id = req
            .canonical_episode_id
            .as_deref()
            .map(|raw| parse_uuid(raw, "canonical_episode_id"))
            .transpose()?;

        let (canonical_ref, episode_ref) = {
            let store = self.state.store.read().await;
            let media = store
                .dataset
                .media
                .get(&media_id)
                .ok_or_else(|| ConnectError::not_found("canonical media not found"))?;
            let cref = canonical_ref_to_proto(media);
            let eref = ep_id.and_then(|eid| {
                store
                    .episodes_by_media
                    .get(&media_id)?
                    .iter()
                    .find(|e| e.canonical_episode_id == eid)
                    .map(episode_ref_to_proto)
            });
            (cref, eref)
        };

        // 1. Gather candidates from all healthy `indexer` plugins via ID-first search.
        let mut raw_candidates = Vec::new();
        for plugin in self.state.plugins.by_category("indexer") {
            let pid = plugin.config.id.clone();
            let cref = canonical_ref.clone();
            let eref = episode_ref.clone();
            if let Ok(cands) = self
                .state
                .plugins
                .execute_guarded(&pid, |cfg| async move {
                    let client = IndexerPluginServiceClient::new(HttpClient::plaintext(), cfg);
                    let resp = client
                        .search_by_ids(SearchByIdsRequest {
                            media: MessageField::some(cref),
                            episode: eref.map(MessageField::some).unwrap_or_default(),
                            include_season_packs: true,
                            max_results: 25,
                            ..Default::default()
                        })
                        .await
                        .map_err(|e| e.to_string())?
                        .into_view()
                        .to_owned_message();
                    Ok(resp.candidates)
                })
                .await
            {
                raw_candidates.extend(cands);
            }
        }

        if raw_candidates.is_empty() {
            return Err(ConnectError::not_found(
                "no release candidates returned by configured indexer plugins",
            ));
        }

        // 2. Check candidate availability across configured `source` plugins.
        let source_plugins = self.state.plugins.by_category("source");
        if source_plugins.is_empty() {
            return Err(ConnectError::failed_precondition(
                "no source plugins configured to resolve playback streams",
            ));
        }

        let mut candidate_inputs = Vec::new();
        let mut candidate_map = std::collections::HashMap::new();
        for c in &raw_candidates {
            candidate_map.insert(c.candidate_id.clone(), c.clone());
        }

        for sp in &source_plugins {
            let sp_id = sp.config.id.clone();
            let cands_copy = raw_candidates.clone();
            let eref = episode_ref.clone();
            if let Ok(avail_items) = self
                .state
                .plugins
                .execute_guarded(&sp_id, |cfg| async move {
                    let client = SourcePluginServiceClient::new(HttpClient::plaintext(), cfg);
                    let resp = client
                        .check_availability(CheckAvailabilityRequest {
                            candidates: cands_copy,
                            episode: eref.map(MessageField::some).unwrap_or_default(),
                            ..Default::default()
                        })
                        .await
                        .map_err(|e| e.to_string())?
                        .into_view()
                        .to_owned_message();
                    Ok(resp.items)
                })
                .await
            {
                for item in avail_items {
                    if let Some(raw) = candidate_map.get(&item.candidate_id) {
                        candidate_inputs.push(CandidateInput {
                            candidate_id: raw.candidate_id.clone(),
                            title: raw.title.clone(),
                            protocol: release_protocol_str(raw.protocol.as_known()).into(),
                            size_bytes: raw.size_bytes,
                            availability: from_proto_availability(item.state.as_known()),
                            source_plugin_id: sp_id.clone(),
                        });
                    }
                }
            }
        }

        // 2b. Collect advisory signals from configured `release_intelligence` plugins.
        let mut intel_signals = Vec::new();
        for ip in self.state.plugins.by_category("release_intelligence") {
            let ip_id = ip.config.id.clone();
            let cref = canonical_ref.clone();
            let eref = episode_ref.clone();
            let cands = raw_candidates.clone();
            if let Ok(signals) = self
                .state
                .plugins
                .execute_guarded(&ip_id, |cfg| async move {
                    let client =
                        ReleaseIntelligencePluginServiceClient::new(HttpClient::plaintext(), cfg);
                    let resp = client
                        .analyze_candidates(AnalyzeCandidatesRequest {
                            media: MessageField::some(cref),
                            episode: eref.map(MessageField::some).unwrap_or_default(),
                            candidates: cands,
                            ..Default::default()
                        })
                        .await
                        .map_err(|e| e.to_string())?
                        .into_view()
                        .to_owned_message();
                    Ok(resp.signals)
                })
                .await
            {
                for sig in signals {
                    intel_signals.push(IntelSignal {
                        candidate_id: sig.candidate_id,
                        signal_key: sig.signal_key,
                        score_delta_hint: sig.score_delta_hint,
                        badges: sig.badges,
                    });
                }
            }
        }

        // 3. Apply declarative ranking profile + guardrails (cached_only enforced here!).
        let ranking_profile = self
            .state
            .effective_config
            .config
            .ranking_profiles
            .values()
            .next()
            .cloned()
            .unwrap_or_default();
        let delivery_policy = self
            .state
            .effective_config
            .config
            .delivery_policies
            .values()
            .next()
            .cloned()
            .unwrap_or_default();
        let client_profile = req
            .client
            .as_option()
            .map(client_caps_to_domain)
            .unwrap_or_default();

        let (ranked, prior_decisions) = rank_candidates(
            &candidate_inputs,
            &intel_signals,
            &ranking_profile,
            &client_profile,
            &delivery_policy,
        );
        let winner = ranked.first().ok_or_else(|| {
            ConnectError::failed_precondition(
                "all candidates rejected by declarative ranking_profile guardrails",
            )
        })?;

        let winner_proto_cand = candidate_map
            .get(&winner.candidate.candidate_id)
            .cloned()
            .ok_or_else(|| ConnectError::internal("ranked candidate missing from lookup map"))?;

        // 4. Resolve stream URL from winning source plugin.
        let allow_uncached = !ranking_profile.cached_only;
        let prefer_redirect = delivery_policy.prefer_direct_redirect;
        let resolve_ep = episode_ref.clone();
        let resolved_stream = self
            .state
            .plugins
            .execute_guarded(&winner.candidate.source_plugin_id, |cfg| async move {
                let client = SourcePluginServiceClient::new(HttpClient::plaintext(), cfg);
                let resp = client
                    .resolve_stream(ResolveStreamRequest {
                        candidate: MessageField::some(winner_proto_cand),
                        episode: resolve_ep.map(MessageField::some).unwrap_or_default(),
                        allow_uncached,
                        prefer_direct_redirect: prefer_redirect,
                        raw_payload: Default::default(),
                        ..Default::default()
                    })
                    .await
                    .map_err(|e| e.to_string())?
                    .into_view()
                    .to_owned_message();
                resp.stream
                    .into_option()
                    .ok_or_else(|| "source plugin returned empty stream descriptor".into())
            })
            .await
            .map_err(|e| ConnectError::unavailable(e.to_string()))?;

        // 4b. Probe optional `playback_transform` worker plugin (e.g. `worker-ffmpeg`) if configured.
        let mut worker_snapshot: Option<TransformWorkerSnapshot> = None;
        for wp in self.state.plugins.by_category("playback_transform") {
            let wp_id = wp.config.id.clone();
            if let Ok(Some(caps)) = self
                .state
                .plugins
                .execute_guarded(&wp_id, |cfg| async move {
                    let client =
                        PlaybackTransformPluginServiceClient::new(HttpClient::plaintext(), cfg);
                    let resp = client
                        .get_transform_capabilities(GetTransformCapabilitiesRequest::default())
                        .await
                        .map_err(|e| e.to_string())?
                        .into_view()
                        .to_owned_message();
                    Ok(resp.capabilities.into_option())
                })
                .await
            {
                worker_snapshot = Some(TransformWorkerSnapshot {
                    plugin_id: wp_id,
                    supported_modes: caps
                        .supported_modes
                        .iter()
                        .filter_map(|m| from_proto_delivery_mode(m.as_known()?))
                        .collect(),
                    hardware_accel: caps
                        .hardware_accel
                        .iter()
                        .map(|h| proto_hw_accel_str(h.as_known()).to_string())
                        .collect(),
                    preserves_ass_subtitles: caps.preserves_ass_subtitles,
                    preserves_embedded_fonts: caps.preserves_embedded_fonts,
                    preserves_chapters: caps.preserves_chapters,
                    preserves_hdr_metadata: caps.preserves_hdr_metadata,
                    max_concurrent_sessions: caps.max_concurrent_sessions,
                    active_sessions: caps.active_sessions,
                });
                break;
            }
        }

        // 5. Negotiate delivery mode & capture transparent FallbackTrace.
        let stream_spec = StreamSpec {
            source_plugin_id: winner.candidate.source_plugin_id.clone(),
            container: resolved_stream.container.clone(),
            video_codec: resolved_stream.video_codec.clone(),
            audio_codec: resolved_stream.audio_codec.clone(),
            hdr_profile: proto_hdr_to_str(resolved_stream.hdr_profile.as_known()).into(),
            height: resolved_stream.height,
            supports_direct_redirect: prefer_redirect,
        };

        let trace_record = negotiate_delivery(
            &stream_spec,
            &client_profile,
            &delivery_policy,
            worker_snapshot.as_ref(),
            prior_decisions,
            OffsetDateTime::now_utc(),
        )
        .map_err(domain_err_to_connect)?;

        // 5b. If transform worker was selected, start the transform session out-of-process.
        let mut final_stream = resolved_stream.clone();
        if !trace_record.transform_worker_plugin_id.is_empty() {
            let worker_id = trace_record.transform_worker_plugin_id.clone();
            let src_stream = resolved_stream.clone();
            let client_caps_msg = req.client.clone();
            let limits = TransformPolicyLimits {
                allow_lossless_remux: delivery_policy.allow_lossless_remux,
                allow_audio_transcode: delivery_policy.allow_audio_transcode,
                allow_video_transcode: delivery_policy.allow_video_transcode,
                preserve_ass_subtitles: delivery_policy.preserve_ass_subtitles,
                preserve_hdr_metadata: delivery_policy.preserve_hdr_metadata,
                ..Default::default()
            };
            let started = self
                .state
                .plugins
                .execute_guarded(&worker_id, |cfg| async move {
                    let client =
                        PlaybackTransformPluginServiceClient::new(HttpClient::plaintext(), cfg);
                    let resp = client
                        .start_transform_session(StartTransformSessionRequest {
                            source_stream: MessageField::some(src_stream),
                            client: client_caps_msg,
                            limits: MessageField::some(limits),
                            start_position_seconds: 0.0,
                            ..Default::default()
                        })
                        .await
                        .map_err(|e| e.to_string())?
                        .into_view()
                        .to_owned_message();
                    Ok(resp)
                })
                .await
                .map_err(|e| ConnectError::unavailable(e.to_string()))?;

            final_stream.session_id = started.transform_session_id;
            final_stream.stream_url = started.playlist_or_stream_url;
            final_stream.required_headers = started.headers;
        }

        // 5c. Collect optional subtitles and playback enrichment (best-effort; never blocks playback).
        let mut subtitles = Vec::new();
        for sub_plugin in self.state.plugins.by_category("subtitles") {
            let pid = sub_plugin.config.id.clone();
            let cref = canonical_ref.clone();
            let eref = episode_ref.clone();
            let rel_title = winner.candidate.title.clone();
            if let Ok(tracks) = self
                .state
                .plugins
                .execute_guarded(&pid, |cfg| async move {
                    let client = SubtitlesPluginServiceClient::new(HttpClient::plaintext(), cfg);
                    let resp = client
                        .search_subtitles(SearchSubtitlesRequest {
                            media: MessageField::some(cref),
                            episode: eref.map(MessageField::some).unwrap_or_default(),
                            languages: vec!["en".into()],
                            file_hash: String::new(),
                            release_title: rel_title,
                            ..Default::default()
                        })
                        .await
                        .map_err(|e| e.to_string())?
                        .into_view()
                        .to_owned_message();
                    Ok(resp.tracks)
                })
                .await
            {
                subtitles.extend(tracks);
            }
        }

        let mut segments = Vec::new();
        let mut chapters = Vec::new();
        let mut trickplay = None;
        for enr_plugin in self.state.plugins.by_category("playback_enrichment") {
            let pid = enr_plugin.config.id.clone();
            let cref = canonical_ref.clone();
            let eref = episode_ref.clone();
            let stream_url = final_stream.stream_url.clone();
            if let Ok((segs, chaps, sheet)) = self
                .state
                .plugins
                .execute_guarded(&pid, |cfg| async move {
                    let client =
                        PlaybackEnrichmentPluginServiceClient::new(HttpClient::plaintext(), cfg);
                    let seg_resp = client
                        .get_playback_segments(GetPlaybackSegmentsRequest {
                            media: MessageField::some(cref.clone()),
                            episode: eref.clone().map(MessageField::some).unwrap_or_default(),
                            duration_seconds: None,
                            ..Default::default()
                        })
                        .await
                        .map(|r| r.into_view().to_owned_message().segments)
                        .unwrap_or_default();
                    let chap_resp = client
                        .get_chapters(GetChaptersRequest {
                            media: MessageField::some(cref.clone()),
                            episode: eref.clone().map(MessageField::some).unwrap_or_default(),
                            stream_url,
                            ..Default::default()
                        })
                        .await
                        .map(|r| r.into_view().to_owned_message().chapters)
                        .unwrap_or_default();
                    let tp_resp = client
                        .get_trickplay(GetTrickplayRequest {
                            media: MessageField::some(cref),
                            episode: eref.map(MessageField::some).unwrap_or_default(),
                            ..Default::default()
                        })
                        .await
                        .ok()
                        .and_then(|r| r.into_view().to_owned_message().sheet.into_option());
                    Ok((seg_resp, chap_resp, tp_resp))
                })
                .await
            {
                segments.extend(segs);
                chapters.extend(chaps);
                if trickplay.is_none()
                    && let Some(s) = sheet
                {
                    trickplay = Some(s);
                }
            }
        }

        let proto_trace = FallbackTrace {
            trace_id: trace_record.trace_id.to_string(),
            selected_mode: EnumValue::from(to_proto_delivery_mode(trace_record.selected_mode)),
            selected_source_plugin_id: trace_record.selected_source_plugin_id.clone(),
            transform_worker_plugin_id: trace_record.transform_worker_plugin_id.clone(),
            decisions: trace_record
                .decisions
                .iter()
                .map(|d| FallbackDecision {
                    step: d.step.clone(),
                    candidate_id: d.candidate_id.clone(),
                    outcome: d.outcome.clone(),
                    reason: d.reason.clone(),
                    ..Default::default()
                })
                .collect(),
            evaluated_at: MessageField::some(chrono_to_proto_ts(trace_record.evaluated_at)),
            ..Default::default()
        };
        self.state.record_playback_trace(trace_record).await;

        let fallback_options = ranked
            .iter()
            .skip(1)
            .map(|r| RankedStreamOption {
                option_id: r.candidate.candidate_id.clone(),
                release_title: r.candidate.title.clone(),
                total_score: r.total_score,
                badges: r.badges.clone(),
                availability: EnumValue::from(to_proto_availability(r.candidate.availability)),
                predicted_mode: EnumValue::from(to_proto_delivery_mode(r.predicted_mode)),
                size_bytes: r.candidate.size_bytes,
                ..Default::default()
            })
            .collect();

        Ok(Response::new(ResolvePlaybackResponse {
            primary_stream: MessageField::some(MediaStreamDescriptor {
                delivery_mode: proto_trace.selected_mode,
                ..final_stream
            }),
            fallback_options,
            subtitles,
            segments,
            chapters,
            trickplay: trickplay.map(MessageField::some).unwrap_or_default(),
            trace: MessageField::some(proto_trace),
            ..Default::default()
        }))
    }

    async fn report_playback_progress<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, ReportPlaybackProgressRequest>,
    ) -> ServiceResult<impl Encodable<ReportPlaybackProgressResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let profile_id = parse_uuid(&req.profile_id, "profile_id")?;
        let media_id = parse_uuid(&req.canonical_media_id, "canonical_media_id")?;
        let now = OffsetDateTime::now_utc();

        let auto_marked = req.duration_seconds > 0.0
            && (req.position_seconds / req.duration_seconds) >= AUTO_WATCHED_THRESHOLD_RATIO;

        let mut store = self.state.store.write().await;
        if !req.playback_session_id.is_empty() {
            if req.paused && auto_marked {
                store
                    .active_playback_sessions
                    .remove(&req.playback_session_id);
            } else {
                store
                    .active_playback_sessions
                    .insert(req.playback_session_id);
            }
        }
        store
            .dataset
            .last_watched
            .insert((profile_id, media_id), now);

        if auto_marked
            && let Some(ep_str) = req.canonical_episode_id.as_deref()
            && let Ok(ep_id) = Uuid::parse_str(ep_str)
        {
            let watched_set = store
                .watched_episodes
                .entry((profile_id, media_id))
                .or_default();
            watched_set.insert(ep_id);
            let count = watched_set.len() as u32;
            let entry = store
                .dataset
                .libraries
                .entry(profile_id)
                .or_default()
                .entry(media_id)
                .or_insert_with(|| LibraryEntryState {
                    status: WatchStatus::Watching,
                    progress_count: 0,
                    rewatch_count: 0,
                    score_normalized: None,
                    started_at: Some(now),
                    completed_at: None,
                    notes: String::new(),
                    is_private: false,
                    custom_lists: Vec::new(),
                    updated_at: now,
                });
            entry.progress_count = entry.progress_count.max(count);
            entry.updated_at = now;
        }

        Ok(Response::new(ReportPlaybackProgressResponse {
            auto_marked_watched: auto_marked,
            ..Default::default()
        }))
    }
}

// ---------------------------------------------------------------------------
// 7. WatchTogetherService
// ---------------------------------------------------------------------------
impl WatchTogetherService for PublicApiHandler {
    async fn create_watch_together_room<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, CreateWatchTogetherRoomRequest>,
    ) -> ServiceResult<impl Encodable<CreateWatchTogetherRoomResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let profile_id = parse_uuid(&req.profile_id, "profile_id")?;
        let media_id = parse_uuid(&req.canonical_media_id, "canonical_media_id")?;
        let ep_id = req
            .canonical_episode_id
            .as_deref()
            .map(|s| parse_uuid(s, "canonical_episode_id"))
            .transpose()?;
        let now = OffsetDateTime::now_utc();

        let room = WatchTogetherRoomState::create(profile_id, media_id, ep_id, now);
        let proto = room_to_proto(&room);
        {
            let mut store = self.state.store.write().await;
            store.watch_together_rooms.insert(room.room_id, room);
            self.state
                .metrics
                .active_watch_together_rooms
                .set(store.watch_together_rooms.len() as i64);
        }

        Ok(Response::new(CreateWatchTogetherRoomResponse {
            room: MessageField::some(proto),
            ..Default::default()
        }))
    }

    async fn join_watch_together_room<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, JoinWatchTogetherRoomRequest>,
    ) -> ServiceResult<impl Encodable<JoinWatchTogetherRoomResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let profile_id = parse_uuid(&req.profile_id, "profile_id")?;
        let room_id = parse_uuid(&req.room_id, "room_id")?;
        let now = OffsetDateTime::now_utc();

        let proto = {
            let mut store = self.state.store.write().await;
            let room = store
                .watch_together_rooms
                .get_mut(&room_id)
                .ok_or_else(|| ConnectError::not_found("Watch Together room not found"))?;
            room.join(profile_id, now);
            room_to_proto(room)
        };

        Ok(Response::new(JoinWatchTogetherRoomResponse {
            room: MessageField::some(proto),
            ..Default::default()
        }))
    }

    async fn sync_watch_together_state<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, SyncWatchTogetherStateRequest>,
    ) -> ServiceResult<impl Encodable<SyncWatchTogetherStateResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let profile_id = parse_uuid(&req.profile_id, "profile_id")?;
        let room_id = parse_uuid(&req.room_id, "room_id")?;
        let now = OffsetDateTime::now_utc();

        let (proto, rev) = {
            let mut store = self.state.store.write().await;
            let room = store
                .watch_together_rooms
                .get_mut(&room_id)
                .ok_or_else(|| ConnectError::not_found("Watch Together room not found"))?;
            room.apply_sync(
                profile_id,
                req.playing,
                req.position_seconds,
                req.playback_rate,
                req.expected_revision,
                now,
            )
            .map_err(domain_err_to_connect)?;
            (room_to_proto(room), room.revision)
        };

        let _ = self
            .state
            .event_bus
            .publish(EventEnvelope {
                id: Uuid::now_v7(),
                topic: format!("watch_together:{room_id}"),
                payload: json!({
                    "room_id": room_id,
                    "playing": req.playing,
                    "position_seconds": req.position_seconds,
                    "playback_rate": req.playback_rate,
                    "revision": rev,
                }),
                emitted_at: now,
            })
            .await;

        Ok(Response::new(SyncWatchTogetherStateResponse {
            room: MessageField::some(proto),
            ..Default::default()
        }))
    }

    async fn leave_watch_together_room<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, LeaveWatchTogetherRoomRequest>,
    ) -> ServiceResult<impl Encodable<LeaveWatchTogetherRoomResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let profile_id = parse_uuid(&req.profile_id, "profile_id")?;
        let room_id = parse_uuid(&req.room_id, "room_id")?;
        let now = OffsetDateTime::now_utc();

        let mut store = self.state.store.write().await;
        if let Some(room) = store.watch_together_rooms.get_mut(&room_id)
            && room.leave(profile_id, now) == LeaveOutcome::ClosedEmpty
        {
            store.watch_together_rooms.remove(&room_id);
        }
        self.state
            .metrics
            .active_watch_together_rooms
            .set(store.watch_together_rooms.len() as i64);

        Ok(Response::new(LeaveWatchTogetherRoomResponse::default()))
    }
}

// ---------------------------------------------------------------------------
// Conversion helpers
// ---------------------------------------------------------------------------
fn parse_uuid(raw: &str, field: &str) -> Result<Uuid, ConnectError> {
    Uuid::parse_str(raw)
        .map_err(|_| ConnectError::invalid_argument(format!("invalid UUID for `{field}`")))
}

fn domain_err_to_connect(err: DomainError) -> ConnectError {
    match err {
        DomainError::Forbidden(msg) => ConnectError::permission_denied(msg),
        DomainError::RevisionMismatch { .. } => ConnectError::aborted(err.to_string()),
        DomainError::InvalidSmartView(msg)
        | DomainError::CyclicSmartView(msg)
        | DomainError::DomainViolation(msg) => ConnectError::invalid_argument(msg),
        DomainError::PlaybackUnavailable(msg) => ConnectError::failed_precondition(msg),
        other => ConnectError::internal(other.to_string()),
    }
}

fn resolve_roles_from_groups(state: &CoreState, groups: &[String]) -> BTreeSet<String> {
    let mut roles = BTreeSet::new();
    for g in groups {
        if let Some(mapped) = state
            .effective_config
            .config
            .identity
            .rbac
            .group_mappings
            .get(g)
        {
            roles.extend(mapped.iter().cloned());
        }
    }
    if roles.is_empty() {
        roles.insert("viewer".into());
    }
    roles
}

fn profile_to_proto(state: &CoreState, profile: &ProfileRecord) -> Profile {
    Profile {
        profile_id: profile.profile_id.to_string(),
        user_id: profile.user_id.to_string(),
        name: profile.name.clone(),
        is_default: profile.is_default,
        playback_preferences: MessageField::some(PlaybackPreferences {
            preferred_audio_languages: profile.preferred_audio_languages.clone(),
            preferred_subtitle_languages: profile.preferred_subtitle_languages.clone(),
            auto_skip_intro: profile.auto_skip_intro,
            auto_skip_outro: profile.auto_skip_outro,
            prefer_original_audio: profile.prefer_original_audio,
            ..Default::default()
        }),
        tracker_links: profile
            .tracker_links
            .iter()
            .map(|l| tracker_link_to_proto(state, l))
            .collect(),
        ..Default::default()
    }
}

fn tracker_link_to_proto(state: &CoreState, link: &TrackerLinkInfo) -> TrackerLinkSummary {
    let cfg = state
        .effective_config
        .config
        .library_sync
        .trackers
        .iter()
        .find(|t| t.plugin_id == link.plugin_id);
    let sync_role = match cfg.map(|c| c.sync_role.as_str()) {
        Some("bidirectional") => ProtoSyncRole::SYNC_ROLE_BIDIRECTIONAL,
        Some("push_only") => ProtoSyncRole::SYNC_ROLE_PUSH_ONLY,
        Some("pull_only") => ProtoSyncRole::SYNC_ROLE_PULL_ONLY,
        _ => ProtoSyncRole::SYNC_ROLE_UNSPECIFIED,
    };
    let domains = cfg
        .map(|c| {
            c.domains
                .iter()
                .filter_map(|d| MediaDomain::parse(d).ok())
                .map(|d| EnumValue::from(to_proto_domain(d)))
                .collect()
        })
        .unwrap_or_default();

    TrackerLinkSummary {
        plugin_id: link.plugin_id.clone(),
        account_handle: link.account_handle.clone(),
        sync_role: EnumValue::from(sync_role),
        domains,
        declaratively_managed: link.declaratively_managed,
        last_synced_at: link
            .last_synced_at
            .map(chrono_to_proto_ts)
            .map(MessageField::some)
            .unwrap_or_default(),
        ..Default::default()
    }
}

fn canonical_ref_to_proto(media: &CanonicalMedia) -> CanonicalRef {
    CanonicalRef {
        canonical_id: media.canonical_id.to_string(),
        domain: EnumValue::from(to_proto_domain(media.domain)),
        external_ids: media
            .external_ids
            .iter()
            .map(|e| ProtoExternalId {
                provider: e.provider.clone(),
                domain: EnumValue::from(to_proto_domain(e.domain)),
                value: e.value.clone(),
                confidence: e.confidence,
                source_plugin_id: e.source_plugin_id.clone(),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    }
}

fn canonical_media_to_proto(
    media: &CanonicalMedia,
    profile_id: Uuid,
    entry: Option<&LibraryEntryState>,
    watched_episode_ids: Vec<String>,
) -> ProtoMedia {
    let cref = canonical_ref_to_proto(media);
    let anime_format = match media.anime_format {
        Some(AnimeFormat::Tv) => ProtoAnimeFormat::ANIME_FORMAT_TV,
        Some(AnimeFormat::Movie) => ProtoAnimeFormat::ANIME_FORMAT_MOVIE,
        Some(AnimeFormat::Ova) => ProtoAnimeFormat::ANIME_FORMAT_OVA,
        Some(AnimeFormat::Ona) => ProtoAnimeFormat::ANIME_FORMAT_ONA,
        Some(AnimeFormat::Special) => ProtoAnimeFormat::ANIME_FORMAT_SPECIAL,
        Some(AnimeFormat::Music) => ProtoAnimeFormat::ANIME_FORMAT_MUSIC,
        None => ProtoAnimeFormat::ANIME_FORMAT_UNSPECIFIED,
    };
    let release_status = match media.release_status {
        ReleaseStatus::Releasing => ProtoReleaseStatus::RELEASE_STATUS_RELEASING,
        ReleaseStatus::Finished => ProtoReleaseStatus::RELEASE_STATUS_FINISHED,
        ReleaseStatus::NotYetReleased => ProtoReleaseStatus::RELEASE_STATUS_NOT_YET_RELEASED,
        ReleaseStatus::Cancelled => ProtoReleaseStatus::RELEASE_STATUS_CANCELLED,
        ReleaseStatus::Hiatus => ProtoReleaseStatus::RELEASE_STATUS_HIATUS,
        ReleaseStatus::Unknown => ProtoReleaseStatus::RELEASE_STATUS_UNSPECIFIED,
    };

    let mut titles: Vec<ProtoLocalizedText> = media
        .titles
        .iter()
        .map(|t| ProtoLocalizedText {
            language: t.language.clone(),
            value: t.value.clone(),
            ..Default::default()
        })
        .collect();
    if titles.is_empty() {
        titles.push(ProtoLocalizedText {
            language: "en".into(),
            value: media.primary_title.clone(),
            ..Default::default()
        });
    }

    let metadata = MediaMetadata {
        domain: EnumValue::from(to_proto_domain(media.domain)),
        external_ids: cref.external_ids.clone(),
        anime_format: EnumValue::from(anime_format),
        release_status: EnumValue::from(release_status),
        titles,
        synopses: media
            .synopses
            .iter()
            .map(|s| ProtoLocalizedText {
                language: s.language.clone(),
                value: s.value.clone(),
                ..Default::default()
            })
            .collect(),
        release_year: media.release_year,
        started_at: media
            .started_at
            .map(chrono_to_proto_ts)
            .map(MessageField::some)
            .unwrap_or_default(),
        ended_at: media
            .ended_at
            .map(chrono_to_proto_ts)
            .map(MessageField::some)
            .unwrap_or_default(),
        total_episodes: media.total_episodes,
        runtime_seconds: media.runtime_seconds,
        genres: media.genres.clone(),
        tags: media.tags.clone(),
        studios: media.studios.clone(),
        community_score: media.community_score,
        artwork: media
            .artwork
            .iter()
            .map(|a| ProtoArtwork {
                kind: a.kind.clone(),
                url: a.url.clone(),
                width: a.width,
                height: a.height,
                language: a.language.clone(),
                source_plugin_id: a.source_plugin_id.clone(),
                ..Default::default()
            })
            .collect(),
        is_adult: media.is_adult,
        ..Default::default()
    };

    let proto_entry =
        entry.map(|e| library_entry_to_proto(profile_id, cref.clone(), e, watched_episode_ids));

    ProtoMedia {
        r#ref: MessageField::some(cref),
        metadata: MessageField::some(metadata),
        profile_entry: proto_entry.map(MessageField::some).unwrap_or_default(),
        ..Default::default()
    }
}

fn episode_ref_to_proto(ep: &CanonicalEpisode) -> EpisodeRef {
    let kind = match ep.kind {
        EpisodeKind::Regular => ProtoEpisodeKind::EPISODE_KIND_REGULAR,
        EpisodeKind::Special => ProtoEpisodeKind::EPISODE_KIND_SPECIAL,
        EpisodeKind::Credit => ProtoEpisodeKind::EPISODE_KIND_CREDIT,
        EpisodeKind::Trailer => ProtoEpisodeKind::EPISODE_KIND_TRAILER,
        EpisodeKind::Parody => ProtoEpisodeKind::EPISODE_KIND_PARODY,
        EpisodeKind::Other => ProtoEpisodeKind::EPISODE_KIND_OTHER,
    };
    EpisodeRef {
        canonical_episode_id: ep.canonical_episode_id.to_string(),
        canonical_media_id: ep.canonical_media_id.to_string(),
        kind: EnumValue::from(kind),
        season_number: ep.season_number,
        episode_number: ep.episode_number,
        absolute_number: ep.absolute_number,
        ..Default::default()
    }
}

fn episode_to_proto(ep: &CanonicalEpisode) -> EpisodeMetadata {
    EpisodeMetadata {
        episode_ref: MessageField::some(episode_ref_to_proto(ep)),
        titles: ep
            .titles
            .iter()
            .map(|t| ProtoLocalizedText {
                language: t.language.clone(),
                value: t.value.clone(),
                ..Default::default()
            })
            .collect(),
        aired_at: ep
            .aired_at
            .map(chrono_to_proto_ts)
            .map(MessageField::some)
            .unwrap_or_default(),
        runtime_seconds: ep.runtime_seconds,
        ..Default::default()
    }
}

fn library_entry_to_proto(
    profile_id: Uuid,
    media: CanonicalRef,
    state: &LibraryEntryState,
    watched_episode_ids: Vec<String>,
) -> LibraryEntry {
    LibraryEntry {
        profile_id: profile_id.to_string(),
        media: MessageField::some(media),
        status: EnumValue::from(to_proto_watch_status(state.status)),
        progress_count: state.progress_count,
        watched_episode_ids,
        rewatch_count: state.rewatch_count,
        score_normalized: state.score_normalized.map(u32::from),
        started_at: state
            .started_at
            .map(chrono_to_proto_ts)
            .map(MessageField::some)
            .unwrap_or_default(),
        completed_at: state
            .completed_at
            .map(chrono_to_proto_ts)
            .map(MessageField::some)
            .unwrap_or_default(),
        updated_at: MessageField::some(chrono_to_proto_ts(state.updated_at)),
        notes: state.notes.clone(),
        is_private: state.is_private,
        custom_lists: state.custom_lists.clone(),
        ..Default::default()
    }
}

fn room_to_proto(room: &WatchTogetherRoomState) -> WatchTogetherRoom {
    WatchTogetherRoom {
        room_id: room.room_id.to_string(),
        host_profile_id: room.host_profile_id.to_string(),
        media: MessageField::some(CanonicalRef {
            canonical_id: room.canonical_media_id.to_string(),
            ..Default::default()
        }),
        episode: room
            .canonical_episode_id
            .map(|eid| {
                MessageField::some(EpisodeRef {
                    canonical_episode_id: eid.to_string(),
                    canonical_media_id: room.canonical_media_id.to_string(),
                    ..Default::default()
                })
            })
            .unwrap_or_default(),
        playing: room.playing,
        position_seconds: room.position_seconds,
        playback_rate: room.playback_rate,
        revision: room.revision,
        state_timestamp: MessageField::some(chrono_to_proto_ts(room.state_timestamp)),
        participant_profile_ids: room.participants.iter().map(ToString::to_string).collect(),
        ..Default::default()
    }
}

fn to_proto_watch_status(status: WatchStatus) -> ProtoWatchStatus {
    match status {
        WatchStatus::Watching => ProtoWatchStatus::WATCH_STATUS_WATCHING,
        WatchStatus::Rewatching => ProtoWatchStatus::WATCH_STATUS_REWATCHING,
        WatchStatus::Paused => ProtoWatchStatus::WATCH_STATUS_PAUSED,
        WatchStatus::Completed => ProtoWatchStatus::WATCH_STATUS_COMPLETED,
        WatchStatus::PlanToWatch => ProtoWatchStatus::WATCH_STATUS_PLAN_TO_WATCH,
        WatchStatus::Dropped => ProtoWatchStatus::WATCH_STATUS_DROPPED,
    }
}

fn from_proto_watch_status(status: ProtoWatchStatus) -> Option<WatchStatus> {
    match status {
        ProtoWatchStatus::WATCH_STATUS_WATCHING => Some(WatchStatus::Watching),
        ProtoWatchStatus::WATCH_STATUS_REWATCHING => Some(WatchStatus::Rewatching),
        ProtoWatchStatus::WATCH_STATUS_PAUSED => Some(WatchStatus::Paused),
        ProtoWatchStatus::WATCH_STATUS_COMPLETED => Some(WatchStatus::Completed),
        ProtoWatchStatus::WATCH_STATUS_PLAN_TO_WATCH => Some(WatchStatus::PlanToWatch),
        ProtoWatchStatus::WATCH_STATUS_DROPPED => Some(WatchStatus::Dropped),
        ProtoWatchStatus::WATCH_STATUS_UNSPECIFIED => None,
    }
}

fn from_proto_domain(domain: ProtoMediaDomain) -> Option<MediaDomain> {
    match domain {
        ProtoMediaDomain::MEDIA_DOMAIN_ANIME => Some(MediaDomain::Anime),
        ProtoMediaDomain::MEDIA_DOMAIN_SHOW => Some(MediaDomain::Show),
        ProtoMediaDomain::MEDIA_DOMAIN_MOVIE => Some(MediaDomain::Movie),
        ProtoMediaDomain::MEDIA_DOMAIN_UNSPECIFIED => None,
    }
}

fn release_protocol_str(proto: Option<ReleaseProtocol>) -> &'static str {
    match proto {
        Some(ReleaseProtocol::RELEASE_PROTOCOL_BITTORRENT) => "bittorrent",
        Some(ReleaseProtocol::RELEASE_PROTOCOL_USENET_NZB) => "usenet_nzb",
        Some(ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT) => "http_direct",
        Some(ReleaseProtocol::RELEASE_PROTOCOL_STORAGE_PATH) => "storage_path",
        _ => "unknown",
    }
}

fn from_proto_availability(state: Option<AvailabilityState>) -> CandidateAvailabilityState {
    match state {
        Some(AvailabilityState::AVAILABILITY_STATE_INSTANT_CACHED) => {
            CandidateAvailabilityState::InstantCached
        }
        Some(AvailabilityState::AVAILABILITY_STATE_ON_DEMAND_STREAMABLE) => {
            CandidateAvailabilityState::OnDemandStreamable
        }
        Some(AvailabilityState::AVAILABILITY_STATE_UNCACHED_DOWNLOAD_REQUIRED) => {
            CandidateAvailabilityState::UncachedDownloadRequired
        }
        _ => CandidateAvailabilityState::Unavailable,
    }
}

fn to_proto_availability(state: CandidateAvailabilityState) -> AvailabilityState {
    match state {
        CandidateAvailabilityState::InstantCached => {
            AvailabilityState::AVAILABILITY_STATE_INSTANT_CACHED
        }
        CandidateAvailabilityState::OnDemandStreamable => {
            AvailabilityState::AVAILABILITY_STATE_ON_DEMAND_STREAMABLE
        }
        CandidateAvailabilityState::UncachedDownloadRequired => {
            AvailabilityState::AVAILABILITY_STATE_UNCACHED_DOWNLOAD_REQUIRED
        }
        CandidateAvailabilityState::Unavailable => {
            AvailabilityState::AVAILABILITY_STATE_UNAVAILABLE
        }
    }
}

fn proto_hdr_to_str(hdr: Option<ProtoHdrProfile>) -> &'static str {
    match hdr {
        Some(ProtoHdrProfile::HDR_PROFILE_HDR10) => "hdr10",
        Some(ProtoHdrProfile::HDR_PROFILE_HDR10_PLUS) => "hdr10_plus",
        Some(ProtoHdrProfile::HDR_PROFILE_DOLBY_VISION) => "dolby_vision",
        Some(ProtoHdrProfile::HDR_PROFILE_HLG) => "hlg",
        _ => "sdr",
    }
}

fn from_proto_delivery_mode(mode: ProtoDeliveryMode) -> Option<DeliveryMode> {
    match mode {
        ProtoDeliveryMode::DELIVERY_MODE_DIRECT_REDIRECT => Some(DeliveryMode::DirectRedirect),
        ProtoDeliveryMode::DELIVERY_MODE_DIRECT_STREAM => Some(DeliveryMode::DirectStream),
        ProtoDeliveryMode::DELIVERY_MODE_LOSSLESS_REMUX => Some(DeliveryMode::LosslessRemux),
        ProtoDeliveryMode::DELIVERY_MODE_AUDIO_TRANSCODE => Some(DeliveryMode::AudioTranscode),
        ProtoDeliveryMode::DELIVERY_MODE_VIDEO_TRANSCODE => Some(DeliveryMode::VideoTranscode),
        ProtoDeliveryMode::DELIVERY_MODE_UNSPECIFIED => None,
    }
}

fn proto_hw_accel_str(hw: Option<ProtoHwAccelKind>) -> &'static str {
    match hw {
        Some(ProtoHwAccelKind::HARDWARE_ACCEL_KIND_QSV) => "qsv",
        Some(ProtoHwAccelKind::HARDWARE_ACCEL_KIND_VAAPI) => "vaapi",
        Some(ProtoHwAccelKind::HARDWARE_ACCEL_KIND_NVENC) => "nvenc",
        _ => "none",
    }
}

fn client_caps_to_domain(
    caps: &suyori_contracts::suyori::common::v1::ClientCapabilities,
) -> ClientProfile {
    ClientProfile {
        direct_containers: caps.direct_containers.clone(),
        video_codecs: caps.video_codecs.clone(),
        audio_codecs: caps.audio_codecs.clone(),
        subtitle_formats: caps.subtitle_formats.clone(),
        hdr_profiles: caps
            .hdr_profiles
            .iter()
            .map(|h| proto_hdr_to_str(h.as_known()).to_string())
            .collect(),
        max_height: caps.max_height,
        supports_direct_redirect: caps.supports_direct_redirect,
    }
}
