//! `suyori.api.v1.ProfileService` — strictly scoped to `caller.user_id` with AEAD-encrypted
//! external tracker OAuth credentials persisted in PostgreSQL.

use std::sync::Arc;

use suyori_contracts::buffa::MessageField;
use suyori_contracts::connectrpc::{
    ConnectError, Encodable, RequestContext, Response, ServiceRequest, ServiceResult,
};
use suyori_contracts::suyori::api::v1::{
    CompleteProfileTrackerOAuthRequest, CompleteProfileTrackerOAuthResponse, CreateProfileRequest,
    CreateProfileResponse, DeleteProfileRequest, DeleteProfileResponse, ListProfilesRequest,
    ListProfilesResponse, ProfileService, StartProfileTrackerOAuthRequest,
    StartProfileTrackerOAuthResponse, UnlinkProfileTrackerRequest, UnlinkProfileTrackerResponse,
    UpdatePlaybackPreferencesRequest, UpdatePlaybackPreferencesResponse, UpdateProfileRequest,
    UpdateProfileResponse,
};
use suyori_contracts::suyori::plugin::v1::{
    ExchangeTrackerOAuthRequest, LibraryPluginServiceClient, StartTrackerOAuthRequest,
};
use time::{Duration, OffsetDateTime};
use uuid::Uuid;

use crate::auth_ctx::{require_caller, require_owned_profile};
use crate::registry::PluginRegistry;
use crate::state::CoreState;
use crate::store::{
    ProfileRecord, StoredTrackerLink, TrackerOAuthState, TrackerTokenSecret, generate_random_token,
};

use super::conversions::profile_to_proto;

/// ConnectRPC `ProfileService` handler.
pub struct ProfileServiceImpl {
    pub(crate) state: Arc<CoreState>,
}

impl ProfileServiceImpl {
    pub(crate) fn new(state: Arc<CoreState>) -> Self {
        Self { state }
    }
}

impl ProfileService for ProfileServiceImpl {
    async fn update_profile<'a>(
        &'a self,
        ctx: RequestContext,
        _request: ServiceRequest<'_, UpdateProfileRequest>,
    ) -> ServiceResult<impl Encodable<UpdateProfileResponse> + Send + use<'a>> {
        require_caller(&self.state, &ctx).await?;
        Err::<Response<UpdateProfileResponse>, _>(ConnectError::unimplemented(
            "profile updates unavailable",
        ))
    }

    async fn delete_profile<'a>(
        &'a self,
        ctx: RequestContext,
        _request: ServiceRequest<'_, DeleteProfileRequest>,
    ) -> ServiceResult<impl Encodable<DeleteProfileResponse> + Send + use<'a>> {
        require_caller(&self.state, &ctx).await?;
        Err::<Response<DeleteProfileResponse>, _>(ConnectError::unimplemented(
            "profile deletion unavailable",
        ))
    }

    async fn list_profiles<'a>(
        &'a self,
        ctx: RequestContext,
        _request: ServiceRequest<'_, ListProfilesRequest>,
    ) -> ServiceResult<impl Encodable<ListProfilesResponse> + Send + use<'a>> {
        let caller = require_caller(&self.state, &ctx).await?;
        let profiles = self
            .state
            .store
            .list_profiles_for_user(caller.user_id)
            .await
            .map_err(|e| ConnectError::internal(format!("failed listing profiles: {e}")))?;

        Ok(Response::new(ListProfilesResponse {
            profiles: profiles
                .iter()
                .map(|p| profile_to_proto(&self.state, p))
                .collect(),
            ..Default::default()
        }))
    }

    async fn create_profile<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, CreateProfileRequest>,
    ) -> ServiceResult<impl Encodable<CreateProfileResponse> + Send + use<'a>> {
        let caller = require_caller(&self.state, &ctx).await?;
        let req = request.to_owned_message();
        let name = req.name.trim();
        if name.is_empty() {
            return Err(ConnectError::invalid_argument(
                "profile name must not be empty",
            ));
        }

        let existing = self
            .state
            .store
            .list_profiles_for_user(caller.user_id)
            .await
            .map_err(|e| ConnectError::internal(format!("failed listing profiles: {e}")))?;

        // Enforce RBAC max_profiles limit when roles are configured.
        if !existing.is_empty() && !caller.roles.is_empty() {
            let max_allowed = caller
                .roles
                .iter()
                .filter_map(|r| {
                    self.state
                        .effective_config
                        .config
                        .identity
                        .rbac
                        .roles
                        .get(r)
                })
                .filter(|cfg| cfg.multi_profile)
                .map(|cfg| cfg.max_profiles)
                .max()
                .unwrap_or(1);
            if existing.len() >= max_allowed as usize {
                return Err(ConnectError::permission_denied(format!(
                    "profile limit ({max_allowed}) reached for current role"
                )));
            }
        }

        let rec = ProfileRecord {
            profile_id: Uuid::now_v7(),
            user_id: caller.user_id,
            name: name.to_owned(),
            is_default: existing.is_empty(),
            roles: caller.roles.clone(),
            preferred_audio_languages: vec!["ja".into(), "en".into()],
            preferred_subtitle_languages: vec!["en".into()],
            auto_skip_intro: false,
            auto_skip_outro: false,
            prefer_original_audio: true,
            tracker_links: Vec::new(),
        };

        let saved = self
            .state
            .store
            .upsert_profile(rec)
            .await
            .map_err(|e| ConnectError::internal(format!("failed creating profile: {e}")))?;

        Ok(Response::new(CreateProfileResponse {
            profile: MessageField::some(profile_to_proto(&self.state, &saved)),
            ..Default::default()
        }))
    }

    async fn update_playback_preferences<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, UpdatePlaybackPreferencesRequest>,
    ) -> ServiceResult<impl Encodable<UpdatePlaybackPreferencesResponse> + Send + use<'a>> {
        let caller = require_caller(&self.state, &ctx).await?;
        let req = request.to_owned_message();
        let mut profile = require_owned_profile(&self.state, &caller, &req.profile_id).await?;

        if let Some(prefs) = req.preferences.into_option() {
            profile.preferred_audio_languages = prefs.preferred_audio_languages;
            profile.preferred_subtitle_languages = prefs.preferred_subtitle_languages;
            profile.auto_skip_intro = prefs.auto_skip_intro;
            profile.auto_skip_outro = prefs.auto_skip_outro;
            profile.prefer_original_audio = prefs.prefer_original_audio;
        }

        let saved = self
            .state
            .store
            .upsert_profile(profile)
            .await
            .map_err(|e| ConnectError::internal(format!("failed updating preferences: {e}")))?;

        Ok(Response::new(UpdatePlaybackPreferencesResponse {
            profile: MessageField::some(profile_to_proto(&self.state, &saved)),
            ..Default::default()
        }))
    }

    async fn start_profile_tracker_o_auth<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, StartProfileTrackerOAuthRequest>,
    ) -> ServiceResult<impl Encodable<StartProfileTrackerOAuthResponse> + Send + use<'a>> {
        let caller = require_caller(&self.state, &ctx).await?;
        if !self
            .state
            .effective_config
            .config
            .identity
            .self_service_tracker_oauth
        {
            return Err(ConnectError::permission_denied(
                "self-service tracker OAuth is disabled by server configuration",
            ));
        }

        let req = request.to_owned_message();
        let profile = require_owned_profile(&self.state, &caller, &req.profile_id).await?;
        let plugin_id = req.plugin_id.trim().to_owned();
        if plugin_id.is_empty() {
            return Err(ConnectError::invalid_argument(
                "plugin_id must not be empty",
            ));
        }

        let state_token = generate_random_token(24);
        let redirect_uri = req.redirect_uri.clone();
        self.state
            .store
            .save_tracker_oauth_state(TrackerOAuthState {
                state: state_token.clone(),
                profile_id: profile.profile_id,
                user_id: caller.user_id,
                plugin_id: plugin_id.clone(),
                redirect_uri: redirect_uri.clone(),
                expires_at: OffsetDateTime::now_utc() + Duration::minutes(15),
            })
            .await
            .map_err(|e| {
                ConnectError::internal(format!("failed saving tracker OAuth state: {e}"))
            })?;

        let state_copy = state_token.clone();
        let authorization_url = self
            .state
            .plugins
            .execute_guarded(&plugin_id, |cfg| async move {
                let http = PluginRegistry::http_client_for(&cfg)?;
                let client = LibraryPluginServiceClient::new(http, cfg);
                let resp = client
                    .start_tracker_o_auth(StartTrackerOAuthRequest {
                        redirect_uri,
                        state: state_copy,
                        ..Default::default()
                    })
                    .await
                    .map_err(|e| e.to_string())?;
                Ok(resp.into_view().to_owned_message().authorization_url)
            })
            .await
            .map_err(|e| {
                ConnectError::unavailable(format!("library plugin StartTrackerOAuth failed: {e}"))
            })?;

        Ok(Response::new(StartProfileTrackerOAuthResponse {
            authorization_url,
            state: state_token,
            ..Default::default()
        }))
    }

    async fn complete_profile_tracker_o_auth<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, CompleteProfileTrackerOAuthRequest>,
    ) -> ServiceResult<impl Encodable<CompleteProfileTrackerOAuthResponse> + Send + use<'a>> {
        let caller = require_caller(&self.state, &ctx).await?;
        let req = request.to_owned_message();
        let profile = require_owned_profile(&self.state, &caller, &req.profile_id).await?;

        let pending = self
            .state
            .store
            .take_tracker_oauth_state(req.state.trim())
            .await
            .map_err(|e| {
                ConnectError::internal(format!("failed loading tracker OAuth state: {e}"))
            })?
            .ok_or_else(|| {
                ConnectError::invalid_argument(
                    "invalid, expired, or already-used tracker OAuth state",
                )
            })?;

        if pending.user_id != caller.user_id || pending.profile_id != profile.profile_id {
            return Err(ConnectError::permission_denied(
                "tracker OAuth state does not belong to this profile",
            ));
        }

        let plugin_id = pending.plugin_id.clone();
        let code = req.code.clone();
        let redirect_uri = if req.redirect_uri.trim().is_empty() {
            pending.redirect_uri.clone()
        } else {
            req.redirect_uri.clone()
        };

        let exchanged = self
            .state
            .plugins
            .execute_guarded(&plugin_id, |cfg| async move {
                let http = PluginRegistry::http_client_for(&cfg)?;
                let client = LibraryPluginServiceClient::new(http, cfg);
                let resp = client
                    .exchange_tracker_o_auth(ExchangeTrackerOAuthRequest {
                        code,
                        redirect_uri,
                        ..Default::default()
                    })
                    .await
                    .map_err(|e| e.to_string())?;
                Ok(resp.into_view().to_owned_message())
            })
            .await
            .map_err(|e| {
                ConnectError::unavailable(format!(
                    "library plugin ExchangeTrackerOAuth failed: {e}"
                ))
            })?;

        let auth_ctx = exchanged.auth.into_option().ok_or_else(|| {
            ConnectError::unavailable("library plugin returned empty auth context")
        })?;

        let secret = TrackerTokenSecret {
            access_token: auth_ctx.access_token,
            refresh_token: (!auth_ctx.refresh_token.trim().is_empty())
                .then_some(auth_ctx.refresh_token),
            expires_at_unix: auth_ctx.expires_at.as_option().map(|t| t.seconds),
        };
        let plaintext = serde_json::to_vec(&secret)
            .map_err(|e| ConnectError::internal(format!("failed serializing tokens: {e}")))?;
        let aad = format!("tracker:{}:{plugin_id}", profile.profile_id);
        let (encrypted_tokens_aead, aead_nonce) = self
            .state
            .secrets
            .cipher
            .encrypt(&plaintext, aad.as_bytes())
            .map_err(ConnectError::internal)?;

        let account_handle = if auth_ctx.account_handle.trim().is_empty() {
            plugin_id.clone()
        } else {
            auth_ctx.account_handle
        };

        self.state
            .store
            .upsert_tracker_link(StoredTrackerLink {
                profile_id: profile.profile_id,
                plugin_id: plugin_id.clone(),
                account_handle: account_handle.clone(),
                encrypted_tokens_aead,
                aead_nonce,
                declaratively_managed: false,
                last_watermark: None,
                last_synced_at: None,
            })
            .await
            .map_err(|e| ConnectError::internal(format!("failed persisting tracker link: {e}")))?;

        let updated_profile = self
            .state
            .store
            .get_owned_profile(profile.profile_id, caller.user_id)
            .await
            .map_err(|e| ConnectError::internal(format!("failed reloading profile: {e}")))?
            .ok_or_else(|| ConnectError::not_found("profile not found"))?;
        let proto = profile_to_proto(&self.state, &updated_profile);
        let link = proto
            .tracker_links
            .into_iter()
            .find(|l| l.plugin_id == plugin_id)
            .ok_or_else(|| ConnectError::internal("persisted tracker link missing"))?;

        Ok(Response::new(CompleteProfileTrackerOAuthResponse {
            link: MessageField::some(link),
            ..Default::default()
        }))
    }

    async fn unlink_profile_tracker<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, UnlinkProfileTrackerRequest>,
    ) -> ServiceResult<impl Encodable<UnlinkProfileTrackerResponse> + Send + use<'a>> {
        let caller = require_caller(&self.state, &ctx).await?;
        let req = request.to_owned_message();
        let profile = require_owned_profile(&self.state, &caller, &req.profile_id).await?;
        self.state
            .store
            .delete_tracker_link(profile.profile_id, req.plugin_id.trim())
            .await
            .map_err(|e| ConnectError::internal(format!("failed unlinking tracker: {e}")))?;

        Ok(Response::new(UnlinkProfileTrackerResponse::default()))
    }
}
