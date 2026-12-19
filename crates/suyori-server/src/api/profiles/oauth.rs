//! Tracker links are owned by a single authenticated profile.

use super::*;
use crate::registry::PluginRegistry;
use crate::store::{
    StoredTrackerLink, TrackerOAuthState, TrackerTokenSecret, generate_random_token,
};
use suyori_contracts::suyori::plugin::v1::{
    ExchangeTrackerOAuthRequest, LibraryPluginServiceClient, StartTrackerOAuthRequest,
};
use time::{Duration, OffsetDateTime};

impl ProfileServiceImpl {
    pub(super) async fn start_oauth<'a>(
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

    pub(super) async fn complete_oauth<'a>(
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
            .upsert_owned_tracker_link(
                caller.user_id,
                StoredTrackerLink {
                    profile_id: profile.profile_id,
                    plugin_id: plugin_id.clone(),
                    account_handle: account_handle.clone(),
                    encrypted_tokens_aead,
                    aead_nonce,
                    declaratively_managed: false,
                    last_watermark: None,
                    last_synced_at: None,
                },
            )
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

    pub(super) async fn unlink<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, UnlinkProfileTrackerRequest>,
    ) -> ServiceResult<impl Encodable<UnlinkProfileTrackerResponse> + Send + use<'a>> {
        let caller = require_caller(&self.state, &ctx).await?;
        let req = request.to_owned_message();
        let profile = require_owned_profile(&self.state, &caller, &req.profile_id).await?;
        self.state
            .store
            .delete_tracker_link(caller.user_id, profile.profile_id, req.plugin_id.trim())
            .await
            .map_err(|e| ConnectError::internal(format!("failed unlinking tracker: {e}")))?;

        Ok(Response::new(UnlinkProfileTrackerResponse::default()))
    }
}
