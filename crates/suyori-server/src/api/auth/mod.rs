//! `suyori.api.v1.AuthService` — OIDC PKCE + nonce, Device Flow, revocable PostgreSQL sessions, and SCIM 2.0.

mod scim;

pub use scim::handle_scim_http;

use std::sync::Arc;

use suyori_config::ProvisioningMode;
use suyori_contracts::buffa::MessageField;
use suyori_contracts::connectrpc::{
    ConnectError, Encodable, RequestContext, Response, ServiceRequest, ServiceResult,
};
use suyori_contracts::suyori::api::v1::{
    AuthProviderInfo, AuthService, BeginDeviceLoginRequest, BeginDeviceLoginResponse,
    BeginLoginRequest, BeginLoginResponse, FinishLoginRequest, FinishLoginResponse,
    GetCurrentUserRequest, GetCurrentUserResponse, ListAuthProvidersRequest,
    ListAuthProvidersResponse, LogoutRequest, LogoutResponse, PollDeviceLoginRequest,
    PollDeviceLoginResponse, RefreshSessionRequest, RefreshSessionResponse, SessionTokens,
};
use suyori_contracts::suyori::plugin::v1::{
    CompleteAuthorizationRequest, GetIdentityCapabilitiesRequest, IdentityPluginServiceClient,
    IdentityPrincipal, PollDeviceFlowRequest, StartAuthorizationRequest, StartDeviceFlowRequest,
};
use time::{Duration, OffsetDateTime};
use uuid::Uuid;

use crate::auth_ctx::{build_clear_session_cookie, build_session_set_cookie, require_caller};
use crate::registry::{PluginRegistry, chrono_to_proto_ts};
use crate::state::CoreState;
use crate::store::{
    OidcAuthState, ProfileRecord, SessionRecord, UserRecord, generate_random_token, hash_token,
};

use super::conversions::user_to_proto;

/// ConnectRPC `AuthService` handler.
pub struct AuthServiceImpl {
    pub(crate) state: Arc<CoreState>,
}

impl AuthServiceImpl {
    pub(crate) fn new(state: Arc<CoreState>) -> Self {
        Self { state }
    }

    async fn resolve_identity_plugin_id(&self, requested: &str) -> Result<String, ConnectError> {
        let trimmed = requested.trim();
        if !trimmed.is_empty() {
            return Ok(trimmed.to_owned());
        }
        if let Some(def) = &self
            .state
            .effective_config
            .config
            .identity
            .default_provider_plugin_id
        {
            return Ok(def.clone());
        }
        self.state
            .plugins
            .by_category("identity")
            .into_iter()
            .next()
            .map(|e| e.config.id.clone())
            .ok_or_else(|| ConnectError::failed_precondition("no identity plugin configured"))
    }

    async fn provision_and_issue_session(
        &self,
        plugin_id: &str,
        principal: &IdentityPrincipal,
        idp_refresh_token: Option<&str>,
    ) -> Result<(SessionTokens, UserRecord, String), ConnectError> {
        if principal.external_subject.trim().is_empty() {
            return Err(ConnectError::unauthenticated(
                "identity plugin returned principal without external_subject",
            ));
        }
        if !principal.active {
            return Err(ConnectError::permission_denied(
                "authenticated principal is marked inactive",
            ));
        }

        let roles = self.state.resolve_roles_from_groups(&principal.groups);
        let username = if principal.username.trim().is_empty() {
            principal.external_subject.clone()
        } else {
            principal.username.clone()
        };
        let display_name = if principal.display_name.trim().is_empty() {
            username.clone()
        } else {
            principal.display_name.clone()
        };

        let user = match self
            .state
            .effective_config
            .config
            .identity
            .provisioning_mode
        {
            ProvisioningMode::Jit => self
                .state
                .store
                .upsert_user(
                    plugin_id,
                    &principal.external_subject,
                    &username,
                    &display_name,
                    &principal.email,
                    true,
                    &roles,
                )
                .await
                .map_err(|e| ConnectError::internal(format!("failed provisioning user: {e}")))?,
            ProvisioningMode::ScimOnly => {
                let existing = self
                    .state
                    .store
                    .get_user_by_subject(plugin_id, &principal.external_subject)
                    .await
                    .map_err(|e| ConnectError::internal(format!("user lookup failed: {e}")))?
                    .ok_or_else(|| {
                        ConnectError::permission_denied(
                            "account must be provisioned via SCIM before sign-in",
                        )
                    })?;
                if !existing.active {
                    return Err(ConnectError::permission_denied(
                        "user account is deactivated",
                    ));
                }
                existing
            }
        };

        // Ensure user has at least one default profile.
        let existing_profiles = self
            .state
            .store
            .list_profiles_for_user(user.user_id)
            .await
            .map_err(|e| ConnectError::internal(format!("failed listing user profiles: {e}")))?;
        if existing_profiles.is_empty() {
            let default_profile = ProfileRecord {
                profile_id: Uuid::now_v7(),
                user_id: user.user_id,
                name: user.display_name.clone(),
                is_default: true,
                roles: user.roles.clone(),
                preferred_audio_languages: vec!["ja".into(), "en".into()],
                preferred_subtitle_languages: vec!["en".into()],
                auto_skip_intro: false,
                auto_skip_outro: false,
                prefer_original_audio: true,
                tracker_links: Vec::new(),
            };
            self.state
                .store
                .upsert_profile(default_profile)
                .await
                .map_err(|e| {
                    ConnectError::internal(format!("failed creating default profile: {e}"))
                })?;
        }

        let ttl_secs = self
            .state
            .effective_config
            .config
            .identity
            .session_ttl_seconds
            .max(300);
        let expires_at = OffsetDateTime::now_utc() + Duration::seconds(ttl_secs as i64);
        let access_token = generate_random_token(32);
        let refresh_token = generate_random_token(32);
        let session_id = Uuid::now_v7();

        let (idp_refresh_token_aead, idp_refresh_nonce) =
            match idp_refresh_token.map(str::trim).filter(|s| !s.is_empty()) {
                Some(tok) => {
                    let aad = format!("session:{session_id}:idp_refresh");
                    let (ct, nonce) = self
                        .state
                        .secrets
                        .cipher
                        .encrypt(tok.as_bytes(), aad.as_bytes())
                        .map_err(ConnectError::internal)?;
                    (Some(ct), Some(nonce))
                }
                None => (None, None),
            };

        self.state
            .store
            .create_session(SessionRecord {
                session_id,
                user_id: user.user_id,
                identity_plugin_id: plugin_id.to_owned(),
                access_token_hash: hash_token(&access_token),
                refresh_token_hash: Some(hash_token(&refresh_token)),
                roles: user.roles.clone(),
                idp_refresh_token_aead,
                idp_refresh_nonce,
                expires_at,
                revoked_at: None,
            })
            .await
            .map_err(|e| ConnectError::internal(format!("failed creating session: {e}")))?;

        let cookie = build_session_set_cookie(
            &access_token,
            ttl_secs,
            self.state.effective_config.config.server.cookie_secure,
        );
        let tokens = SessionTokens {
            access_token,
            refresh_token,
            expires_at: MessageField::some(chrono_to_proto_ts(expires_at)),
            ..Default::default()
        };
        Ok((tokens, user, cookie))
    }
}

impl AuthService for AuthServiceImpl {
    async fn list_auth_providers<'a>(
        &'a self,
        _ctx: RequestContext,
        _request: ServiceRequest<'_, ListAuthProvidersRequest>,
    ) -> ServiceResult<impl Encodable<ListAuthProvidersResponse> + Send + use<'a>> {
        let mut providers = Vec::new();
        for entry in self.state.plugins.by_category("identity") {
            let pid = entry.config.id.clone();
            let caps = self
                .state
                .plugins
                .execute_guarded(&pid, |cfg| async move {
                    let http = PluginRegistry::http_client_for(&cfg)?;
                    let client = IdentityPluginServiceClient::new(http, cfg);
                    let resp = client
                        .get_identity_capabilities(GetIdentityCapabilitiesRequest::default())
                        .await
                        .map_err(|e| e.to_string())?;
                    Ok(resp
                        .into_view()
                        .to_owned_message()
                        .capabilities
                        .into_option())
                })
                .await
                .ok()
                .flatten();
            providers.push(AuthProviderInfo {
                plugin_id: pid.clone(),
                display_name: pid,
                supports_oidc_pkce: caps.as_ref().is_none_or(|c| c.supports_oidc_pkce),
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
        let plugin_id = self.resolve_identity_plugin_id(&req.plugin_id).await?;
        let state_token = generate_random_token(24);
        let nonce = generate_random_token(24);
        let redirect_uri = req.redirect_uri.clone();
        let code_challenge = req.code_challenge.clone();
        let code_challenge_method = if req.code_challenge_method.trim().is_empty() {
            "S256".to_owned()
        } else {
            req.code_challenge_method.clone()
        };

        self.state
            .store
            .save_oidc_auth_state(OidcAuthState {
                state: state_token.clone(),
                plugin_id: plugin_id.clone(),
                nonce: nonce.clone(),
                redirect_uri: redirect_uri.clone(),
                code_challenge: code_challenge.clone(),
                expires_at: OffsetDateTime::now_utc() + Duration::minutes(10),
            })
            .await
            .map_err(|e| ConnectError::internal(format!("failed storing OIDC state: {e}")))?;

        let state_copy = state_token.clone();
        let auth_url = self
            .state
            .plugins
            .execute_guarded(&plugin_id, |cfg| async move {
                let http = PluginRegistry::http_client_for(&cfg)?;
                let client = IdentityPluginServiceClient::new(http, cfg);
                let resp = client
                    .start_authorization(StartAuthorizationRequest {
                        redirect_uri,
                        state: state_copy,
                        code_challenge,
                        code_challenge_method,
                        scopes: vec!["openid".into(), "profile".into(), "email".into()],
                        nonce,
                        ..Default::default()
                    })
                    .await
                    .map_err(|e| e.to_string())?;
                Ok(resp.into_view().to_owned_message().authorization_url)
            })
            .await
            .map_err(|e| {
                ConnectError::unavailable(format!("identity plugin StartAuthorization failed: {e}"))
            })?;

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
        let pending = self
            .state
            .store
            .take_oidc_auth_state(req.state.trim())
            .await
            .map_err(|e| ConnectError::internal(format!("failed loading OIDC state: {e}")))?
            .ok_or_else(|| {
                ConnectError::unauthenticated("invalid, expired, or already-used OIDC state")
            })?;

        let plugin_id = if req.plugin_id.trim().is_empty() {
            pending.plugin_id.clone()
        } else {
            req.plugin_id.clone()
        };
        if plugin_id != pending.plugin_id {
            return Err(ConnectError::unauthenticated(
                "OIDC state plugin_id mismatch",
            ));
        }

        let redirect_uri = if req.redirect_uri.trim().is_empty() {
            pending.redirect_uri.clone()
        } else {
            req.redirect_uri.clone()
        };
        let code = req.code.clone();
        let code_verifier = req.code_verifier.clone();
        let expected_nonce = pending.nonce.clone();

        let completed = self
            .state
            .plugins
            .execute_guarded(&plugin_id, |cfg| async move {
                let http = PluginRegistry::http_client_for(&cfg)?;
                let client = IdentityPluginServiceClient::new(http, cfg);
                let resp = client
                    .complete_authorization(CompleteAuthorizationRequest {
                        code,
                        redirect_uri,
                        code_verifier,
                        expected_nonce,
                        ..Default::default()
                    })
                    .await
                    .map_err(|e| e.to_string())?;
                Ok(resp.into_view().to_owned_message())
            })
            .await
            .map_err(|e| ConnectError::unauthenticated(format!("OIDC login failed: {e}")))?;

        let principal = completed
            .principal
            .into_option()
            .ok_or_else(|| ConnectError::unauthenticated("OIDC plugin returned empty principal"))?;

        let idp_ref = (!completed.refresh_token.trim().is_empty())
            .then_some(completed.refresh_token.as_str());
        let (tokens, user, cookie) = self
            .provision_and_issue_session(&plugin_id, &principal, idp_ref)
            .await?;

        let resp = Response::new(FinishLoginResponse {
            tokens: MessageField::some(tokens),
            user: MessageField::some(user_to_proto(
                &self.state,
                user.user_id,
                &user.username,
                &user.display_name,
                &user.roles,
            )),
            ..Default::default()
        });
        resp.try_with_header(http::header::SET_COOKIE, cookie)
            .map_err(|e| ConnectError::internal(format!("failed attaching session cookie: {e}")))
    }

    async fn begin_device_login<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, BeginDeviceLoginRequest>,
    ) -> ServiceResult<impl Encodable<BeginDeviceLoginResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let plugin_id = self.resolve_identity_plugin_id(&req.plugin_id).await?;
        let resp = self
            .state
            .plugins
            .execute_guarded(&plugin_id, |cfg| async move {
                let http = PluginRegistry::http_client_for(&cfg)?;
                let client = IdentityPluginServiceClient::new(http, cfg);
                let r = client
                    .start_device_flow(StartDeviceFlowRequest {
                        scopes: vec!["openid".into(), "profile".into(), "email".into()],
                        ..Default::default()
                    })
                    .await
                    .map_err(|e| e.to_string())?;
                Ok(r.into_view().to_owned_message())
            })
            .await
            .map_err(|e| ConnectError::unavailable(format!("device login start failed: {e}")))?;

        Ok(Response::new(BeginDeviceLoginResponse {
            device_code: resp.device_code,
            user_code: resp.user_code,
            verification_uri: resp.verification_uri,
            verification_uri_complete: resp.verification_uri_complete,
            expires_in_seconds: resp.expires_in_seconds,
            poll_interval_seconds: resp.poll_interval_seconds,
            ..Default::default()
        }))
    }

    async fn poll_device_login<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, PollDeviceLoginRequest>,
    ) -> ServiceResult<impl Encodable<PollDeviceLoginResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let plugin_id = self.resolve_identity_plugin_id(&req.plugin_id).await?;
        let device_code = req.device_code.clone();

        let polled = self
            .state
            .plugins
            .execute_guarded(&plugin_id, |cfg| async move {
                let http = PluginRegistry::http_client_for(&cfg)?;
                let client = IdentityPluginServiceClient::new(http, cfg);
                let r = client
                    .poll_device_flow(PollDeviceFlowRequest {
                        device_code,
                        ..Default::default()
                    })
                    .await
                    .map_err(|e| e.to_string())?;
                Ok(r.into_view().to_owned_message())
            })
            .await
            .map_err(|e| ConnectError::unavailable(format!("device poll failed: {e}")))?;

        if polled.pending {
            return Ok(Response::new(PollDeviceLoginResponse {
                pending: true,
                ..Default::default()
            }));
        }
        if !polled.authorized {
            return Err(ConnectError::permission_denied(
                "device authorization was denied or expired",
            ));
        }
        let principal = polled
            .principal
            .into_option()
            .ok_or_else(|| ConnectError::unauthenticated("device flow returned empty principal"))?;
        let idp_ref =
            (!polled.refresh_token.trim().is_empty()).then_some(polled.refresh_token.as_str());
        let (tokens, user, cookie) = self
            .provision_and_issue_session(&plugin_id, &principal, idp_ref)
            .await?;

        let resp = Response::new(PollDeviceLoginResponse {
            pending: false,
            tokens: MessageField::some(tokens),
            user: MessageField::some(user_to_proto(
                &self.state,
                user.user_id,
                &user.username,
                &user.display_name,
                &user.roles,
            )),
            ..Default::default()
        });
        resp.try_with_header(http::header::SET_COOKIE, cookie)
            .map_err(|e| ConnectError::internal(format!("failed attaching session cookie: {e}")))
    }

    async fn refresh_session<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, RefreshSessionRequest>,
    ) -> ServiceResult<impl Encodable<RefreshSessionResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let refresh = req.refresh_token.trim();
        if refresh.is_empty() {
            return Err(ConnectError::invalid_argument(
                "refresh_token must not be empty",
            ));
        }

        let session = self
            .state
            .store
            .get_active_session_by_refresh_hash(&hash_token(refresh))
            .await
            .map_err(|e| ConnectError::internal(format!("session refresh lookup failed: {e}")))?
            .ok_or_else(|| ConnectError::unauthenticated("invalid or revoked refresh token"))?;

        let user = self
            .state
            .store
            .get_user(session.user_id)
            .await
            .map_err(|e| ConnectError::internal(format!("user lookup failed: {e}")))?
            .ok_or_else(|| ConnectError::unauthenticated("session user not found"))?;
        if !user.active {
            return Err(ConnectError::permission_denied("user account is inactive"));
        }

        let ttl_secs = self
            .state
            .effective_config
            .config
            .identity
            .session_ttl_seconds
            .max(300);
        let new_expires_at = OffsetDateTime::now_utc() + Duration::seconds(ttl_secs as i64);
        let new_access = generate_random_token(32);
        let new_refresh = generate_random_token(32);

        self.state
            .store
            .rotate_session_tokens(
                session.session_id,
                hash_token(&new_access),
                hash_token(&new_refresh),
                new_expires_at,
            )
            .await
            .map_err(|e| ConnectError::internal(format!("failed rotating session: {e}")))?;

        let cookie = build_session_set_cookie(
            &new_access,
            ttl_secs,
            self.state.effective_config.config.server.cookie_secure,
        );
        let resp = Response::new(RefreshSessionResponse {
            tokens: MessageField::some(SessionTokens {
                access_token: new_access,
                refresh_token: new_refresh,
                expires_at: MessageField::some(chrono_to_proto_ts(new_expires_at)),
                ..Default::default()
            }),
            user: MessageField::some(user_to_proto(
                &self.state,
                user.user_id,
                &user.username,
                &user.display_name,
                &user.roles,
            )),
            ..Default::default()
        });
        resp.try_with_header(http::header::SET_COOKIE, cookie)
            .map_err(|e| ConnectError::internal(format!("failed setting cookie: {e}")))
    }

    async fn logout<'a>(
        &'a self,
        ctx: RequestContext,
        _request: ServiceRequest<'_, LogoutRequest>,
    ) -> ServiceResult<impl Encodable<LogoutResponse> + Send + use<'a>> {
        if let Ok(caller) = require_caller(&self.state, &ctx).await {
            let _ = self.state.store.revoke_session(caller.session_id).await;
        }
        let clear =
            build_clear_session_cookie(self.state.effective_config.config.server.cookie_secure);
        Response::new(LogoutResponse::default())
            .try_with_header(http::header::SET_COOKIE, clear)
            .map_err(|e| ConnectError::internal(format!("failed clearing cookie: {e}")))
    }

    async fn get_current_user<'a>(
        &'a self,
        ctx: RequestContext,
        _request: ServiceRequest<'_, GetCurrentUserRequest>,
    ) -> ServiceResult<impl Encodable<GetCurrentUserResponse> + Send + use<'a>> {
        let caller = require_caller(&self.state, &ctx).await?;
        Ok(Response::new(GetCurrentUserResponse {
            user: MessageField::some(user_to_proto(
                &self.state,
                caller.user_id,
                &caller.username,
                &caller.display_name,
                &caller.roles,
            )),
            ..Default::default()
        }))
    }
}
