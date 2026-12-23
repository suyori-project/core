//! Single-use provider authorization scoped to a live owned profile.

use super::*;
use crate::api::sync_runtime::credentials::seal;
use crate::registry::PluginRegistry;
use crate::store::{
    StoredTrackerLink, TrackerOAuthState, TrackerTokenSecret, generate_random_token, hash_token,
};
use suyori_contracts::suyori::api::v1::TrackerProvider;
use suyori_contracts::suyori::plugin::v1::{
    ExchangeTrackerOAuthRequest, LibraryPluginServiceClient, StartTrackerOAuthRequest,
};
use suyori_domain::media::MediaDomain;
use time::{Duration, OffsetDateTime};

/// Use the configured domain intersection. Never offer an arbitrary registry
/// endpoint as a tracker just because it has a reachable service address.
pub(super) async fn available_trackers(state: &CoreState) -> Vec<TrackerProvider> {
    let config = &state.effective_config.config;
    if !config.identity.self_service_tracker_oauth {
        return Vec::new();
    }
    let mut choices = Vec::new();
    for binding in &config.library_sync.trackers {
        let Ok(entry) = state.plugins.get(&binding.plugin_id) else {
            continue;
        };
        if !entry
            .config
            .categories
            .iter()
            .any(|s| s.eq_ignore_ascii_case("library"))
        {
            continue;
        }
        let status = entry.status_record().await;
        let Some(manifest) = status.manifest.as_option() else {
            continue;
        };
        let domains: Vec<_> = binding
            .domains
            .iter()
            .filter_map(|d| MediaDomain::parse(d).ok())
            .map(crate::ops::to_proto_domain)
            .map(Into::into)
            .filter(|d| {
                manifest.supported_domains.is_empty() || manifest.supported_domains.contains(d)
            })
            .collect();
        if !domains.is_empty() {
            choices.push(TrackerProvider {
                plugin_id: binding.plugin_id.clone(),
                display_name: manifest.name.clone(),
                domains,
                ..Default::default()
            });
        }
    }
    choices
}

fn editable(profile: &ProfileRecord, plugin: &str) -> Result<(), ConnectError> {
    if profile
        .tracker_links
        .iter()
        .any(|l| l.plugin_id == plugin && l.declaratively_managed)
    {
        return Err(ConnectError::permission_denied(
            "this tracker link is managed by the operator",
        ));
    }
    Ok(())
}

fn web_url(raw: &str) -> Option<reqwest::Url> {
    let url = reqwest::Url::parse(raw).ok()?;
    let local = matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"));
    (url.host().is_some()
        && url.username().is_empty()
        && url.password().is_none()
        && url.fragment().is_none()
        && raw.trim() == raw
        && (url.scheme() == "https" || (url.scheme() == "http" && local)))
        .then_some(url)
}

async fn check_binding(
    state: &CoreState,
    profile: &ProfileRecord,
    plugin: &str,
    redirect: &str,
) -> Result<(), ConnectError> {
    editable(profile, plugin)?;
    if !available_trackers(state)
        .await
        .iter()
        .any(|p| p.plugin_id == plugin)
    {
        return Err(ConnectError::permission_denied(
            "tracker is not enabled for self-service linking",
        ));
    }
    let origin = web_url(redirect)
        .ok_or_else(|| ConnectError::invalid_argument("invalid tracker callback"))?
        .origin();
    let origins = &state.effective_config.config.server.cors_allowed_origins;
    if !origins.is_empty()
        && !origins
            .iter()
            .any(|o| web_url(o).is_some_and(|v| v.origin() == origin))
    {
        return Err(ConnectError::invalid_argument(
            "unrecognized tracker callback origin",
        ));
    }
    Ok(())
}

fn associated_data(
    state: &str,
    user: Uuid,
    profile: Uuid,
    plugin: &str,
    redirect: &str,
) -> Vec<u8> {
    format!("tracker-flow-v1:{state}:{user}:{profile}:{plugin}:{redirect}").into_bytes()
}

impl ProfileServiceImpl {
    pub(super) async fn start_oauth<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, StartProfileTrackerOAuthRequest>,
    ) -> ServiceResult<impl Encodable<StartProfileTrackerOAuthResponse> + Send + use<'a>> {
        let caller = require_caller(&self.state, &ctx).await?;
        let req = request.to_owned_message();
        let profile = require_owned_profile(&self.state, &caller, &req.profile_id).await?;
        let plugin_id = req.plugin_id;
        check_binding(&self.state, &profile, &plugin_id, &req.redirect_uri).await?;
        let state = generate_random_token(32);
        let start = StartTrackerOAuthRequest {
            redirect_uri: req.redirect_uri.clone(),
            state: state.clone(),
            ..Default::default()
        };
        let grant = self
            .state
            .plugins
            .execute_guarded(&plugin_id, |cfg| async move {
                let http = PluginRegistry::http_client_for(&cfg)?;
                let client = LibraryPluginServiceClient::new(http, cfg);
                let response = client
                    .start_tracker_o_auth(start)
                    .await
                    .map_err(|_| "tracker authorization unavailable")?
                    .into_view()
                    .to_owned_message();
                if web_url(&response.authorization_url).is_none()
                    || response.flow_context.len() > 16384
                {
                    return Err("invalid tracker authorization response".into());
                }
                Ok(response)
            })
            .await
            .map_err(|_| ConnectError::unavailable("tracker authorization unavailable"))?;

        let digest = hex::encode(hash_token(&state));
        let aad = associated_data(
            &digest,
            caller.user_id,
            profile.profile_id,
            &plugin_id,
            &req.redirect_uri,
        );
        let (flow_ciphertext, flow_nonce) = self
            .state
            .secrets
            .cipher
            .encrypt(&grant.flow_context, &aad)
            .map_err(|_| ConnectError::internal("cannot protect pending authorization"))?;
        self.state
            .store
            .save_tracker_oauth_state(TrackerOAuthState {
                state: digest,
                user_id: caller.user_id,
                profile_id: profile.profile_id,
                plugin_id,
                redirect_uri: req.redirect_uri,
                flow_ciphertext,
                flow_nonce,
                expires_at: OffsetDateTime::now_utc() + Duration::minutes(15),
            })
            .await
            .map_err(|_| ConnectError::internal("cannot save pending authorization"))?;

        Ok(Response::new(StartProfileTrackerOAuthResponse {
            authorization_url: grant.authorization_url,
            state,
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
        let plugin_id = req.plugin_id;
        check_binding(&self.state, &profile, &plugin_id, &req.redirect_uri).await?;
        if req.code.trim().is_empty() || req.state.trim().is_empty() {
            return Err(ConnectError::invalid_argument(
                "authorization code and state are required",
            ));
        }
        let invalid = || {
            ConnectError::invalid_argument("invalid, expired, or already-used tracker OAuth state")
        };
        let digest = hex::encode(hash_token(&req.state));
        let pending = self
            .state
            .store
            .take_tracker_oauth_state(
                &digest,
                caller.user_id,
                profile.profile_id,
                &plugin_id,
                &req.redirect_uri,
            )
            .await
            .map_err(|_| ConnectError::internal("cannot consume pending authorization"))?
            .ok_or_else(invalid)?;
        let aad = associated_data(
            &digest,
            caller.user_id,
            profile.profile_id,
            &plugin_id,
            &req.redirect_uri,
        );
        let context = self
            .state
            .secrets
            .cipher
            .decrypt(&pending.flow_ciphertext, &pending.flow_nonce, &aad)
            .map_err(|_| invalid())?;
        let exchange = ExchangeTrackerOAuthRequest {
            code: req.code,
            redirect_uri: pending.redirect_uri.clone(),
            flow_context: context,
            ..Default::default()
        };
        let auth_ctx =
            self.state
                .plugins
                .execute_guarded(&plugin_id, |cfg| async move {
                    let http = PluginRegistry::http_client_for(&cfg)?;
                    let client = LibraryPluginServiceClient::new(http, cfg);
                    let auth = client
                        .exchange_tracker_o_auth(exchange)
                        .await
                        .map_err(|_| "tracker exchange unavailable")?
                        .into_view()
                        .to_owned_message()
                        .auth
                        .into_option()
                        .ok_or("missing tracker credentials")?;
                    if auth.access_token.trim().is_empty()
                        || auth.account_handle.trim().is_empty()
                        || auth.expires_at.as_option().is_some_and(|s| {
                            s.seconds <= OffsetDateTime::now_utc().unix_timestamp()
                        })
                    {
                        return Err("invalid tracker credentials".into());
                    }
                    Ok(auth)
                })
                .await
                .map_err(|_| ConnectError::unavailable("tracker authorization failed"))?;

        let secret = TrackerTokenSecret {
            redirect_uri: pending.redirect_uri,
            access_token: auth_ctx.access_token,
            refresh_token: (!auth_ctx.refresh_token.trim().is_empty())
                .then_some(auth_ctx.refresh_token),
            expires_at_unix: auth_ctx.expires_at.as_option().map(|t| t.seconds),
        };
        let (encrypted_tokens_aead, aead_nonce) =
            seal(&self.state, profile.profile_id, &plugin_id, &secret)
                .map_err(|_| ConnectError::internal("cannot protect tracker credentials"))?;
        let account_handle = auth_ctx.account_handle;
        self.state
            .store
            .upsert_owned_tracker_link(
                caller.user_id,
                StoredTrackerLink {
                    profile_id: profile.profile_id,
                    plugin_id: plugin_id.clone(),
                    account_handle,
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
        let proto = profile_to_proto(&self.state, &updated_profile).await;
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
        editable(&profile, req.plugin_id.trim())?;
        self.state
            .store
            .delete_tracker_link(caller.user_id, profile.profile_id, req.plugin_id.trim())
            .await
            .map_err(|e| ConnectError::internal(format!("failed unlinking tracker: {e}")))?;

        Ok(Response::new(UnlinkProfileTrackerResponse::default()))
    }
}
