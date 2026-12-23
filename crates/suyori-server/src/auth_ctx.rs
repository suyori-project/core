//! Authenticated caller resolution (`Authorization: Bearer` or `Cookie: suyori_session`)
//! and strict `owner_user_id == caller.user_id` authorization checks.

use std::collections::BTreeSet;

use suyori_contracts::connectrpc::{ConnectError, RequestContext};
use uuid::Uuid;

use crate::state::CoreState;
use crate::store::{Credential, ProfileRecord, hash_token};

/// Cookie name used for browser `HttpOnly` sessions.
pub const SESSION_COOKIE_NAME: &str = "suyori_session";

/// Verified authenticated caller extracted from the active session.
#[derive(Debug, Clone)]
pub struct CallerContext {
    /// Active session UUIDv7.
    pub session_id: Uuid,
    /// Stable user UUIDv7.
    pub user_id: Uuid,
    /// Identity plugin ID that authenticated the user.
    pub identity_plugin_id: String,
    /// Username.
    pub username: String,
    /// Display name.
    pub display_name: String,
    /// Email address if known.
    pub email: String,
    /// Effective RBAC roles.
    pub roles: BTreeSet<String>,
}

fn credential_from_headers(headers: &http::HeaderMap) -> Option<(Credential, &str)> {
    if let Some(val) = headers.get(http::header::AUTHORIZATION) {
        let (scheme, token) = val.to_str().ok()?.trim().split_once(' ')?;
        let token = token.trim();
        return (scheme.eq_ignore_ascii_case("Bearer") && !token.is_empty())
            .then_some((Credential::Bearer, token));
    }

    headers
        .get(http::header::COOKIE)?
        .to_str()
        .ok()?
        .split(';')
        .find_map(|part| {
            let (name, value) = part.trim().split_once('=')?;
            let value = value.trim();
            (name.trim() == SESSION_COOKIE_NAME && !value.is_empty())
                .then_some((Credential::Cookie, value))
        })
}

fn has_raw_credential(headers: &http::HeaderMap) -> bool {
    headers.contains_key(http::header::AUTHORIZATION)
        || headers.get(http::header::COOKIE).is_some_and(|v| {
            v.to_str().ok().is_some_and(|raw| {
                raw.split(';')
                    .any(|part| part.trim().starts_with(&format!("{SESSION_COOKIE_NAME}=")))
            })
        })
}

// An explicit authorization header always takes precedence. A malformed or
// expired bearer must not silently authenticate through an unrelated cookie.
fn credential(ctx: &RequestContext) -> Option<(Credential, &str)> {
    if let Some(val) = ctx.header(http::header::AUTHORIZATION) {
        let (scheme, token) = val.to_str().ok()?.trim().split_once(' ')?;
        let token = token.trim();
        return (scheme.eq_ignore_ascii_case("Bearer") && !token.is_empty())
            .then_some((Credential::Bearer, token));
    }

    ctx.header(http::header::COOKIE)?
        .to_str()
        .ok()?
        .split(';')
        .find_map(|part| {
            let (name, value) = part.trim().split_once('=')?;
            let value = value.trim();
            (name.trim() == SESSION_COOKIE_NAME && !value.is_empty())
                .then_some((Credential::Cookie, value))
        })
}

fn has_context_credential(ctx: &RequestContext) -> bool {
    ctx.header(http::header::AUTHORIZATION).is_some()
        || ctx.header(http::header::COOKIE).is_some_and(|v| {
            v.to_str().ok().is_some_and(|raw| {
                raw.split(';')
                    .any(|part| part.trim().starts_with(&format!("{SESSION_COOKIE_NAME}=")))
            })
        })
}

fn has_ops_read_role(state: &CoreState, roles: &BTreeSet<String>) -> bool {
    roles.iter().any(|r| {
        state
            .effective_config
            .config
            .identity
            .rbac
            .roles
            .get(r)
            .is_some_and(|cfg| cfg.ops_read)
    })
}

/// Enforce `identity.rbac.roles.*.ops_read` on `OpsService` when
/// `server.ops_auth_required` is enabled or whenever credentials are presented.
pub async fn require_ops_read(state: &CoreState, ctx: &RequestContext) -> Result<(), ConnectError> {
    if !state.effective_config.config.server.ops_auth_required && !has_context_credential(ctx) {
        return Ok(());
    }
    let caller = require_caller(state, ctx).await?;
    if !has_ops_read_role(state, &caller.roles) {
        return Err(ConnectError::permission_denied(
            "ops_read permission required",
        ));
    }
    Ok(())
}

/// Enforce `identity.rbac.roles.*.ops_read` on management HTTP endpoints (`/metrics`).
pub async fn require_ops_http_read(
    state: &CoreState,
    headers: &http::HeaderMap,
) -> Result<(), http::StatusCode> {
    if !state.effective_config.config.server.ops_auth_required && !has_raw_credential(headers) {
        return Ok(());
    }
    let (kind, token) = credential_from_headers(headers).ok_or(http::StatusCode::UNAUTHORIZED)?;
    let token_hash = hash_token(token);
    let session = state
        .store
        .active_session(
            kind,
            &token_hash,
            state.effective_config.config.identity.provisioning_mode
                == suyori_config::ProvisioningMode::ScimOnly,
        )
        .await
        .map_err(|_| http::StatusCode::SERVICE_UNAVAILABLE)?
        .ok_or(http::StatusCode::UNAUTHORIZED)?;
    if !has_ops_read_role(state, &session.user.roles) {
        return Err(http::StatusCode::FORBIDDEN);
    }
    Ok(())
}

/// Authenticate the request against persistent sessions and active users.
///
/// Always fails closed with `UNAUTHENTICATED` when no valid active session is present.
pub async fn require_caller(
    state: &CoreState,
    ctx: &RequestContext,
) -> Result<CallerContext, ConnectError> {
    let (kind, token) =
        credential(ctx).ok_or_else(|| ConnectError::unauthenticated("authentication required"))?;
    let token_hash = hash_token(token);

    let session = state
        .store
        .active_session(
            kind,
            &token_hash,
            state.effective_config.config.identity.provisioning_mode
                == suyori_config::ProvisioningMode::ScimOnly,
        )
        .await
        .map_err(|_| ConnectError::unavailable("session lookup unavailable"))?
        .ok_or_else(|| ConnectError::unauthenticated("invalid or expired session"))?;

    let user = session.user;

    Ok(CallerContext {
        session_id: session.session_id,
        user_id: user.user_id,
        identity_plugin_id: user.identity_plugin_id,
        username: user.username,
        display_name: user.display_name,
        email: user.email,
        roles: user.roles,
    })
}

/// Parse `raw_profile_id` and strictly verify that the profile belongs to `caller.user_id`.
pub async fn require_owned_profile(
    state: &CoreState,
    caller: &CallerContext,
    raw_profile_id: &str,
) -> Result<ProfileRecord, ConnectError> {
    let profile_id = Uuid::parse_str(raw_profile_id.trim())
        .map_err(|_| ConnectError::invalid_argument("profile_id must be a valid UUID"))?;
    let profile = state
        .store
        .get_owned_profile(profile_id, caller.user_id)
        .await
        .map_err(|_| ConnectError::unavailable("profile lookup unavailable"))?
        .ok_or_else(|| {
            ConnectError::permission_denied("profile does not belong to the authenticated user")
        })?;
    Ok(profile)
}

/// Build a `Set-Cookie` header value establishing the `HttpOnly` browser session cookie.
pub fn build_session_set_cookie(token: &str, max_age_secs: u64, secure: bool) -> String {
    if secure {
        format!(
            "{SESSION_COOKIE_NAME}={token}; HttpOnly; SameSite=Lax; Path=/; Max-Age={max_age_secs}; Secure"
        )
    } else {
        format!(
            "{SESSION_COOKIE_NAME}={token}; HttpOnly; SameSite=Lax; Path=/; Max-Age={max_age_secs}"
        )
    }
}

/// Build a `Set-Cookie` header value clearing the browser session cookie on logout.
pub fn build_clear_session_cookie(secure: bool) -> String {
    if secure {
        format!("{SESSION_COOKIE_NAME}=; HttpOnly; SameSite=Lax; Path=/; Max-Age=0; Secure")
    } else {
        format!("{SESSION_COOKIE_NAME}=; HttpOnly; SameSite=Lax; Path=/; Max-Age=0")
    }
}
