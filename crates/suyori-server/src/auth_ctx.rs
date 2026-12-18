//! Authenticated caller resolution (`Authorization: Bearer` or `Cookie: suyori_session`)
//! and strict `owner_user_id == caller.user_id` authorization checks.

use std::collections::BTreeSet;

use suyori_contracts::connectrpc::{ConnectError, RequestContext};
use uuid::Uuid;

use crate::state::CoreState;
use crate::store::{ProfileRecord, hash_token};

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

/// Extract an opaque access token from `Authorization: Bearer <token>` or
/// `Cookie: ... suyori_session=<token>`.
pub fn extract_session_token(ctx: &RequestContext) -> Option<String> {
    if let Some(val) = ctx.header(http::header::AUTHORIZATION)
        && let Ok(raw) = val.to_str()
    {
        let trimmed = raw.trim();
        if let Some(rest) = trimmed
            .strip_prefix("Bearer ")
            .or_else(|| trimmed.strip_prefix("bearer "))
        {
            let tok = rest.trim();
            if !tok.is_empty() {
                return Some(tok.to_owned());
            }
        }
    }

    if let Some(val) = ctx.header(http::header::COOKIE)
        && let Ok(raw) = val.to_str()
    {
        for part in raw.split(';') {
            let trimmed = part.trim();
            if let Some((name, value)) = trimmed.split_once('=')
                && name.trim() == SESSION_COOKIE_NAME
            {
                let tok = value.trim();
                if !tok.is_empty() {
                    return Some(tok.to_owned());
                }
            }
        }
    }

    None
}

/// Authenticate the request against persistent sessions and active users.
///
/// Always fails closed with `UNAUTHENTICATED` when no valid active session is present.
pub async fn require_caller(
    state: &CoreState,
    ctx: &RequestContext,
) -> Result<CallerContext, ConnectError> {
    let token = extract_session_token(ctx)
        .ok_or_else(|| ConnectError::unauthenticated("authentication required"))?;
    let token_hash = hash_token(&token);

    let session = state
        .store
        .get_active_session_by_access_hash(&token_hash)
        .await
        .map_err(|err| ConnectError::internal(format!("session lookup failed: {err}")))?
        .ok_or_else(|| ConnectError::unauthenticated("invalid or expired session"))?;

    let user = state
        .store
        .get_user(session.user_id)
        .await
        .map_err(|err| ConnectError::internal(format!("user lookup failed: {err}")))?
        .ok_or_else(|| ConnectError::unauthenticated("session user not found"))?;

    if !user.active {
        return Err(ConnectError::permission_denied("user account is inactive"));
    }

    let mut roles = user.roles.clone();
    roles.extend(session.roles.iter().cloned());

    Ok(CallerContext {
        session_id: session.session_id,
        user_id: user.user_id,
        identity_plugin_id: user.identity_plugin_id,
        username: user.username,
        display_name: user.display_name,
        email: user.email,
        roles,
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
        .get_profile(profile_id)
        .await
        .map_err(|err| ConnectError::internal(format!("profile lookup failed: {err}")))?
        .ok_or_else(|| ConnectError::not_found("profile not found"))?;

    if profile.user_id != caller.user_id {
        return Err(ConnectError::permission_denied(
            "profile does not belong to the authenticated user",
        ));
    }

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
