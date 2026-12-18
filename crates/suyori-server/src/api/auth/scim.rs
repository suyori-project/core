//! Inbound SCIM 2.0 provisioning endpoint (`/scim/v2/*`).

use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, Uri};
use axum::response::IntoResponse;
use suyori_contracts::suyori::plugin::v1::{HandleScimRequest, IdentityPluginServiceClient};

use crate::registry::PluginRegistry;
use crate::state::CoreState;
use crate::store::constant_time_eq;

/// Inbound SCIM 2.0 HTTP handler mounted at `/scim/v2/{*path}` on the public Axum router.
pub async fn handle_scim_http(
    State(state): State<Arc<CoreState>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> impl IntoResponse {
    let Some(expected_token) = state.secrets.scim_bearer_token.as_deref() else {
        return (
            StatusCode::NOT_FOUND,
            "inbound SCIM 2.0 provisioning is not configured",
        )
            .into_response();
    };

    let provided = headers
        .get(http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .map(str::trim)
        .unwrap_or("");
    if !constant_time_eq(provided, expected_token) {
        return (StatusCode::UNAUTHORIZED, "invalid SCIM bearer token").into_response();
    }

    let Some(plugin_id) = state
        .effective_config
        .config
        .identity
        .default_provider_plugin_id
        .clone()
        .or_else(|| {
            state
                .plugins
                .by_category("identity")
                .into_iter()
                .next()
                .map(|e| e.config.id.clone())
        })
    else {
        return (StatusCode::SERVICE_UNAVAILABLE, "no identity plugin").into_response();
    };

    let raw_path = uri.path();
    let scim_path = raw_path
        .strip_prefix("/scim/v2")
        .unwrap_or(raw_path)
        .to_owned();
    let query_string = uri.query().unwrap_or("").to_owned();
    let method_str = method.as_str().to_owned();
    let body_vec = body.to_vec();
    let mut req_headers = suyori_contracts::buffa::alloc::collections::BTreeMap::new();
    req_headers.insert(
        "authorization".to_owned(),
        format!("Bearer {expected_token}"),
    );
    if let Some(ct) = headers
        .get(http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
    {
        req_headers.insert("content-type".to_owned(), ct.to_owned());
    }

    let plugin_resp = match state
        .plugins
        .execute_guarded(&plugin_id, |cfg| async move {
            let http = PluginRegistry::http_client_for(&cfg)?;
            let client = IdentityPluginServiceClient::new(http, cfg);
            let resp = client
                .handle_scim(HandleScimRequest {
                    method: method_str,
                    path: scim_path,
                    body: body_vec,
                    headers: req_headers.into_iter().collect(),
                    query_string,
                    ..Default::default()
                })
                .await
                .map_err(|e| e.to_string())?;
            Ok(resp.into_view().to_owned_message())
        })
        .await
    {
        Ok(r) => r,
        Err(err) => {
            return (
                StatusCode::BAD_GATEWAY,
                format!("SCIM plugin dispatch failed: {err}"),
            )
                .into_response();
        }
    };

    // Synchronize structured SCIM principal upserts and deactivations into core's `users` table.
    for principal in &plugin_resp.upserted_principals {
        if principal.external_subject.trim().is_empty() {
            continue;
        }
        let roles = state.resolve_roles_from_groups(&principal.groups);
        let username = if principal.username.trim().is_empty() {
            principal.external_subject.as_str()
        } else {
            principal.username.as_str()
        };
        let display_name = if principal.display_name.trim().is_empty() {
            username
        } else {
            principal.display_name.as_str()
        };
        let _ = state
            .store
            .upsert_user(
                &plugin_id,
                &principal.external_subject,
                username,
                display_name,
                &principal.email,
                principal.active,
                &roles,
            )
            .await;
        if !principal.active {
            let _ = state
                .store
                .set_user_active_by_subject(&plugin_id, &principal.external_subject, false)
                .await;
        }
    }
    for subject in &plugin_resp.deactivated_subjects {
        if !subject.trim().is_empty() {
            let _ = state
                .store
                .set_user_active_by_subject(&plugin_id, subject.trim(), false)
                .await;
        }
    }

    let status = StatusCode::from_u16(plugin_resp.status_code as u16)
        .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let mut out_headers = HeaderMap::new();
    for (k, v) in plugin_resp.headers {
        if let (Ok(name), Ok(val)) = (
            HeaderName::from_bytes(k.as_bytes()),
            HeaderValue::from_str(&v),
        ) {
            out_headers.insert(name, val);
        }
    }
    if !out_headers.contains_key(http::header::CONTENT_TYPE) {
        out_headers.insert(
            http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/scim+json"),
        );
    }
    (status, out_headers, plugin_resp.body).into_response()
}
