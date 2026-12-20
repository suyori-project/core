//! Authenticated SCIM HTTP ingress. Only the configured identity provider can
//! receive the SCIM bearer, and only its successful writes can change accounts.

mod directory;

use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use serde_json::{Value, json};
use suyori_contracts::suyori::plugin::v1::{
    HandleScimRequest, HandleScimResponse, IdentityPluginServiceClient,
};

use crate::registry::PluginRegistry;
use crate::state::CoreState;
use crate::store::{constant_time_eq, scim_pg};

struct Unavailable;

impl From<sqlx::Error> for Unavailable {
    fn from(_: sqlx::Error) -> Self {
        Self
    }
}

/// Adopt an existing directory once on upgrade. Block its grants until the
/// first full read succeeds, including when the adapter is temporarily offline.
pub(crate) async fn bootstrap(state: &Arc<CoreState>) -> Result<(), String> {
    if state.secrets.scim_bearer_token.is_none() {
        return Ok(());
    }
    let provider = super::providers::identity_provider(state, "")
        .ok_or("SCIM requires one configured default identity provider")?;
    let pool = state.store.pg_pool().ok_or("SCIM requires PostgreSQL")?;
    let mut conn = scim_pg::lock(pool, &provider)
        .await
        .map_err(|_| "SCIM lock unavailable")?;
    if scim_pg::pending(&mut conn, &provider)
        .await
        .map_err(|_| "SCIM projection unavailable")?
        .is_none()
    {
        scim_pg::mark_pending(&mut conn, &provider)
            .await
            .map_err(|_| "SCIM projection unavailable")?;
        let directory = Directory {
            state: Arc::clone(state),
            provider,
        };
        if directory.reconcile(&mut conn).await.is_err() {
            tracing::warn!("SCIM bootstrap pending, retry with an authenticated directory request");
        }
    }
    Ok(())
}

struct Directory {
    state: Arc<CoreState>,
    provider: String,
}

impl Directory {
    async fn dispatch(
        &self,
        method: &Method,
        path: &str,
        query: &str,
        body: &[u8],
    ) -> Result<HandleScimResponse, Unavailable> {
        let token = self
            .state
            .secrets
            .scim_bearer_token
            .as_deref()
            .ok_or(Unavailable)?;
        let request = HandleScimRequest {
            method: method.as_str().to_owned(),
            path: path.to_owned(),
            query_string: query.to_owned(),
            body: body.to_vec(),
            headers: [
                ("authorization".to_owned(), format!("Bearer {token}")),
                (
                    "content-type".to_owned(),
                    "application/scim+json".to_owned(),
                ),
            ]
            .into_iter()
            .collect(),
            ..Default::default()
        };
        self.state
            .plugins
            .execute_guarded(&self.provider, |cfg| async move {
                let http = PluginRegistry::http_client_for(&cfg)?;
                let client = IdentityPluginServiceClient::new(http, cfg);
                let response = client
                    .handle_scim(request)
                    .await
                    .map_err(|_| "SCIM dispatch failed".to_owned())?;
                Ok(response.into_view().to_owned_message())
            })
            .await
            .map_err(|_| Unavailable)
    }

    async fn reconcile(&self, conn: &mut sqlx::PgConnection) -> Result<(), Unavailable> {
        let snapshot = self.snapshot().await?;
        scim_pg::apply(
            conn,
            &self.provider,
            &snapshot,
            scim_pg::Projection::Directory,
        )
        .await?;
        Ok(())
    }

    async fn handle(&self, method: Method, uri: Uri, body: Bytes) -> Result<Response, Unavailable> {
        let path = uri.path().trim_end_matches('/');
        let query = uri.query().unwrap_or("");
        let provider = &self.provider;
        let pool = self.state.store.pg_pool().ok_or(Unavailable)?;
        let mut conn = scim_pg::lock(pool, provider).await?;

        // Bootstrap pre-existing bindings once. After a crash or an uncertain
        // write, deltas alone cannot reconstruct a DELETE or removed membership.
        if scim_pg::pending(&mut conn, provider).await? != Some(false) {
            self.reconcile(&mut conn).await?;
        }

        if method == Method::GET {
            return render(self.dispatch(&method, path, query, &[]).await?);
        }
        if method != Method::DELETE {
            let Ok(payload) = serde_json::from_slice::<Value>(&body) else {
                return Ok(error(StatusCode::BAD_REQUEST, Some("invalidSyntax")));
            };
            if !storable(&payload) {
                return Ok(error(StatusCode::BAD_REQUEST, Some("invalidValue")));
            }
            if method == Method::POST
                && path == "/scim/v2/Users"
                && let Some(subject) = payload.get("externalId").and_then(Value::as_str)
                && scim_pg::bound(&mut conn, provider, subject).await?
            {
                return Ok(error(StatusCode::CONFLICT, Some("uniqueness")));
            }
        }

        scim_pg::mark_pending(&mut conn, provider).await?;
        let response = self.dispatch(&method, path, query, &body).await?;
        let (accounts, deleted) = self.changes(&response, &method, path)?;
        scim_pg::apply(
            &mut conn,
            provider,
            &accounts,
            scim_pg::Projection::Changes { deleted: &deleted },
        )
        .await?;
        render(response)
    }
}

// PostgreSQL text cannot contain NUL. Reject an unusable binding before
// publishing it to the upstream directory.
fn storable(value: &Value) -> bool {
    match value {
        Value::String(text) => !text.contains('\0') && text.len() <= 16_384,
        Value::Array(values) => values.iter().all(storable),
        Value::Object(fields) => {
            fields.values().all(storable)
                && fields
                    .get("externalId")
                    .and_then(Value::as_str)
                    .is_none_or(|s| s.len() <= 1024)
        }
        _ => true,
    }
}

fn authorized(headers: &HeaderMap, expected: &str) -> bool {
    let mut values = headers.get_all(header::AUTHORIZATION).iter();
    let (Some(value), None) = (values.next(), values.next()) else {
        return false;
    };
    let Some((scheme, token)) = value.to_str().ok().and_then(|v| v.split_once(' ')) else {
        return false;
    };
    !expected.is_empty()
        && scheme.eq_ignore_ascii_case("bearer")
        && constant_time_eq(token.trim(), expected)
}

/// Inbound SCIM 2.0 handler mounted at `/scim/v2/{*path}` on the public router.
pub async fn handle_scim_http(
    State(state): State<Arc<CoreState>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let Some(expected) = state.secrets.scim_bearer_token.as_deref() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if !authorized(&headers, expected) {
        return error(StatusCode::UNAUTHORIZED, None);
    }
    let Some(provider) = super::providers::identity_provider(&state, "") else {
        return error(StatusCode::SERVICE_UNAVAILABLE, None);
    };
    if !matches!(
        method,
        Method::POST | Method::PUT | Method::PATCH | Method::DELETE | Method::GET
    ) {
        return error(StatusCode::METHOD_NOT_ALLOWED, None);
    }
    if uri.path().contains("//") {
        return error(StatusCode::NOT_FOUND, None);
    }

    // Keep ownership of a write through commit even if the HTTP client leaves.
    let directory = Directory { state, provider };
    match tokio::spawn(async move { directory.handle(method, uri, body).await }).await {
        Ok(Ok(response)) => response,
        _ => error(StatusCode::SERVICE_UNAVAILABLE, None),
    }
}

fn response(status: StatusCode, body: Vec<u8>) -> Response {
    (
        status,
        [
            (header::CONTENT_TYPE, "application/scim+json"),
            (header::CACHE_CONTROL, "no-store"),
        ],
        body,
    )
        .into_response()
}

fn error(status: StatusCode, kind: Option<&str>) -> Response {
    let mut body = json!({
        "schemas":["urn:ietf:params:scim:api:messages:2.0:Error"],
        "status":status.as_u16().to_string(),
        "detail":status.canonical_reason().unwrap_or("SCIM request failed"),
    });
    if let Some(kind) = kind {
        body["scimType"] = json!(kind);
    }
    response(status, body.to_string().into_bytes())
}

fn render(result: HandleScimResponse) -> Result<Response, Unavailable> {
    let code = u16::try_from(result.status_code).map_err(|_| Unavailable)?;
    let status = StatusCode::from_u16(code).map_err(|_| Unavailable)?;
    if status.is_client_error() {
        let body = serde_json::from_slice::<Value>(&result.body).unwrap_or_default();
        let kind = body.get("scimType").and_then(Value::as_str).filter(|kind| {
            matches!(
                *kind,
                "uniqueness"
                    | "invalidFilter"
                    | "invalidValue"
                    | "invalidPath"
                    | "mutability"
                    | "noTarget"
                    | "invalidSyntax"
            )
        });
        return Ok(error(status, kind));
    }
    if !status.is_success() {
        return Err(Unavailable);
    }
    let mut response = response(status, result.body);
    for (name, value) in result.headers {
        if name.eq_ignore_ascii_case("location")
            && value.starts_with("/scim/v2/")
            && let Ok(header) = HeaderValue::from_str(&value)
        {
            response.headers_mut().insert(header::LOCATION, header);
        }
    }
    Ok(response)
}
