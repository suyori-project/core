//! Modular Public Client API (`suyori.api.v1.*`) + HTTP routes (`/healthz`, `/readyz`,
//! `/scim/v2/*`, `/metrics`, CORS).

pub mod auth;
pub mod conversions;
mod discovery;
pub mod library;
pub mod media;
pub mod playback;
mod portability;
pub mod profiles;
pub mod sync_runtime;
pub mod views;
pub mod watch_together;

use std::sync::Arc;

use axum::Json;
use axum::extract::State;
use axum::http::{HeaderValue, Method, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{any, get};
use suyori_contracts::connectrpc::Router as ConnectRouter;
use suyori_contracts::suyori::api::v1::{
    AuthServiceExt, DataPortabilityServiceExt, LibraryServiceExt, MediaServiceExt,
    PlaybackServiceExt, ProfileServiceExt, ViewServiceExt, WatchTogetherServiceExt,
};
use tower_http::cors::{AllowOrigin, CorsLayer};

use crate::auth_ctx::require_ops_http_read;
use crate::ops::build_ops_router;
use crate::state::CoreState;

use self::auth::{AuthServiceImpl, handle_scim_http};
use self::library::LibraryServiceImpl;
use self::media::MediaServiceImpl;
use self::playback::PlaybackServiceImpl;
use self::profiles::ProfileServiceImpl;
use self::views::ViewServiceImpl;
use self::watch_together::WatchTogetherServiceImpl;

/// Assemble the ConnectRPC Public API router (8 services, zero `OpsService`).
pub fn build_public_router(state: Arc<CoreState>) -> ConnectRouter {
    let router = ConnectRouter::new();
    let router = Arc::new(AuthServiceImpl::new(state.clone())).register(router);
    let router = Arc::new(portability::Service::new(state.clone())).register(router);
    let router = Arc::new(ProfileServiceImpl::new(state.clone())).register(router);
    let router = Arc::new(LibraryServiceImpl::new(state.clone())).register(router);
    let router = Arc::new(MediaServiceImpl::new(state.clone())).register(router);
    let router = Arc::new(ViewServiceImpl::new(state.clone())).register(router);
    let router = Arc::new(PlaybackServiceImpl::new(state.clone())).register(router);
    Arc::new(WatchTogetherServiceImpl::new(state)).register(router)
}

/// Assemble the complete Public API Axum router with `/healthz`, `/readyz`,
/// inbound `/scim/v2/*`, CORS, and the 8 ConnectRPC Public API services.
pub fn build_public_axum_router(state: Arc<CoreState>) -> axum::Router {
    let connect_service = build_public_router(state.clone()).into_axum_service();
    let cors = build_cors_layer(&state.effective_config.config.server.cors_allowed_origins);

    let app = axum::Router::new()
        .route("/healthz", get(healthz_handler))
        .route("/readyz", get(readyz_handler))
        .route("/ws/watch-together/{room_id}", get(watch_together::upgrade))
        .route("/scim/v2/{*path}", any(handle_scim_http))
        .route("/scim/v2", any(handle_scim_http))
        .with_state(state)
        .fallback_service(connect_service);

    if let Some(layer) = cors {
        app.layer(layer)
    } else {
        app
    }
}

/// Assemble the isolated read-only management Axum router (`/healthz`, `/metrics`, `OpsService`,
/// and `RelayControlService` when `media_relay` is enabled without a dedicated `control_listen`).
pub fn build_ops_axum_router(state: Arc<CoreState>) -> axum::Router {
    let mut connect = build_ops_router(state.clone());
    if let Some(relay) = &state.effective_config.config.media_relay
        && relay.control_listen.is_none()
    {
        connect = suyori_contracts::suyori::relay::v1::RelayControlServiceExt::register(
            Arc::new(crate::relay::RelayControlServiceImpl::new(state.clone())),
            connect,
        );
    }
    let ops_service = connect.into_axum_service();
    axum::Router::new()
        .route("/healthz", get(healthz_handler))
        .route("/metrics", get(metrics_handler))
        .with_state(state)
        .fallback_service(ops_service)
}

async fn healthz_handler() -> impl IntoResponse {
    (StatusCode::OK, Json(serde_json::json!({ "status": "ok" })))
}

async fn readyz_handler(State(state): State<Arc<CoreState>>) -> impl IntoResponse {
    match state.store.ping().await {
        Ok(()) => (
            StatusCode::OK,
            Json(serde_json::json!({ "status": "ready" })),
        ),
        Err(err) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({ "status": "not_ready", "error": err })),
        ),
    }
}

async fn metrics_handler(
    State(state): State<Arc<CoreState>>,
    headers: http::HeaderMap,
) -> Result<impl IntoResponse, StatusCode> {
    require_ops_http_read(&state, &headers).await?;
    let (pending, failed) = state
        .outbox
        .counts(None)
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    let rooms = state
        .store
        .count_watch_together_rooms()
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    state.metrics.active_watch_together_rooms.set(rooms as i64);
    state.metrics.pending_outbox_items.set(pending);
    state.metrics.failed_outbox_items.set(failed);
    let body = state.metrics.render_openmetrics();
    Ok((
        StatusCode::OK,
        [(
            http::header::CONTENT_TYPE,
            "application/openmetrics-text; version=1.0.0; charset=utf-8",
        )],
        body,
    ))
}

fn build_cors_layer(origins: &[String]) -> Option<CorsLayer> {
    let parsed: Vec<HeaderValue> = origins
        .iter()
        .filter_map(|o| HeaderValue::from_str(o.trim()).ok())
        .collect();
    if parsed.is_empty() {
        return None;
    }
    Some(
        CorsLayer::new()
            .allow_origin(AllowOrigin::list(parsed))
            .allow_methods([Method::GET, Method::POST, Method::OPTIONS])
            .allow_headers([
                http::header::AUTHORIZATION,
                http::header::CONTENT_TYPE,
                http::header::HeaderName::from_static("connect-protocol-version"),
                http::header::HeaderName::from_static("connect-timeout-ms"),
            ])
            .allow_credentials(true),
    )
}
