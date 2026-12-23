//! `suyori-core` server entrypoint.
//!
//! Reads a declarative `ServerConfig` YAML file (`--config <path>` or `SUYORI_CONFIG`),
//! validates schemas and HA capability invariants fail-fast, connects PostgreSQL and runs
//! embedded SQL migrations unconditionally (zero silent in-memory fallback), probes
//! registered plugins, and serves the Public API and isolated read-only `OpsService`
//! concurrently via Axum + ConnectRPC with `/healthz`, `/readyz`, `/metrics`, and `/scim/v2/*`.

#![forbid(unsafe_code)]

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use sqlx::postgres::{PgConnectOptions, PgPoolOptions, PgSslMode};
use suyori_config::ServerConfig;
use suyori_infra::postgres::run_migrations;
use suyori_plugin_sdk::bind_axum;
use suyori_server::state::LoadedPresentation;
use suyori_server::store::SecretCipher;
use suyori_server::{
    CoreSecrets, CoreState, build_ops_axum_router, build_public_axum_router,
    build_relay_control_axum_router,
};
use tokio::sync::watch;

#[tokio::main]
async fn main() -> ExitCode {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .json()
        .init();

    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            tracing::error!(error = %err, "suyori-core exited with error");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<(), String> {
    let config_path = parse_config_path();
    let effective = ServerConfig::from_file(&config_path)
        .map_err(|e| format!("failed loading configuration: {e}"))?;

    let base_dir = config_path.parent().unwrap_or_else(|| Path::new("."));
    let pres_cfg = &effective.config.presentation;
    let presentation = LoadedPresentation::load_from_paths(
        base_dir,
        &pres_cfg.catalog_files,
        &pres_cfg.smart_view_files,
        &pres_cfg.shelf_files,
    )
    .map_err(|e| format!("failed loading presentation bundles: {e}"))?;

    // Always connect to PostgreSQL and apply migrations fail-fast (zero silent in-memory fallback).
    let dsn = read_file_uri(
        "database.postgres.dsn_file",
        &effective.config.database.postgres.dsn_file,
    )?;
    let tls = match effective.config.database.postgres.tls_mode.as_str() {
        "require" => PgSslMode::Require,
        "verify-ca" => PgSslMode::VerifyCa,
        "verify-full" => PgSslMode::VerifyFull,
        _ => return Err("invalid PostgreSQL TLS mode".into()),
    };
    let options = dsn
        .parse::<PgConnectOptions>()
        .map_err(|_| "invalid PostgreSQL connection settings")?;
    let pg_pool = PgPoolOptions::new()
        .max_connections(effective.config.database.postgres.max_connections.max(2))
        .connect_with(options.ssl_mode(tls))
        .await
        .map_err(|_| "failed connecting to PostgreSQL (check database.postgres settings and the database logs)")?;
    run_migrations(&pg_pool)
        .await
        .map_err(|e| format!("failed running PostgreSQL migrations: {e}"))?;

    // Load cryptographic key material and optional inbound SCIM bearer secret strictly from file://.
    let kek = read_file_uri(
        "security.token_encryption_key_file",
        &effective.config.security.token_encryption_key_file,
    )?;
    let _session_key = read_file_uri(
        "security.session_signing_key_file",
        &effective.config.security.session_signing_key_file,
    )?;
    let scim_bearer_token = effective
        .config
        .identity
        .scim_bearer_token_file
        .as_deref()
        .map(|uri| read_file_uri("identity.scim_bearer_token_file", uri))
        .transpose()?;
    let relay_ticket_signing_key = effective
        .config
        .media_relay
        .as_ref()
        .map(|cfg| {
            read_file_uri(
                "media_relay.ticket_signing_key_file",
                &cfg.ticket_signing_key_file,
            )
            .map(String::into_bytes)
        })
        .transpose()?;
    let relay_control_auth_token = effective
        .config
        .media_relay
        .as_ref()
        .and_then(|cfg| cfg.control_auth_token_file.as_deref())
        .map(|uri| read_file_uri("media_relay.control_auth_token_file", uri))
        .transpose()?;

    let secrets = CoreSecrets {
        cipher: SecretCipher::from_key_material(kek.as_bytes()),
        scim_bearer_token,
        relay_ticket_signing_key,
        relay_control_auth_token,
    };

    let public_addr: SocketAddr = effective
        .config
        .server
        .public_listen
        .parse()
        .map_err(|e| format!("invalid server.public_listen: {e}"))?;
    let ops_addr: Option<SocketAddr> = effective
        .config
        .server
        .ops_listen
        .as_deref()
        .map(|raw| {
            raw.parse()
                .map_err(|e| format!("invalid server.ops_listen: {e}"))
        })
        .transpose()?;
    let relay_control_addr: Option<SocketAddr> = effective
        .config
        .media_relay
        .as_ref()
        .and_then(|cfg| cfg.control_listen.as_deref())
        .map(|raw| {
            raw.parse()
                .map_err(|e| format!("invalid media_relay.control_listen: {e}"))
        })
        .transpose()?;

    let state = CoreState::connect_postgres(effective, presentation, pg_pool, secrets).await?;
    state.plugins.probe_all().await;

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let public_app = build_public_axum_router(state.clone());
    let public_server = bind_axum(public_addr, public_app)
        .await
        .map_err(|e| format!("failed binding public listener {public_addr}: {e}"))?;
    tracing::info!(addr = %public_server.local_addr(), "suyori-core Public API listening");

    let mut pub_rx = shutdown_rx.clone();
    let pub_task = tokio::spawn(async move {
        let _ = public_server
            .serve_until(async move {
                let _ = pub_rx.changed().await;
            })
            .await;
    });

    let ops_task = if let Some(addr) = ops_addr {
        let ops_app = build_ops_axum_router(state.clone());
        let ops_server = bind_axum(addr, ops_app)
            .await
            .map_err(|e| format!("failed binding isolated ops listener {addr}: {e}"))?;
        tracing::info!(addr = %ops_server.local_addr(), "suyori-core isolated OpsService listening");
        let mut ops_rx = shutdown_rx.clone();
        Some(tokio::spawn(async move {
            let _ = ops_server
                .serve_until(async move {
                    let _ = ops_rx.changed().await;
                })
                .await;
        }))
    } else {
        None
    };

    let relay_control_task = if let Some(addr) = relay_control_addr {
        let relay_app = build_relay_control_axum_router(state.clone());
        let relay_server = bind_axum(addr, relay_app)
            .await
            .map_err(|e| format!("failed binding isolated relay control listener {addr}: {e}"))?;
        tracing::info!(
            addr = %relay_server.local_addr(),
            "suyori-core isolated RelayControlService listening"
        );
        let mut relay_rx = shutdown_rx.clone();
        Some(tokio::spawn(async move {
            let _ = relay_server
                .serve_until(async move {
                    let _ = relay_rx.changed().await;
                })
                .await;
        }))
    } else {
        None
    };

    let mut workers = state.clone().start_background(shutdown_rx);
    tokio::select! {
        _ = wait_for_shutdown_signal() => {},
        _ = &mut workers => return Err("background runtime stopped unexpectedly".into()),
    }
    tracing::info!("shutdown signal received; draining listeners");
    state.signal_shutdown();
    let _ = shutdown_tx.send(true);

    let drain_limit = std::time::Duration::from_secs(3);
    let drain_pub = drain_listener(pub_task, drain_limit);
    let drain_ops = async {
        if let Some(task) = ops_task {
            drain_listener(task, drain_limit).await;
        }
    };
    let drain_relay = async {
        if let Some(task) = relay_control_task {
            drain_listener(task, drain_limit).await;
        }
    };
    tokio::join!(drain_pub, drain_ops, drain_relay);
    workers.await.map_err(|_| "background task failed")?;
    Ok(())
}

async fn drain_listener(mut task: tokio::task::JoinHandle<()>, limit: std::time::Duration) {
    if tokio::time::timeout(limit, &mut task).await.is_err() {
        tracing::warn!("listener drain timed out; aborting lingering idle connections");
        task.abort();
        let _ = task.await;
    }
}

fn parse_config_path() -> PathBuf {
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        if arg == "--config"
            && let Some(val) = args.next()
        {
            return PathBuf::from(val);
        }
    }
    std::env::var("SUYORI_CONFIG")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("/etc/suyori/config.yaml"))
}

fn read_file_uri(field: &'static str, uri: &str) -> Result<String, String> {
    let path = uri
        .strip_prefix("file://")
        .ok_or_else(|| format!("{field} must start with file://"))?;
    let content = std::fs::read_to_string(path)
        .map_err(|e| format!("failed reading {field}: {}", e.kind()))?;
    let trimmed = content.trim();
    if trimmed.is_empty() {
        return Err(format!("file for {field} is empty"));
    }
    Ok(trimmed.to_string())
}

async fn wait_for_shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}
