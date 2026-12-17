//! `suyori-core` server entrypoint.
//!
//! Reads a declarative `ServerConfig` YAML file (`--config <path>` or `SUYORI_CONFIG`),
//! validates schemas and HA capability invariants fail-fast, connects PostgreSQL when
//! configured, probes registered plugins, and serves the Public API and isolated read-only
//! `OpsService` concurrently with graceful shutdown.

#![forbid(unsafe_code)]

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use sqlx::postgres::PgPoolOptions;
use suyori_config::{InfraBackendKind, ServerConfig};
use suyori_contracts::connectrpc::Server;
use suyori_infra::postgres::run_migrations;
use suyori_server::state::LoadedPresentation;
use suyori_server::{CoreState, build_ops_router, build_public_router};
use tokio::sync::watch;

#[tokio::main]
async fn main() -> ExitCode {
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
        .map_err(|e| format!("failed loading config {}: {e}", config_path.display()))?;

    let base_dir = config_path.parent().unwrap_or_else(|| Path::new("."));
    let pres_cfg = &effective.config.presentation;
    let presentation = LoadedPresentation::load_from_paths(
        base_dir,
        &pres_cfg.catalog_files,
        &pres_cfg.smart_view_files,
        &pres_cfg.shelf_files,
    )
    .map_err(|e| format!("failed loading presentation bundles: {e}"))?;

    let needs_postgres = effective.config.server.ha_mode
        || effective.config.infrastructure.event_bus.backend == InfraBackendKind::Postgres
        || effective.config.infrastructure.distributed_cache.backend == InfraBackendKind::Postgres
        || effective.config.infrastructure.presence_store.backend == InfraBackendKind::Postgres
        || effective.config.infrastructure.lease_coordinator.backend == InfraBackendKind::Postgres
        || effective.config.infrastructure.outbox_queue.backend == "postgres";

    let pg_pool = if needs_postgres {
        let dsn = read_file_uri(&effective.config.database.postgres.dsn_file)?;
        let pool = PgPoolOptions::new()
            .max_connections(effective.config.database.postgres.max_connections.max(1))
            .connect(&dsn)
            .await
            .map_err(|e| format!("failed connecting to PostgreSQL: {e}"))?;
        run_migrations(&pool)
            .await
            .map_err(|e| format!("failed running PostgreSQL migrations: {e}"))?;
        Some(pool)
    } else {
        None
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

    let state = CoreState::new(effective, presentation, pg_pool)?;
    state.plugins.probe_all().await;

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let public_server = Server::bind(public_addr)
        .await
        .map_err(|e| format!("failed binding public listener {public_addr}: {e}"))?;
    tracing::info!(addr = %public_addr, "suyori-core Public API listening");

    let public_router = build_public_router(state.clone());
    let mut pub_rx = shutdown_rx.clone();
    let pub_task = tokio::spawn(async move {
        let _ = public_server
            .serve_with_graceful_shutdown(public_router, async move {
                let _ = pub_rx.changed().await;
            })
            .await;
    });

    let ops_task = if let Some(addr) = ops_addr {
        let ops_server = Server::bind(addr)
            .await
            .map_err(|e| format!("failed binding isolated ops listener {addr}: {e}"))?;
        tracing::info!(addr = %addr, "suyori-core isolated OpsService listening");
        let ops_router = build_ops_router(state.clone());
        let mut ops_rx = shutdown_rx.clone();
        Some(tokio::spawn(async move {
            let _ = ops_server
                .serve_with_graceful_shutdown(ops_router, async move {
                    let _ = ops_rx.changed().await;
                })
                .await;
        }))
    } else {
        None
    };

    wait_for_shutdown_signal().await;
    tracing::info!("shutdown signal received; draining listeners");
    let _ = shutdown_tx.send(true);

    let _ = pub_task.await;
    if let Some(task) = ops_task {
        let _ = task.await;
    }
    Ok(())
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

fn read_file_uri(uri: &str) -> Result<String, String> {
    let path = uri
        .strip_prefix("file://")
        .ok_or_else(|| format!("secret reference `{uri}` must start with file://"))?;
    let content = std::fs::read_to_string(path)
        .map_err(|e| format!("failed reading secret file `{path}`: {e}"))?;
    let trimmed = content.trim();
    if trimmed.is_empty() {
        return Err(format!("secret file `{path}` is empty"));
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
