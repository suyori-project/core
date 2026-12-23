//! Server, plugin and infrastructure settings.

use super::default_true;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Server listener and runtime mode settings.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerListenerConfig {
    /// Public API bind address (e.g. `0.0.0.0:8080`).
    pub public_listen: String,
    /// Optional isolated internal management bind address for `OpsService` and `/metrics`.
    #[serde(default)]
    pub ops_listen: Option<String>,
    /// Require an authenticated session with an `ops_read` role for `OpsService` and `/metrics`.
    #[serde(default)]
    pub ops_auth_required: bool,
    /// Require HA-capable infrastructure backends at startup.
    pub ha_mode: bool,
    /// Enable declarative file hot-reload.
    #[serde(default = "default_true")]
    pub hot_reload: bool,
    /// Optional OpenTelemetry collector endpoint.
    #[serde(default)]
    pub otel_endpoint: Option<String>,
    /// Explicitly allowed browser CORS origins for the Public API.
    #[serde(default)]
    pub cors_allowed_origins: Vec<String>,
    /// Set `Secure` attribute on `HttpOnly` session cookies (default `true`).
    #[serde(default = "default_true")]
    pub cookie_secure: bool,
}

/// Database connection wrapper.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DatabaseConfig {
    /// Primary PostgreSQL configuration.
    pub postgres: PostgresConfig,
}

/// PostgreSQL connection configuration (secret referenced by file URI).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PostgresConfig {
    /// `file:///...` URI containing the PostgreSQL DSN.
    pub dsn_file: String,
    /// Maximum connection pool size.
    #[serde(default = "default_max_connections")]
    pub max_connections: u32,
    /// TLS verification mode.
    #[serde(default = "default_tls_mode")]
    pub tls_mode: String,
}

/// Cryptographic key file paths.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SecurityConfig {
    /// AEAD KEK file for envelope-encrypting per-profile tracker OAuth tokens.
    pub token_encryption_key_file: String,
    /// Session signing key file.
    pub session_signing_key_file: String,
}

/// Declarative infrastructure backend selector.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InfraBackendKind {
    /// PostgreSQL HA default.
    Postgres,
    /// Optimized single-instance in-memory backend (forbidden when `ha_mode` is true).
    InMemory,
    /// Optional Valkey scale-out backend.
    Valkey,
    /// Optional Redis scale-out backend.
    Redis,
    /// Optional NATS messaging backend.
    Nats,
}

impl InfraBackendKind {
    /// Whether this backend supports multi-replica HA coordination.
    pub const fn supports_ha(self) -> bool {
        !matches!(self, Self::InMemory)
    }
}

/// Infrastructure backend reference.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InfraBackendRef {
    /// Selected backend implementation.
    pub backend: InfraBackendKind,
    /// Optional endpoint URL (required for external Valkey/Redis/NATS).
    #[serde(default)]
    pub endpoint: Option<String>,
    /// Optional `file:///...` secret reference for external backend auth.
    #[serde(default)]
    pub auth_file: Option<String>,
}

/// Client real-time transport selection.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientTransportConfig {
    /// `websocket`, `sse`, or `websocket_and_sse`.
    pub backend: String,
    /// Heartbeat interval in seconds.
    #[serde(default = "default_heartbeat_seconds")]
    pub heartbeat_seconds: u32,
}

/// Outbox queue backend configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutboxConfig {
    /// `postgres` or `nats`.
    pub backend: String,
    /// Optional endpoint for NATS.
    #[serde(default)]
    pub endpoint: Option<String>,
    /// Optional auth file URI.
    #[serde(default)]
    pub auth_file: Option<String>,
}

/// All six modular infrastructure backend declarations.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InfrastructureConfig {
    /// Cross-replica event pub/sub backend.
    pub event_bus: InfraBackendRef,
    /// Client push transport backend.
    pub client_transport: ClientTransportConfig,
    /// Distributed stale-while-revalidate cache backend.
    pub distributed_cache: InfraBackendRef,
    /// Active presence state backend.
    pub presence_store: InfraBackendRef,
    /// Durable outbound sync/notification queue.
    pub outbox_queue: OutboxConfig,
    /// Distributed background job lease coordinator.
    pub lease_coordinator: InfraBackendRef,
}

/// Circuit breaker parameters for an individual plugin.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CircuitBreakerConfig {
    /// Consecutive failures before opening the breaker.
    #[serde(default = "default_failure_threshold")]
    pub failure_threshold: u32,
    /// Cooldown seconds before entering half-open state.
    #[serde(default = "default_cooldown_seconds")]
    pub cooldown_seconds: u64,
}

impl Default for CircuitBreakerConfig {
    fn default() -> Self {
        Self {
            failure_threshold: default_failure_threshold(),
            cooldown_seconds: default_cooldown_seconds(),
        }
    }
}

/// Declarative registration of an out-of-process ConnectRPC plugin.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PluginBindingConfig {
    /// Unique identifier (`^[a-z][a-z0-9_-]{1,62}$`).
    pub id: String,
    /// ConnectRPC HTTP(S) or Unix socket URI.
    pub endpoint: String,
    /// Plugin categories implemented by this endpoint.
    pub categories: Vec<String>,
    /// Enable/disable flag.
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Per-RPC deadline in milliseconds.
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    /// Bulkhead max in-flight RPCs.
    #[serde(default = "default_max_concurrency")]
    pub max_concurrency: usize,
    /// Circuit breaker policy.
    #[serde(default)]
    pub circuit_breaker: CircuitBreakerConfig,
    /// Secret file references forwarded to plugin validation/runtime.
    #[serde(default)]
    pub secret_files: BTreeMap<String, String>,
    /// Opaque plugin-specific declarative config validated via `PluginService.ValidateConfig`.
    #[serde(default)]
    pub config: BTreeMap<String, serde_json::Value>,
}

const fn default_max_connections() -> u32 {
    20
}
fn default_tls_mode() -> String {
    "verify-full".into()
}
const fn default_heartbeat_seconds() -> u32 {
    20
}
const fn default_failure_threshold() -> u32 {
    5
}
const fn default_cooldown_seconds() -> u64 {
    60
}
const fn default_timeout_ms() -> u64 {
    10_000
}
const fn default_max_concurrency() -> usize {
    8
}
