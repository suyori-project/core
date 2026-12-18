//! Typed declarative server configuration matching `schemas/v1/config.schema.json`.

use std::collections::BTreeMap;
use std::path::Path;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::ConfigError;
use crate::schema::{CONFIG_SCHEMA_JSON, validate_against_schema};

/// Top-level `ServerConfig` document (`suyori.io/v1`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerConfig {
    /// Must be `suyori.io/v1`.
    #[serde(rename = "apiVersion")]
    pub api_version: String,
    /// Must be `ServerConfig`.
    pub kind: String,
    /// HTTP/ConnectRPC listener and HA mode settings.
    pub server: ServerListenerConfig,
    /// Primary PostgreSQL settings.
    pub database: DatabaseConfig,
    /// File paths for cryptographic keys.
    pub security: SecurityConfig,
    /// Modular infrastructure backend selections.
    pub infrastructure: InfrastructureConfig,
    /// Registered out-of-process ConnectRPC plugins.
    #[serde(default)]
    pub plugins: Vec<PluginBindingConfig>,
    /// Identity and RBAC policy bindings.
    #[serde(default)]
    pub identity: IdentityConfig,
    /// Metadata caching and per-domain field precedence.
    #[serde(default)]
    pub metadata: MetadataConfig,
    /// Library sync roles and partial-capability degradation rules.
    #[serde(default)]
    pub library_sync: LibrarySyncConfig,
    /// Declarative release ranking profiles and guardrails.
    #[serde(default)]
    pub ranking_profiles: BTreeMap<String, RankingProfileConfig>,
    /// Per-source/client/user playback delivery and transform policies.
    #[serde(default)]
    pub delivery_policies: BTreeMap<String, DeliveryPolicyConfig>,
    /// Paths to declarative Catalog, SmartView, and Shelf bundles.
    #[serde(default)]
    pub presentation: PresentationConfig,
}

/// Server listener and runtime mode settings.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerListenerConfig {
    /// Public API bind address (e.g. `0.0.0.0:8080`).
    pub public_listen: String,
    /// Optional isolated internal management bind address for `OpsService` and `/metrics`.
    #[serde(default)]
    pub ops_listen: Option<String>,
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

/// How first-time authenticated OIDC principals are provisioned into `users`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProvisioningMode {
    /// Automatically create a user + default profile on first OIDC login.
    #[default]
    Jit,
    /// Require users to exist and be active via inbound SCIM 2.0 before OIDC login.
    ScimOnly,
}

/// Identity provider and RBAC declarations.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IdentityConfig {
    /// Default identity plugin ID.
    #[serde(default)]
    pub default_provider_plugin_id: Option<String>,
    /// Allow profiles to link external library trackers via self-service OAuth.
    #[serde(default = "default_true")]
    pub self_service_tracker_oauth: bool,
    /// User provisioning policy (`jit` or `scim_only`).
    #[serde(default)]
    pub provisioning_mode: ProvisioningMode,
    /// Lifetime in seconds for server-issued sessions (default 7 days).
    #[serde(default = "default_session_ttl")]
    pub session_ttl_seconds: u64,
    /// Optional `file://` bearer token authorizing inbound SCIM 2.0 provisioning requests.
    #[serde(default)]
    pub scim_bearer_token_file: Option<String>,
    /// Declarative RBAC roles and OIDC/SCIM group mappings.
    #[serde(default)]
    pub rbac: RbacConfig,
}

impl Default for IdentityConfig {
    fn default() -> Self {
        Self {
            default_provider_plugin_id: None,
            self_service_tracker_oauth: true,
            provisioning_mode: ProvisioningMode::Jit,
            session_ttl_seconds: default_session_ttl(),
            scim_bearer_token_file: None,
            rbac: RbacConfig::default(),
        }
    }
}

/// RBAC roles and claim mappings.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RbacConfig {
    /// Named roles and capabilities.
    #[serde(default)]
    pub roles: BTreeMap<String, RbacRoleConfig>,
    /// External OIDC/SCIM group -> role names mapping.
    #[serde(default)]
    pub group_mappings: BTreeMap<String, Vec<String>>,
}

/// Capabilities assigned to an RBAC role.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RbacRoleConfig {
    /// Read-only access to `OpsService`.
    #[serde(default)]
    pub ops_read: bool,
    /// Can create multiple viewing profiles under one account.
    #[serde(default)]
    pub multi_profile: bool,
    /// Maximum profiles allowed for this role.
    #[serde(default = "default_one")]
    pub max_profiles: u32,
    /// Can host Watch Together rooms.
    #[serde(default = "default_true")]
    pub watch_together_host: bool,
    /// Default ranking profile name.
    #[serde(default)]
    pub ranking_profile: Option<String>,
    /// Default playback delivery policy name.
    #[serde(default)]
    pub delivery_policy: Option<String>,
}

/// Metadata mediation and cache TTL config.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct MetadataConfig {
    /// Fresh cache TTL in seconds.
    #[serde(default = "default_cache_ttl")]
    pub cache_ttl_seconds: u64,
    /// Stale-while-revalidate window in seconds.
    #[serde(default = "default_swr_ttl")]
    pub stale_while_revalidate_seconds: u64,
    /// Per-domain metadata field precedence (`anime`, `show`, `movie`).
    #[serde(default)]
    pub domain_precedence: BTreeMap<String, BTreeMap<String, Vec<String>>>,
}

/// Library sync scheduler and tracker declarations.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct LibrarySyncConfig {
    /// Base polling cadence in seconds.
    #[serde(default = "default_poll_interval")]
    pub poll_interval_seconds: u64,
    /// Declared tracker sync policies.
    #[serde(default)]
    pub trackers: Vec<TrackerSyncConfig>,
}

/// Per-tracker sync policy.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TrackerSyncConfig {
    /// Target `library` plugin ID.
    pub plugin_id: String,
    /// Domains synchronized by this binding (`anime`, `show`, `movie`).
    pub domains: Vec<String>,
    /// `bidirectional`, `push_only`, or `pull_only`.
    pub sync_role: String,
    /// Conflict resolution rule (`non_regressive_merge`, `prefer_local`, `prefer_remote`, `manual_review`).
    #[serde(default = "default_conflict_policy")]
    pub conflict_policy: String,
    /// Degradation policy when remote tracker lacks a status (`skip_status_push` or `map_to_fallback`).
    #[serde(default = "default_unsupported_status_strategy")]
    pub unsupported_status_strategy: String,
    /// Optional explicit fallback status map.
    #[serde(default)]
    pub status_fallback_map: BTreeMap<String, String>,
}

/// Release ranking and acquisition guardrails.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RankingProfileConfig {
    /// Hard guardrail disallowing uncached acquisition unless explicitly disabled.
    #[serde(default = "default_true")]
    pub cached_only: bool,
    /// Optional maximum release size in bytes.
    #[serde(default)]
    pub max_size_bytes: Option<u64>,
    /// Permitted release protocols.
    #[serde(default)]
    pub allowed_protocols: Vec<String>,
    /// Rule packs requested from `release_intelligence` plugins.
    #[serde(default)]
    pub rule_packs: Vec<String>,
    /// Custom signal weights applied during ranking.
    #[serde(default)]
    pub signal_weights: BTreeMap<String, i32>,
}

/// Playback delivery and optional transform worker policy.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeliveryPolicyConfig {
    /// Prefer direct CDN redirects without server proxying.
    #[serde(default = "default_true")]
    pub prefer_direct_redirect: bool,
    /// Allow lossless container remuxing via optional transform worker.
    #[serde(default = "default_true")]
    pub allow_lossless_remux: bool,
    /// Allow audio-only transcoding via optional transform worker.
    #[serde(default = "default_true")]
    pub allow_audio_transcode: bool,
    /// Allow full video transcoding as a last resort.
    #[serde(default)]
    pub allow_video_transcode: bool,
    /// Preserve ASS/SSA subtitle styling wherever possible.
    #[serde(default = "default_true")]
    pub preserve_ass_subtitles: bool,
    /// Preserve embedded fonts.
    #[serde(default = "default_true")]
    pub preserve_embedded_fonts: bool,
    /// Preserve chapter marks.
    #[serde(default = "default_true")]
    pub preserve_chapters: bool,
    /// Preserve HDR metadata.
    #[serde(default = "default_true")]
    pub preserve_hdr_metadata: bool,
    /// Ordered hardware acceleration preference (`qsv`, `vaapi`, `nvenc`, `none`).
    #[serde(default)]
    pub preferred_hw_accel: Vec<String>,
    /// Maximum concurrent transform sessions allowed under this policy.
    #[serde(default = "default_max_transforms")]
    pub max_concurrent_transforms: u32,
}

impl Default for DeliveryPolicyConfig {
    fn default() -> Self {
        Self {
            prefer_direct_redirect: true,
            allow_lossless_remux: true,
            allow_audio_transcode: true,
            allow_video_transcode: false,
            preserve_ass_subtitles: true,
            preserve_embedded_fonts: true,
            preserve_chapters: true,
            preserve_hdr_metadata: true,
            preferred_hw_accel: vec!["none".into()],
            max_concurrent_transforms: default_max_transforms(),
        }
    }
}

/// Included presentation bundle file paths.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PresentationConfig {
    /// Paths to `CatalogBundle` YAML files.
    #[serde(default)]
    pub catalog_files: Vec<String>,
    /// Paths to `SmartViewBundle` YAML files.
    #[serde(default)]
    pub smart_view_files: Vec<String>,
    /// Paths to `ShelfBundle` YAML files.
    #[serde(default)]
    pub shelf_files: Vec<String>,
}

/// Effective validated configuration plus secret-redacted diagnostic representation.
#[derive(Debug, Clone)]
pub struct EffectiveConfig {
    /// Validated strongly typed config.
    pub config: ServerConfig,
    /// Hex SHA-256 fingerprint of the canonical redacted configuration.
    pub sha256: String,
    /// Secret-redacted YAML suitable for read-only `OpsService.GetEffectiveConfig`.
    pub redacted_yaml: String,
}

impl ServerConfig {
    /// Load, JSON-Schema validate, and topology-verify a `ServerConfig` YAML file.
    pub fn from_file(path: impl AsRef<Path>) -> Result<EffectiveConfig, ConfigError> {
        let path_ref = path.as_ref();
        let raw = std::fs::read_to_string(path_ref).map_err(|source| ConfigError::Io {
            path: path_ref.display().to_string(),
            source,
        })?;
        Self::from_yaml_str(&raw)
    }

    /// Parse, JSON-Schema validate, and topology-verify a `ServerConfig` YAML string.
    pub fn from_yaml_str(raw: &str) -> Result<EffectiveConfig, ConfigError> {
        let json_val: serde_json::Value = serde_norway::from_str(raw)?;
        validate_against_schema("config.schema.json", CONFIG_SCHEMA_JSON, &json_val)?;

        let config: ServerConfig = serde_json::from_value(json_val)?;
        config.validate_topology()?;

        let redacted_yaml = config.render_redacted_yaml()?;
        let mut hasher = Sha256::new();
        hasher.update(redacted_yaml.as_bytes());
        let sha256 = format!("{:x}", hasher.finalize());

        Ok(EffectiveConfig {
            config,
            sha256,
            redacted_yaml,
        })
    }

    /// Enforce explicit HA capability and consistency invariants at startup (ADR-0008).
    pub fn validate_topology(&self) -> Result<(), ConfigError> {
        let infra = &self.infrastructure;
        let checks = [
            ("event_bus", &infra.event_bus),
            ("distributed_cache", &infra.distributed_cache),
            ("presence_store", &infra.presence_store),
            ("lease_coordinator", &infra.lease_coordinator),
        ];

        for (name, spec) in checks {
            if self.server.ha_mode && !spec.backend.supports_ha() {
                return Err(ConfigError::IncompatibleTopology(format!(
                    "server.ha_mode is true, but infrastructure.{name}.backend is `in_memory` \
                     which does not support multi-replica coordination; use `postgres`, `valkey`, `redis`, or `nats`"
                )));
            }
            if matches!(
                spec.backend,
                InfraBackendKind::Valkey | InfraBackendKind::Redis | InfraBackendKind::Nats
            ) && spec
                .endpoint
                .as_deref()
                .map(str::trim)
                .unwrap_or("")
                .is_empty()
            {
                return Err(ConfigError::IncompatibleTopology(format!(
                    "infrastructure.{name}.endpoint is required for backend `{:?}`",
                    spec.backend
                )));
            }
        }

        // Ensure plugin IDs are unique.
        let mut seen = std::collections::BTreeSet::new();
        for plugin in &self.plugins {
            if !seen.insert(plugin.id.as_str()) {
                return Err(ConfigError::IncompatibleTopology(format!(
                    "duplicate plugin id `{}` in server configuration",
                    plugin.id
                )));
            }
        }

        Ok(())
    }

    /// Render a deterministic YAML snapshot with all secret file references redacted.
    pub fn render_redacted_yaml(&self) -> Result<String, ConfigError> {
        let mut cloned = self.clone();
        cloned.database.postgres.dsn_file = "[REDACTED]".into();
        cloned.security.token_encryption_key_file = "[REDACTED]".into();
        cloned.security.session_signing_key_file = "[REDACTED]".into();

        for spec in [
            &mut cloned.infrastructure.event_bus,
            &mut cloned.infrastructure.distributed_cache,
            &mut cloned.infrastructure.presence_store,
            &mut cloned.infrastructure.lease_coordinator,
        ] {
            if spec.auth_file.is_some() {
                spec.auth_file = Some("[REDACTED]".into());
            }
        }
        if cloned.infrastructure.outbox_queue.auth_file.is_some() {
            cloned.infrastructure.outbox_queue.auth_file = Some("[REDACTED]".into());
        }
        if cloned.identity.scim_bearer_token_file.is_some() {
            cloned.identity.scim_bearer_token_file = Some("[REDACTED]".into());
        }
        for plugin in &mut cloned.plugins {
            for val in plugin.secret_files.values_mut() {
                *val = "[REDACTED]".into();
            }
        }
        Ok(serde_norway::to_string(&cloned)?)
    }
}

const fn default_true() -> bool {
    true
}
const fn default_one() -> u32 {
    1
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
const fn default_cache_ttl() -> u64 {
    86_400
}
const fn default_swr_ttl() -> u64 {
    604_800
}
const fn default_poll_interval() -> u64 {
    300
}
fn default_conflict_policy() -> String {
    "non_regressive_merge".into()
}
fn default_unsupported_status_strategy() -> String {
    "skip_status_push".into()
}
const fn default_max_transforms() -> u32 {
    2
}
const fn default_session_ttl() -> u64 {
    604_800
}
