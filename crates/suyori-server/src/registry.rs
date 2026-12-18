//! Resilient out-of-process ConnectRPC plugin registry with per-plugin circuit breakers,
//! concurrency bulkheads, deadline enforcement, and health/rate-limit tracking (ADR-0001).

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

use http::Uri;
use suyori_config::PluginBindingConfig;
use suyori_contracts::buffa::{EnumValue, MessageField};
use suyori_contracts::buffa_types::google::protobuf::Timestamp;
use suyori_contracts::connectrpc::Protocol;
use suyori_contracts::connectrpc::client::{ClientConfig, HttpClient};
use suyori_contracts::suyori::common::v1::{CircuitBreakerState, HealthState};
use suyori_contracts::suyori::ops::v1::PluginStatusRecord;
use suyori_contracts::suyori::plugin::v1::{
    GetManifestRequest, GetRateLimitStatusRequest, HealthCheckRequest, PluginCategory,
    PluginManifest, PluginServiceClient, RateLimitBucket,
};
use suyori_plugin_sdk::build_http_client;
use thiserror::Error;
use time::OffsetDateTime;
use tokio::sync::{RwLock, Semaphore};

use crate::metrics::MetricsRegistry;

/// Errors returned when invoking an out-of-process ConnectRPC plugin.
#[derive(Debug, Error)]
pub enum PluginCallError {
    /// Plugin ID not registered or disabled.
    #[error("plugin `{0}` not found or disabled")]
    NotFound(String),
    /// Circuit breaker is open and cooldown has not yet elapsed.
    #[error("plugin `{0}` circuit breaker is open")]
    CircuitOpen(String),
    /// Plugin bulkhead concurrency limit reached.
    #[error("plugin `{0}` concurrency bulkhead saturated")]
    BulkheadSaturated(String),
    /// RPC exceeded configured `timeout_ms`.
    #[error("plugin `{0}` timed out after {1}ms")]
    TimedOut(String, u64),
    /// Invalid configured endpoint URI.
    #[error("plugin `{0}` has invalid endpoint URI `{1}`: {2}")]
    InvalidEndpoint(String, String, String),
    /// Upstream ConnectRPC / transport error.
    #[error("plugin `{0}` RPC failed: {1}")]
    Rpc(String, String),
}

/// Per-plugin circuit breaker state machine.
#[derive(Debug, Clone)]
pub struct CircuitBreaker {
    failure_threshold: u32,
    cooldown: Duration,
    consecutive_failures: u32,
    opened_at: Option<Instant>,
}

impl CircuitBreaker {
    /// Construct a closed circuit breaker with explicit threshold and cooldown.
    pub fn new(failure_threshold: u32, cooldown_seconds: u64) -> Self {
        Self {
            failure_threshold: failure_threshold.max(1),
            cooldown: Duration::from_secs(cooldown_seconds.max(1)),
            consecutive_failures: 0,
            opened_at: None,
        }
    }

    /// Compute current observable breaker state.
    pub fn state(&self, now: Instant) -> CircuitBreakerState {
        match self.opened_at {
            None => CircuitBreakerState::CIRCUIT_BREAKER_STATE_CLOSED,
            Some(opened) if now.duration_since(opened) >= self.cooldown => {
                CircuitBreakerState::CIRCUIT_BREAKER_STATE_HALF_OPEN
            }
            Some(_) => CircuitBreakerState::CIRCUIT_BREAKER_STATE_OPEN,
        }
    }

    /// Return `true` if a call is currently permitted (Closed or HalfOpen probe).
    pub fn allow_request(&self, now: Instant) -> bool {
        !matches!(
            self.state(now),
            CircuitBreakerState::CIRCUIT_BREAKER_STATE_OPEN
        )
    }

    /// Record a successful call, closing the circuit breaker.
    pub fn record_success(&mut self) {
        self.consecutive_failures = 0;
        self.opened_at = None;
    }

    /// Record a failed call, opening the breaker once threshold is reached.
    pub fn record_failure(&mut self, now: Instant) {
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        if self.consecutive_failures >= self.failure_threshold {
            self.opened_at = Some(now);
        }
    }
}

/// Mutable runtime telemetry tracked for each configured plugin.
#[derive(Debug)]
struct PluginRuntimeState {
    manifest: Option<PluginManifest>,
    health: HealthState,
    breaker: CircuitBreaker,
    rate_limits: Vec<RateLimitBucket>,
    total_requests: u64,
    total_errors: u64,
    last_checked_at: Option<OffsetDateTime>,
    last_error: String,
}

/// Live handle to one registered out-of-process ConnectRPC plugin.
pub struct PluginEntry {
    /// Static declarative binding.
    pub config: PluginBindingConfig,
    bulkhead: Arc<Semaphore>,
    runtime: RwLock<PluginRuntimeState>,
}

impl PluginEntry {
    fn new(config: PluginBindingConfig) -> Self {
        let breaker = CircuitBreaker::new(
            config.circuit_breaker.failure_threshold,
            config.circuit_breaker.cooldown_seconds,
        );
        let bulkhead = Arc::new(Semaphore::new(config.max_concurrency.max(1)));
        Self {
            config,
            bulkhead,
            runtime: RwLock::new(PluginRuntimeState {
                manifest: None,
                health: HealthState::HEALTH_STATE_UNSPECIFIED,
                breaker,
                rate_limits: Vec::new(),
                total_requests: 0,
                total_errors: 0,
                last_checked_at: None,
                last_error: String::new(),
            }),
        }
    }

    /// Build a ConnectRPC [`ClientConfig`] pointing to this plugin's HTTP endpoint.
    pub fn client_config(&self) -> Result<ClientConfig, PluginCallError> {
        let uri: Uri = self.config.endpoint.parse().map_err(|err| {
            PluginCallError::InvalidEndpoint(
                self.config.id.clone(),
                self.config.endpoint.clone(),
                format!("{err}"),
            )
        })?;
        Ok(ClientConfig::new(uri).with_protocol(Protocol::Connect))
    }

    /// Snapshot current health/circuit/rate-limit state for read-only `OpsService`.
    pub async fn status_record(&self) -> PluginStatusRecord {
        let rt = self.runtime.read().await;
        let now_inst = Instant::now();
        let manifest = rt.manifest.clone().unwrap_or_else(|| PluginManifest {
            id: self.config.id.clone(),
            name: self.config.id.clone(),
            version: "unknown".into(),
            contract_version: suyori_contracts::CONTRACT_VERSION.into(),
            license_spdx: "UNKNOWN".into(),
            categories: self
                .config
                .categories
                .iter()
                .map(|c| EnumValue::from(parse_category(c)))
                .collect(),
            ..Default::default()
        });

        PluginStatusRecord {
            manifest: MessageField::some(manifest),
            endpoint: self.config.endpoint.clone(),
            health: EnumValue::from(rt.health),
            circuit_breaker: EnumValue::from(rt.breaker.state(now_inst)),
            rate_limits: rt.rate_limits.clone(),
            total_requests: rt.total_requests,
            total_errors: rt.total_errors,
            last_checked_at: rt
                .last_checked_at
                .map(chrono_to_proto_ts)
                .map(MessageField::some)
                .unwrap_or_default(),
            last_error: rt.last_error.clone(),
            ..Default::default()
        }
    }
}

/// Registry managing all declared out-of-process plugins.
pub struct PluginRegistry {
    entries: BTreeMap<String, Arc<PluginEntry>>,
    metrics: MetricsRegistry,
}

impl PluginRegistry {
    /// Construct registry from declarative `ServerConfig.plugins`.
    pub fn from_config(bindings: &[PluginBindingConfig], metrics: MetricsRegistry) -> Self {
        let mut entries = BTreeMap::new();
        for binding in bindings {
            if binding.enabled {
                entries.insert(
                    binding.id.clone(),
                    Arc::new(PluginEntry::new(binding.clone())),
                );
            }
        }
        Self { entries, metrics }
    }

    /// Build a ConnectRPC [`HttpClient`] matching the scheme (`http://` or `https://`) of `cfg`.
    pub fn http_client_for(cfg: &ClientConfig) -> Result<HttpClient, String> {
        build_http_client(cfg.base_uri()).map_err(|e| e.to_string())
    }

    /// Retrieve an enabled plugin handle by ID.
    pub fn get(&self, plugin_id: &str) -> Result<Arc<PluginEntry>, PluginCallError> {
        self.entries
            .get(plugin_id)
            .cloned()
            .ok_or_else(|| PluginCallError::NotFound(plugin_id.to_string()))
    }

    /// Return all enabled plugins implementing the requested category string (e.g., `identity`, `indexer`).
    pub fn by_category(&self, category: &str) -> Vec<Arc<PluginEntry>> {
        self.entries
            .values()
            .filter(|entry| {
                entry
                    .config
                    .categories
                    .iter()
                    .any(|c| c.eq_ignore_ascii_case(category))
            })
            .cloned()
            .collect()
    }

    /// Execute an async RPC against a plugin guarded by circuit breaker, bulkhead, and timeout.
    pub async fn execute_guarded<F, T>(
        &self,
        plugin_id: &str,
        op: impl FnOnce(ClientConfig) -> F,
    ) -> Result<T, PluginCallError>
    where
        F: Future<Output = Result<T, String>>,
    {
        let entry = self.get(plugin_id)?;
        let now_inst = Instant::now();
        {
            let rt = entry.runtime.read().await;
            if !rt.breaker.allow_request(now_inst) {
                return Err(PluginCallError::CircuitOpen(plugin_id.to_string()));
            }
        }

        let _permit = entry
            .bulkhead
            .clone()
            .try_acquire_owned()
            .map_err(|_| PluginCallError::BulkheadSaturated(plugin_id.to_string()))?;

        let cfg = entry.client_config()?;
        let timeout_ms = entry.config.timeout_ms.max(100);
        self.metrics.plugin_requests_total.inc();

        let result = match tokio::time::timeout(Duration::from_millis(timeout_ms), op(cfg)).await {
            Ok(Ok(val)) => Ok(val),
            Ok(Err(msg)) => Err(PluginCallError::Rpc(plugin_id.to_string(), msg)),
            Err(_) => Err(PluginCallError::TimedOut(plugin_id.to_string(), timeout_ms)),
        };

        let mut rt = entry.runtime.write().await;
        rt.total_requests = rt.total_requests.saturating_add(1);
        match &result {
            Ok(_) => {
                rt.breaker.record_success();
                rt.last_error.clear();
            }
            Err(err) => {
                self.metrics.plugin_errors_total.inc();
                rt.total_errors = rt.total_errors.saturating_add(1);
                rt.breaker.record_failure(Instant::now());
                rt.last_error = err.to_string();
                rt.health = HealthState::HEALTH_STATE_UNHEALTHY;
            }
        }

        result
    }

    /// Probe one plugin's `PluginService` (`GetManifest`, `HealthCheck`, `GetRateLimitStatus`).
    pub async fn probe_plugin(&self, plugin_id: &str) -> Result<(), PluginCallError> {
        let entry = self.get(plugin_id)?;
        let (manifest, health_state, health_msg, rate_limits) = self
            .execute_guarded(plugin_id, |cfg| async move {
                let http = build_http_client(cfg.base_uri()).map_err(|e| e.to_string())?;
                let client = PluginServiceClient::new(http, cfg);
                let manifest = client
                    .get_manifest(GetManifestRequest::default())
                    .await
                    .map_err(|e| format!("GetManifest: {e}"))?
                    .into_view()
                    .to_owned_message()
                    .manifest
                    .into_option();
                let health = client
                    .health_check(HealthCheckRequest::default())
                    .await
                    .map_err(|e| format!("HealthCheck: {e}"))?
                    .into_view()
                    .to_owned_message();
                let limits = client
                    .get_rate_limit_status(GetRateLimitStatusRequest::default())
                    .await
                    .map_err(|e| format!("GetRateLimitStatus: {e}"))?
                    .into_view()
                    .to_owned_message()
                    .buckets;
                Ok((
                    manifest,
                    health
                        .state
                        .as_known()
                        .unwrap_or(HealthState::HEALTH_STATE_DEGRADED),
                    health.message,
                    limits,
                ))
            })
            .await?;

        let mut rt = entry.runtime.write().await;
        if let Some(m) = manifest {
            rt.manifest = Some(m);
        }
        rt.health = health_state;
        rt.rate_limits = rate_limits;
        rt.last_checked_at = Some(OffsetDateTime::now_utc());
        if health_state != HealthState::HEALTH_STATE_HEALTHY {
            rt.last_error = health_msg;
        }
        Ok(())
    }

    /// Probe all registered enabled plugins sequentially/best-effort without aborting startup.
    pub async fn probe_all(&self) {
        let ids: Vec<String> = self.entries.keys().cloned().collect();
        for id in ids {
            if let Err(err) = self.probe_plugin(&id).await {
                tracing::warn!(plugin_id = %id, error = %err, "plugin health probe failed");
            }
        }
    }

    /// Collect all plugin statuses for `OpsService.ListPluginStatuses`.
    pub async fn list_statuses(&self) -> Vec<PluginStatusRecord> {
        let mut out = Vec::with_capacity(self.entries.len());
        for entry in self.entries.values() {
            out.push(entry.status_record().await);
        }
        out
    }

    /// Return counts `(total, degraded, unhealthy)` for `OpsService.GetSystemOverview`.
    pub async fn health_counts(&self) -> (u32, u32, u32) {
        let mut total = 0u32;
        let mut degraded = 0u32;
        let mut unhealthy = 0u32;
        for entry in self.entries.values() {
            total += 1;
            let rt = entry.runtime.read().await;
            match rt.health {
                HealthState::HEALTH_STATE_DEGRADED => degraded += 1,
                HealthState::HEALTH_STATE_UNHEALTHY => unhealthy += 1,
                _ => {}
            }
        }
        (total, degraded, unhealthy)
    }
}

/// Convert `time::OffsetDateTime` into Protobuf `Timestamp`.
pub fn chrono_to_proto_ts(dt: OffsetDateTime) -> Timestamp {
    Timestamp {
        seconds: dt.unix_timestamp(),
        nanos: i32::try_from(dt.nanosecond()).unwrap_or(0),
        ..Default::default()
    }
}

fn parse_category(raw: &str) -> PluginCategory {
    match raw {
        "identity" => PluginCategory::PLUGIN_CATEGORY_IDENTITY,
        "library" => PluginCategory::PLUGIN_CATEGORY_LIBRARY,
        "metadata" => PluginCategory::PLUGIN_CATEGORY_METADATA,
        "mapping" => PluginCategory::PLUGIN_CATEGORY_MAPPING,
        "catalog" => PluginCategory::PLUGIN_CATEGORY_CATALOG,
        "recommendation" => PluginCategory::PLUGIN_CATEGORY_RECOMMENDATION,
        "indexer" => PluginCategory::PLUGIN_CATEGORY_INDEXER,
        "release_intelligence" => PluginCategory::PLUGIN_CATEGORY_RELEASE_INTELLIGENCE,
        "source" => PluginCategory::PLUGIN_CATEGORY_SOURCE,
        "storage" => PluginCategory::PLUGIN_CATEGORY_STORAGE,
        "subtitles" => PluginCategory::PLUGIN_CATEGORY_SUBTITLES,
        "playback_enrichment" => PluginCategory::PLUGIN_CATEGORY_PLAYBACK_ENRICHMENT,
        "playback_transform" => PluginCategory::PLUGIN_CATEGORY_PLAYBACK_TRANSFORM,
        "notifications" => PluginCategory::PLUGIN_CATEGORY_NOTIFICATIONS,
        "presence" => PluginCategory::PLUGIN_CATEGORY_PRESENCE,
        "import_export" => PluginCategory::PLUGIN_CATEGORY_IMPORT_EXPORT,
        _ => PluginCategory::PLUGIN_CATEGORY_UNSPECIFIED,
    }
}
