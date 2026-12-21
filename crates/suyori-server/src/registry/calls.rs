//! A broken optional feature must not interrupt unrelated requests or cleanup.
//! All calls still share the plugin's concurrency limit and main breaker.
use super::{CircuitBreaker, PluginCallError, PluginRegistry, PluginRuntimeState};
use std::{
    future::Future,
    time::{Duration, Instant},
};
use suyori_contracts::{connectrpc::client::ClientConfig, suyori::common::v1::HealthState};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum OptionalFeature {
    InspectionCapabilities,
    ProbeMedia,
    GenerateTrickplay,
}

#[derive(Clone, Copy)]
pub(super) enum CallKind {
    Request(Option<u64>),
    Optional(OptionalFeature, Option<u64>),
    Probe,
}

impl PluginRegistry {
    pub(crate) async fn optional_guarded<F, T>(
        &self,
        plugin_id: &str,
        feature: OptionalFeature,
        budget: Option<u64>,
        op: impl FnOnce(ClientConfig) -> F,
    ) -> Result<T, PluginCallError>
    where
        F: Future<Output = Result<T, String>>,
    {
        self.recorded_call(
            plugin_id,
            CallKind::Optional(feature, budget),
            op,
            |_, _| true,
        )
        .await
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
        self.recorded_call(plugin_id, CallKind::Request(None), op, |_, _| true)
            .await
    }

    pub(crate) async fn search_guarded<F, T>(
        &self,
        plugin_id: &str,
        budget: Option<u64>,
        op: impl FnOnce(ClientConfig) -> F,
    ) -> Result<T, PluginCallError>
    where
        F: Future<Output = Result<T, String>>,
    {
        self.recorded_call(plugin_id, CallKind::Request(budget), op, |_, _| true)
            .await
    }

    pub(super) async fn recorded_call<F, T>(
        &self,
        plugin_id: &str,
        kind: CallKind,
        op: impl FnOnce(ClientConfig) -> F,
        record: impl FnOnce(&T, &mut PluginRuntimeState) -> bool,
    ) -> Result<T, PluginCallError>
    where
        F: Future<Output = Result<T, String>>,
    {
        let entry = self.get(plugin_id)?;
        let (budget, feature) = match kind {
            CallKind::Request(budget) => (budget, None),
            CallKind::Optional(feature, budget) => (budget, Some(feature)),
            CallKind::Probe => (Some(entry.probe_timeout_ms()), None),
        };
        let now_inst = Instant::now();
        {
            let rt = entry.runtime.read().await;
            if !rt.breaker.allow_request(now_inst)
                || feature
                    .and_then(|key| rt.features.get(&key))
                    .is_some_and(|breaker| !breaker.allow_request(now_inst))
            {
                return Err(PluginCallError::CircuitOpen(plugin_id.to_string()));
            }
        }

        let _permit = entry
            .bulkhead
            .clone()
            .try_acquire_owned()
            .map_err(|_| PluginCallError::BulkheadSaturated(plugin_id.to_string()))?;

        let cfg = entry.client_config()?;
        let timeout_ms = entry
            .config
            .timeout_ms
            .max(100)
            .min(budget.unwrap_or(u64::MAX));
        self.metrics.plugin_requests_total.inc();

        let result = match tokio::time::timeout(Duration::from_millis(timeout_ms), op(cfg)).await {
            Ok(Ok(val)) => Ok(val),
            Ok(Err(msg)) => Err(PluginCallError::Rpc(plugin_id.to_string(), msg)),
            Err(_) => Err(PluginCallError::TimedOut(plugin_id.to_string(), timeout_ms)),
        };

        let mut rt = entry.runtime.write().await;
        rt.total_requests = rt.total_requests.saturating_add(1);
        // Count completed attempts, including timeouts. A rejected permit
        // or open breaker never reached the endpoint.
        if matches!(kind, CallKind::Probe) {
            rt.last_checked_at = Some(time::OffsetDateTime::now_utc());
        }
        if let Some(key) = feature {
            // An upstream refusing ranges can reject both the probe and the
            // preview. Neither is evidence about the worker's health. Count
            // both errors and respect cooldown for each optional RPC.
            if result.is_ok() {
                rt.features.remove(&key);
            } else {
                self.metrics.plugin_errors_total.inc();
                rt.total_errors = rt.total_errors.saturating_add(1);
                let config = &entry.config.circuit_breaker;
                rt.features
                    .entry(key)
                    .or_insert_with(|| {
                        CircuitBreaker::new(config.failure_threshold, config.cooldown_seconds)
                    })
                    .record_failure(Instant::now());
            }
            return result;
        }
        let accepted = match &result {
            Ok(value) => record(value, &mut rt),
            Err(_) => {
                rt.last_error = "plugin operation failed".to_owned();
                rt.health = HealthState::HEALTH_STATE_UNHEALTHY;
                false
            }
        };
        if accepted {
            rt.breaker.record_success();
            if rt.health == HealthState::HEALTH_STATE_HEALTHY {
                rt.last_error.clear();
            }
        } else {
            self.metrics.plugin_errors_total.inc();
            rt.total_errors = rt.total_errors.saturating_add(1);
            rt.breaker.record_failure(Instant::now());
        }
        result
    }
}
