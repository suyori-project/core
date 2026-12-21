//! Health is replica-local. Only a real PluginService probe can recover it.

use std::time::Instant;

use suyori_contracts::suyori::common::v1::HealthState;
use suyori_contracts::suyori::plugin::v1::{
    GetManifestRequest, GetRateLimitStatusRequest, HealthCheckRequest, PluginServiceClient,
};
use time::OffsetDateTime;

use super::{PluginCallError, PluginRegistry};

impl PluginRegistry {
    /// Probe a plugin's manifest, health and rate limits under its normal
    /// concurrency limits, circuit breaker and deadline.
    pub async fn probe_plugin(&self, plugin_id: &str) -> Result<(), PluginCallError> {
        self.recorded_call(
            plugin_id,
            None,
            None,
            |cfg| async move {
                let http = Self::http_client_for(&cfg)?;
                let client = PluginServiceClient::new(http, cfg);
                let manifest = client
                    .get_manifest(GetManifestRequest::default())
                    .await
                    .map_err(|_| "plugin manifest unavailable")?
                    .into_view()
                    .to_owned_message()
                    .manifest
                    .into_option()
                    .ok_or("plugin omitted manifest")?;
                let health = client
                    .health_check(HealthCheckRequest::default())
                    .await
                    .map_err(|_| "plugin health unavailable")?
                    .into_view()
                    .to_owned_message();
                let limits = client
                    .get_rate_limit_status(GetRateLimitStatusRequest::default())
                    .await
                    .map_err(|_| "rate limits unavailable")?
                    .into_view()
                    .to_owned_message()
                    .buckets;
                let state = health
                    .state
                    .as_known()
                    .unwrap_or(HealthState::HEALTH_STATE_UNHEALTHY);
                Ok((manifest, state, limits))
            },
            |(manifest, state, limits), rt| {
                rt.manifest = Some(manifest.clone());
                rt.health = *state;
                rt.rate_limits = limits.clone();
                rt.last_checked_at = Some(OffsetDateTime::now_utc());
                if *state != HealthState::HEALTH_STATE_HEALTHY {
                    rt.last_error = "plugin reported degraded or unhealthy status".to_owned();
                    false
                } else {
                    true
                }
            },
        )
        .await
        .map(|_| ())
    }

    /// Probe enabled plugins at startup without blocking on unavailable peers
    /// beyond their configured deadlines.
    pub async fn probe_all(&self) {
        for id in self.entries.keys() {
            if self.probe_plugin(id).await.is_err() {
                tracing::warn!(plugin_id=%id,"plugin health probe failed");
            }
        }
    }

    pub(crate) async fn recheck_unhealthy(&self, id: &str) {
        let Ok(entry) = self.get(id) else {
            return;
        };
        let due = {
            let rt = entry.runtime.read().await;
            rt.health != HealthState::HEALTH_STATE_HEALTHY
                && rt.breaker.allow_request(Instant::now())
        };
        if due {
            let _ = self.probe_plugin(id).await;
        }
    }
}
