//! Prometheus / OpenMetrics telemetry registry.

use std::sync::Arc;

use prometheus_client::encoding::text::encode;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::registry::Registry;

/// Core Prometheus metrics bundle.
#[derive(Clone)]
pub struct MetricsRegistry {
    registry: Arc<Registry>,
    /// Total out-of-process plugin RPC calls attempted.
    pub plugin_requests_total: Counter,
    /// Total failed or timed-out plugin RPC calls.
    pub plugin_errors_total: Counter,
    /// Total playback resolution requests served.
    pub playback_resolutions_total: Counter,
    /// Currently open Watch Together rooms.
    pub active_watch_together_rooms: Gauge,
    /// Queued and in-flight tracker changes across all replicas.
    pub pending_outbox_items: Gauge,
    /// Tracker changes that exhausted their retry budget.
    pub failed_outbox_items: Gauge,
}

impl MetricsRegistry {
    /// Create a fresh Prometheus registry with Suyori core metrics registered.
    pub fn new() -> Self {
        let mut registry = Registry::default();
        let plugin_requests_total = Counter::default();
        let plugin_errors_total = Counter::default();
        let playback_resolutions_total = Counter::default();
        let active_watch_together_rooms = Gauge::default();
        let pending_outbox_items = Gauge::default();
        let failed_outbox_items = Gauge::default();
        registry.register(
            "suyori_pending_outbox_items",
            "Pending tracker changes across all replicas",
            pending_outbox_items.clone(),
        );
        registry.register(
            "suyori_failed_outbox_items",
            "Dead-lettered tracker changes across all replicas",
            failed_outbox_items.clone(),
        );

        registry.register(
            "suyori_plugin_requests",
            "Total out-of-process ConnectRPC plugin requests attempted",
            plugin_requests_total.clone(),
        );
        registry.register(
            "suyori_plugin_errors",
            "Total out-of-process ConnectRPC plugin errors or timeouts",
            plugin_errors_total.clone(),
        );
        registry.register(
            "suyori_playback_resolutions",
            "Total playback resolutions evaluated",
            playback_resolutions_total.clone(),
        );
        registry.register(
            "suyori_active_watch_together_rooms",
            "Active Watch Together rooms across all replicas",
            active_watch_together_rooms.clone(),
        );

        Self {
            registry: Arc::new(registry),
            plugin_requests_total,
            plugin_errors_total,
            playback_resolutions_total,
            active_watch_together_rooms,
            pending_outbox_items,
            failed_outbox_items,
        }
    }

    /// Render metrics in OpenMetrics text exposition format.
    pub fn render_openmetrics(&self) -> String {
        let mut buf = String::new();
        let _ = encode(&mut buf, &self.registry);
        buf
    }
}

impl Default for MetricsRegistry {
    fn default() -> Self {
        Self::new()
    }
}
