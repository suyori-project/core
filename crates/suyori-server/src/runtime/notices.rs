//! Transactional, content-free notifications delivered independently per endpoint.
use super::ticker;
use crate::registry::{PluginCallError, PluginRegistry};
use crate::state::CoreState;
use serde::{Deserialize, Serialize};
use sqlx::PgConnection;
use std::{sync::Arc, time::Duration};
use suyori_contracts::suyori::common::v1::HealthState;
use suyori_contracts::suyori::plugin::v1::{
    GetNotificationCapabilitiesRequest, NotificationsPluginServiceClient, SendNotificationRequest,
};
use suyori_infra::postgres::{DeliveryResult, PostgresOutbox};
use suyori_infra::{LeaseCoordinator, OutboxItem, OutboxQueue};
use tokio::sync::watch;
use uuid::Uuid;

/// Only static messages and an operator-configured endpoint ID can reach a webhook.
#[derive(Serialize, Deserialize)]
#[serde(tag = "event_type", deny_unknown_fields)]
pub(crate) enum Notice {
    #[serde(rename = "new_episode_aired")]
    EpisodeAired,
    #[serde(rename = "sync.conflict")]
    Conflict,
    #[serde(rename = "playback.failed")]
    Playback,
    #[serde(rename = "plugin.health_degraded")]
    Degraded { source_plugin_id: String },
}

pub(crate) fn targets(state: &CoreState) -> Vec<String> {
    state
        .plugins
        .by_category("notifications")
        .iter()
        .map(|p| p.config.id.clone())
        .collect()
}

fn topic(plugin: &str) -> String {
    format!("notifications:{plugin}")
}

impl Notice {
    pub(crate) async fn enqueue(
        &self,
        conn: &mut PgConnection,
        plugins: &[String],
    ) -> Result<(), String> {
        for plugin in plugins {
            let value = serde_json::to_value(self).map_err(|_| "invalid notice")?;
            PostgresOutbox::enqueue_in(conn, &topic(plugin), value)
                .await
                .map_err(|_| "cannot enqueue notification")?;
        }
        Ok(())
    }

    fn request(self, id: Uuid) -> SendNotificationRequest {
        let mut request = SendNotificationRequest {
            event_id: id.to_string(),
            ..Default::default()
        };
        let (kind, title, body) = match self {
            Self::EpisodeAired => (
                "new_episode_aired",
                "New episode aired",
                "A new episode is available.",
            ),
            Self::Conflict => (
                "sync.conflict",
                "Library sync conflict",
                "A library change needs review.",
            ),
            Self::Playback => (
                "playback.failed",
                "Playback unavailable",
                "A playback request could not be fulfilled.",
            ),
            Self::Degraded { source_plugin_id } => {
                request
                    .metadata
                    .insert("source_plugin_id".into(), source_plugin_id);
                (
                    "plugin.health_degraded",
                    "Plugin health degraded",
                    "A configured plugin failed its health check.",
                )
            }
        };
        request.event_type = kind.into();
        request.title = title.into();
        request.body = body.into();
        request
    }
}

/// Just the lease holder publishes incidents across replicas. The persisted
/// transition and all subscriber events commit together. Never recursively
/// announce a failing notification endpoint through itself.
pub(super) async fn observe_health(state: &CoreState, plugin: &str) -> Result<(), &'static str> {
    let mut endpoints = targets(state);
    endpoints.retain(|id| id != plugin);
    if endpoints.is_empty() {
        state.plugins.refresh_local_health(plugin).await;
        return Ok(());
    }
    let entry = state.plugins.get(plugin).map_err(|_| "unknown plugin")?;
    let key = format!("notice-health:{plugin}");
    let holder = Uuid::now_v7().to_string();
    // A slow probe must not race another replica's newer observation.
    let lease =
        Duration::from_millis(entry.probe_timeout_ms()).saturating_add(Duration::from_secs(5));
    if !state
        .leases
        .try_acquire(&key, &holder, lease)
        .await
        .map_err(|_| "cannot coordinate probes")?
    {
        state.plugins.refresh_local_health(plugin).await;
        return Ok(());
    }
    let probe = state.plugins.probe_plugin(plugin).await;
    // Shorten a successful claim to the next polling interval. Reject any
    // stale result if the holder changed while waiting on the endpoint.
    if !state
        .leases
        .try_acquire(&key, &holder, Duration::from_secs(4))
        .await
        .map_err(|_| "cannot renew health lease")?
    {
        return Ok(());
    }
    let healthy = match probe {
        Ok(()) => {
            entry.status_record().await.health.as_known() == Some(HealthState::HEALTH_STATE_HEALTHY)
        }
        Err(PluginCallError::BulkheadSaturated(_)) => return Ok(()),
        Err(_) => false,
    };
    let pool = state.store.pg_pool().ok_or("missing PostgreSQL")?;
    if healthy {
        sqlx::query("DELETE FROM notification_incidents WHERE plugin_id=$1")
            .bind(plugin)
            .execute(pool)
            .await
            .map_err(|_| "cannot record plugin recovery")?;
    } else {
        let mut tx = pool.begin().await.map_err(|_| "cannot begin incident")?;
        if sqlx::query(
            "INSERT INTO notification_incidents(plugin_id) VALUES ($1) ON CONFLICT DO NOTHING",
        )
        .bind(plugin)
        .execute(&mut *tx)
        .await
        .map_err(|_| "cannot open incident")?
        .rows_affected()
            == 1
        {
            Notice::Degraded {
                source_plugin_id: plugin.to_owned(),
            }
            .enqueue(&mut tx, &endpoints)
            .await
            .map_err(|_| "cannot enqueue incident")?;
        }
        tx.commit().await.map_err(|_| "cannot commit incident")?;
    }
    Ok(())
}

pub(super) async fn run(state: Arc<CoreState>, plugin: String, mut stop: watch::Receiver<bool>) {
    let mut ticks = ticker(Duration::from_millis(300));
    loop {
        tokio::select! {
            biased;
            _ = stop.changed() => return,
            _ = ticks.tick() => {
                if deliver_one(&state, &plugin).await.is_err() {
                    tracing::warn!(plugin_id=%plugin, "notification queue unavailable");
                }
            }
        }
    }
}

async fn deliver_one(state: &CoreState, plugin: &str) -> Result<(), String> {
    let outbox = state.outbox.postgres()?;
    let timeout = state
        .plugins
        .get(plugin)
        .map_err(|_| "unknown destination")?
        .config
        .timeout_ms;
    let lease = Duration::from_millis(timeout).saturating_add(Duration::from_secs(5));
    if let Some(item) = outbox
        .claim_batch(&topic(plugin), 1, lease)
        .await
        .map_err(|_| "cannot claim notification")?
        .pop()
    {
        let outcome = send(state, plugin, &item).await;
        outbox
            .settle_event(&item, outcome)
            .await
            .map_err(|_| "cannot settle notification")?;
    }
    Ok(())
}

async fn send(state: &CoreState, plugin: &str, item: &OutboxItem) -> DeliveryResult {
    let Ok(notice) = serde_json::from_value::<Notice>(item.payload.clone()) else {
        return DeliveryResult::DeadLetter("invalid notification");
    };
    let request = notice.request(item.event_id);
    let mut retry_after = 0;
    let retry = &mut retry_after;
    let result = state
        .plugins
        .execute_guarded(plugin, |cfg| async move {
            let client =
                NotificationsPluginServiceClient::new(PluginRegistry::http_client_for(&cfg)?, cfg);
            let caps = client
                .get_notification_capabilities(GetNotificationCapabilitiesRequest::default())
                .await
                .map_err(|_| "cannot read notification capabilities")?
                .into_view()
                .to_owned_message()
                .capabilities;
            if !caps
                .supported_event_types
                .iter()
                .any(|kind| kind == "*" || kind == &request.event_type)
            {
                return Ok(DeliveryResult::DeadLetter("event type unsupported"));
            }
            let response = client
                .send_notification(request)
                .await
                .map_err(|err| {
                    *retry = err
                        .response_headers()
                        .get(http::header::RETRY_AFTER)
                        .and_then(|value| value.to_str().ok())
                        .and_then(|value| value.parse::<u64>().ok())
                        .unwrap_or(0);
                    "notification rejected"
                })?
                .into_view()
                .to_owned_message();
            if !response.delivered {
                return Err("notification unconfirmed".into());
            }
            Ok(DeliveryResult::Delivered)
        })
        .await;
    match result {
        Ok(outcome) => outcome,
        Err(PluginCallError::BulkheadSaturated(_) | PluginCallError::CircuitOpen(_)) => {
            DeliveryResult::Busy
        }
        Err(_) if item.attempts >= 8 => {
            DeliveryResult::DeadLetter("notification delivery exhausted")
        }
        Err(_) => {
            let delay = (1_u64 << item.attempts.min(6)).max(retry_after.min(86400));
            DeliveryResult::Retry(Duration::from_secs(delay), "notification delivery failed")
        }
    }
}
