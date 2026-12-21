//! Infrastructure trait definitions and explicit capability contracts.

use std::future::Future;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use thiserror::Error;
use time::OffsetDateTime;
use tokio::sync::broadcast;
use uuid::Uuid;

/// Errors raised by infrastructure backends.
#[derive(Debug, Error)]
pub enum InfraError {
    /// Backend capability does not satisfy required HA/consistency contract.
    #[error("backend `{subsystem}` ({implementation}) incompatible with HA mode")]
    HaIncompatible {
        /// Infrastructure subsystem name.
        subsystem: &'static str,
        /// Selected implementation name.
        implementation: &'static str,
    },

    /// Database error from PostgreSQL backend.
    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),

    /// Serialization error.
    #[error("serialization error: {0}")]
    Serialization(#[from] serde_json::Error),

    /// Generic backend error.
    #[error("infrastructure error: {0}")]
    Backend(String),
}

/// Explicit capability and consistency guarantees declared by every infrastructure backend.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BackendCapabilities {
    /// Implementation name surfaced in `OpsService.GetInfrastructureStatus`.
    pub implementation: &'static str,
    /// True when state/events coordinate across multiple replicas.
    pub supports_ha: bool,
    /// True when records survive process restarts.
    pub durable: bool,
    /// True when per-topic ordering is preserved.
    pub ordered: bool,
}

/// Fail-fast validation ensuring every backend meets `ha_mode` requirements.
pub fn verify_ha_capabilities(
    ha_mode: bool,
    backends: &[(&'static str, BackendCapabilities)],
) -> Result<(), InfraError> {
    if !ha_mode {
        return Ok(());
    }
    for (subsystem, caps) in backends {
        if !caps.supports_ha {
            return Err(InfraError::HaIncompatible {
                subsystem,
                implementation: caps.implementation,
            });
        }
    }
    Ok(())
}

/// Cross-replica pub/sub event envelope (used by Watch Together, sync updates, and presence).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventEnvelope {
    /// Unique event identifier.
    pub id: Uuid,
    /// Topic channel (e.g. `watch_together:<room_id>`, `library:<profile_id>`).
    pub topic: String,
    /// Structured JSON payload.
    pub payload: serde_json::Value,
    /// UTC emission timestamp.
    #[serde(with = "time::serde::rfc3339")]
    pub emitted_at: OffsetDateTime,
}

/// Trait 1: Cross-replica event distribution.
pub trait EventBus: Send + Sync {
    /// Declare implementation capabilities.
    fn capabilities(&self) -> BackendCapabilities;

    /// Publish an event to all subscribers across replicas.
    fn publish(&self, event: EventEnvelope) -> impl Future<Output = Result<(), InfraError>> + Send;

    /// Subscribe to events emitted on the bus.
    fn subscribe(&self) -> broadcast::Receiver<EventEnvelope>;
}

/// Trait 2: Client real-time push transport descriptor (WebSocket / SSE).
pub trait ClientTransport: Send + Sync {
    /// Declare implementation capabilities.
    fn capabilities(&self) -> BackendCapabilities;

    /// Deliver an event envelope to connected sessions listening on its topic.
    fn dispatch(&self, event: EventEnvelope)
    -> impl Future<Output = Result<(), InfraError>> + Send;
}

/// Freshness state returned by stale-while-revalidate caches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheFreshness {
    /// Within fresh TTL.
    Fresh,
    /// Past fresh TTL, still within stale-while-revalidate grace window.
    Stale,
}

/// Cached payload with stale-while-revalidate metadata.
#[derive(Debug, Clone)]
pub struct CacheEntry {
    /// Raw cached bytes.
    pub payload: Vec<u8>,
    /// Whether caller should serve immediately and trigger background refresh.
    pub freshness: CacheFreshness,
}

/// Trait 3: Distributed stale-while-revalidate cache.
pub trait DistributedCache: Send + Sync {
    /// Declare implementation capabilities.
    fn capabilities(&self) -> BackendCapabilities;

    /// Look up a key; returns `None` if missing or expired past stale grace window.
    fn get(&self, key: &str)
    -> impl Future<Output = Result<Option<CacheEntry>, InfraError>> + Send;

    /// Look up only fresh entries in a group of candidate keys. Backends
    /// with a bulk read can serve a complete page in one round trip.
    fn get_fresh(
        &self,
        keys: &[String],
    ) -> impl Future<Output = Result<Vec<(String, Vec<u8>)>, InfraError>> + Send {
        async move {
            let mut found = Vec::new();
            for key in keys {
                if let Some(entry) = self.get(key).await?
                    && entry.freshness == CacheFreshness::Fresh
                {
                    found.push((key.clone(), entry.payload));
                }
            }
            Ok(found)
        }
    }

    /// Store a value with explicit fresh and stale-while-revalidate durations.
    fn set(
        &self,
        key: &str,
        payload: Vec<u8>,
        fresh_ttl: Duration,
        stale_ttl: Duration,
    ) -> impl Future<Output = Result<(), InfraError>> + Send;

    /// Remove a key explicitly.
    fn delete(&self, key: &str) -> impl Future<Output = Result<(), InfraError>> + Send;
}

/// Active viewer presence record.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PresenceRecord {
    /// Profile identifier.
    pub profile_id: Uuid,
    /// Structured playback or room presence payload.
    pub payload: serde_json::Value,
    /// Expiration timestamp.
    #[serde(with = "time::serde::rfc3339")]
    pub expires_at: OffsetDateTime,
}

/// Trait 4: Ephemeral presence store.
pub trait PresenceStore: Send + Sync {
    /// Declare implementation capabilities.
    fn capabilities(&self) -> BackendCapabilities;

    /// Upsert presence with TTL.
    fn upsert(&self, record: PresenceRecord)
    -> impl Future<Output = Result<(), InfraError>> + Send;

    /// Fetch active (non-expired) presence for a profile.
    fn get(
        &self,
        profile_id: Uuid,
    ) -> impl Future<Output = Result<Option<PresenceRecord>, InfraError>> + Send;

    /// Clear presence for a profile.
    fn clear(&self, profile_id: Uuid) -> impl Future<Output = Result<(), InfraError>> + Send;
}

/// Durable outbound message stored in `OutboxQueue`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutboxItem {
    /// Unique event ID.
    pub event_id: Uuid,
    /// Unique claim token for PostgreSQL conditional settlement.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claim_id: Option<Uuid>,
    /// Logical queue topic (e.g. `library_sync:library_anilist`).
    pub topic: String,
    /// JSON payload.
    pub payload: serde_json::Value,
    /// Delivery attempts so far.
    pub attempts: u32,
}

/// Trait 5: Durable outbox queue for resilient tracker pushes and notifications.
pub trait OutboxQueue: Send + Sync {
    /// Declare implementation capabilities.
    fn capabilities(&self) -> BackendCapabilities;

    /// Persist a new outbound message.
    fn enqueue(
        &self,
        topic: &str,
        payload: serde_json::Value,
    ) -> impl Future<Output = Result<Uuid, InfraError>> + Send;

    /// Claim up to `limit` due items using exclusive locking (`SKIP LOCKED` in Postgres).
    fn claim_batch(
        &self,
        topic: &str,
        limit: usize,
        lease: Duration,
    ) -> impl Future<Output = Result<Vec<OutboxItem>, InfraError>> + Send;

    /// Mark an item permanently delivered.
    fn ack(&self, event_id: Uuid) -> impl Future<Output = Result<(), InfraError>> + Send;

    /// Return an item to the queue with backoff delay and recorded error.
    fn nack(
        &self,
        event_id: Uuid,
        retry_after: Duration,
        error: &str,
    ) -> impl Future<Output = Result<(), InfraError>> + Send;
}

/// Trait 6: Distributed lease coordinator for background pollers and schedulers.
pub trait LeaseCoordinator: Send + Sync {
    /// Declare implementation capabilities.
    fn capabilities(&self) -> BackendCapabilities;

    /// Attempt to acquire or renew a named lease for `holder_id`. Returns `true` if held.
    fn try_acquire(
        &self,
        lease_key: &str,
        holder_id: &str,
        ttl: Duration,
    ) -> impl Future<Output = Result<bool, InfraError>> + Send;

    /// Release a lease early if still owned by `holder_id`.
    fn release(
        &self,
        lease_key: &str,
        holder_id: &str,
    ) -> impl Future<Output = Result<(), InfraError>> + Send;
}
