//! Optimized single-instance in-memory implementations of all six infrastructure traits.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use time::OffsetDateTime;
use tokio::sync::{RwLock, broadcast};
use uuid::Uuid;

use crate::traits::{
    BackendCapabilities, CacheEntry, CacheFreshness, ClientTransport, DistributedCache, EventBus,
    EventEnvelope, InfraError, LeaseCoordinator, OutboxItem, OutboxQueue, PresenceRecord,
    PresenceStore,
};

/// In-memory `EventBus` backed by `tokio::sync::broadcast`.
#[derive(Debug, Clone)]
pub struct InMemoryEventBus {
    tx: broadcast::Sender<EventEnvelope>,
}

impl InMemoryEventBus {
    /// Construct a new in-memory bus with the given ring buffer capacity.
    pub fn new(capacity: usize) -> Self {
        let (tx, _) = broadcast::channel(capacity.max(16));
        Self { tx }
    }
}

impl EventBus for InMemoryEventBus {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            implementation: "in_memory",
            supports_ha: false,
            durable: false,
            ordered: true,
        }
    }

    async fn publish(&self, event: EventEnvelope) -> Result<(), InfraError> {
        let _ = self.tx.send(event);
        Ok(())
    }

    fn subscribe(&self) -> broadcast::Receiver<EventEnvelope> {
        self.tx.subscribe()
    }
}

/// In-memory `ClientTransport` forwarding envelopes to local WebSocket/SSE subscribers.
#[derive(Debug, Clone)]
pub struct InMemoryClientTransport {
    bus: InMemoryEventBus,
}

impl InMemoryClientTransport {
    /// Create a transport backed by an [`InMemoryEventBus`].
    pub fn new(bus: InMemoryEventBus) -> Self {
        Self { bus }
    }
}

impl ClientTransport for InMemoryClientTransport {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            implementation: "websocket_and_sse",
            supports_ha: true,
            durable: false,
            ordered: true,
        }
    }

    async fn dispatch(&self, event: EventEnvelope) -> Result<(), InfraError> {
        self.bus.publish(event).await
    }
}

#[derive(Debug, Clone)]
struct StoredCacheItem {
    payload: Vec<u8>,
    fresh_until: Instant,
    stale_until: Instant,
}

/// Single-instance in-memory stale-while-revalidate cache.
#[derive(Debug, Clone, Default)]
pub struct InMemoryCache {
    entries: Arc<RwLock<HashMap<String, StoredCacheItem>>>,
}

impl DistributedCache for InMemoryCache {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            implementation: "in_memory",
            supports_ha: false,
            durable: false,
            ordered: false,
        }
    }

    async fn get(&self, key: &str) -> Result<Option<CacheEntry>, InfraError> {
        let now = Instant::now();
        let guard = self.entries.read().await;
        let Some(item) = guard.get(key) else {
            return Ok(None);
        };
        if now <= item.fresh_until {
            return Ok(Some(CacheEntry {
                payload: item.payload.clone(),
                freshness: CacheFreshness::Fresh,
            }));
        }
        if now <= item.stale_until {
            return Ok(Some(CacheEntry {
                payload: item.payload.clone(),
                freshness: CacheFreshness::Stale,
            }));
        }
        Ok(None)
    }

    async fn set(
        &self,
        key: &str,
        payload: Vec<u8>,
        fresh_ttl: Duration,
        stale_ttl: Duration,
    ) -> Result<(), InfraError> {
        let now = Instant::now();
        let fresh_until = now + fresh_ttl;
        let stale_until = fresh_until + stale_ttl;
        self.entries.write().await.insert(
            key.to_owned(),
            StoredCacheItem {
                payload,
                fresh_until,
                stale_until,
            },
        );
        Ok(())
    }

    async fn delete(&self, key: &str) -> Result<(), InfraError> {
        self.entries.write().await.remove(key);
        Ok(())
    }
}

/// Single-instance in-memory presence store.
#[derive(Debug, Clone, Default)]
pub struct InMemoryPresenceStore {
    records: Arc<RwLock<HashMap<Uuid, PresenceRecord>>>,
}

impl InMemoryPresenceStore {
    /// Remove presence only when the closing connection still owns the record.
    pub async fn clear_connection(
        &self,
        profile: Uuid,
        connection: Uuid,
    ) -> Result<(), InfraError> {
        let mut records = self.records.write().await;
        if records
            .get(&profile)
            .is_some_and(|r| r.payload["connection"] == connection.to_string())
        {
            records.remove(&profile);
        }
        Ok(())
    }
}

impl PresenceStore for InMemoryPresenceStore {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            implementation: "in_memory",
            supports_ha: false,
            durable: false,
            ordered: false,
        }
    }

    async fn upsert(&self, record: PresenceRecord) -> Result<(), InfraError> {
        self.records.write().await.insert(record.profile_id, record);
        Ok(())
    }

    async fn get(&self, profile_id: Uuid) -> Result<Option<PresenceRecord>, InfraError> {
        let now = OffsetDateTime::now_utc();
        let guard = self.records.read().await;
        Ok(guard
            .get(&profile_id)
            .filter(|rec| rec.expires_at > now)
            .cloned())
    }

    async fn clear(&self, profile_id: Uuid) -> Result<(), InfraError> {
        self.records.write().await.remove(&profile_id);
        Ok(())
    }
}

#[derive(Debug, Clone)]
struct StoredOutbox {
    item: OutboxItem,
    available_at: Instant,
    locked_until: Option<Instant>,
    completed: bool,
}

/// Single-instance in-memory outbox (useful for tests; production HA uses `PostgresOutbox`).
#[derive(Debug, Clone, Default)]
pub struct InMemoryOutbox {
    items: Arc<RwLock<Vec<StoredOutbox>>>,
}

impl OutboxQueue for InMemoryOutbox {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            implementation: "in_memory",
            supports_ha: false,
            durable: false,
            ordered: true,
        }
    }

    async fn enqueue(&self, topic: &str, payload: serde_json::Value) -> Result<Uuid, InfraError> {
        let event_id = Uuid::now_v7();
        self.items.write().await.push(StoredOutbox {
            item: OutboxItem {
                claim_id: None,
                event_id,
                topic: topic.to_owned(),
                payload,
                attempts: 0,
            },
            available_at: Instant::now(),
            locked_until: None,
            completed: false,
        });
        Ok(event_id)
    }

    async fn claim_batch(
        &self,
        topic: &str,
        limit: usize,
        lease: Duration,
    ) -> Result<Vec<OutboxItem>, InfraError> {
        let now = Instant::now();
        let mut guard = self.items.write().await;
        let mut claimed = Vec::new();
        for entry in guard.iter_mut() {
            if claimed.len() >= limit {
                break;
            }
            if entry.completed || entry.item.topic != topic || entry.available_at > now {
                continue;
            }
            if entry.locked_until.is_some_and(|until| until > now) {
                continue;
            }
            entry.item.attempts += 1;
            entry.locked_until = Some(now + lease);
            claimed.push(entry.item.clone());
        }
        Ok(claimed)
    }

    async fn ack(&self, event_id: Uuid) -> Result<(), InfraError> {
        let mut guard = self.items.write().await;
        if let Some(entry) = guard.iter_mut().find(|e| e.item.event_id == event_id) {
            entry.completed = true;
        }
        Ok(())
    }

    async fn nack(
        &self,
        event_id: Uuid,
        retry_after: Duration,
        _error: &str,
    ) -> Result<(), InfraError> {
        let mut guard = self.items.write().await;
        if let Some(entry) = guard.iter_mut().find(|e| e.item.event_id == event_id) {
            entry.locked_until = None;
            entry.available_at = Instant::now() + retry_after;
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
struct StoredLease {
    holder_id: String,
    expires_at: Instant,
}

/// Single-instance in-memory lease coordinator.
#[derive(Debug, Clone, Default)]
pub struct InMemoryLeaseCoordinator {
    leases: Arc<RwLock<HashMap<String, StoredLease>>>,
}

impl LeaseCoordinator for InMemoryLeaseCoordinator {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            implementation: "in_memory",
            supports_ha: false,
            durable: false,
            ordered: false,
        }
    }

    async fn try_acquire(
        &self,
        lease_key: &str,
        holder_id: &str,
        ttl: Duration,
    ) -> Result<bool, InfraError> {
        let now = Instant::now();
        let mut guard = self.leases.write().await;
        match guard.get(lease_key) {
            Some(existing) if existing.expires_at > now && existing.holder_id != holder_id => {
                Ok(false)
            }
            _ => {
                guard.insert(
                    lease_key.to_owned(),
                    StoredLease {
                        holder_id: holder_id.to_owned(),
                        expires_at: now + ttl,
                    },
                );
                Ok(true)
            }
        }
    }

    async fn release(&self, lease_key: &str, holder_id: &str) -> Result<(), InfraError> {
        let mut guard = self.leases.write().await;
        if guard
            .get(lease_key)
            .is_some_and(|existing| existing.holder_id == holder_id)
        {
            guard.remove(lease_key);
        }
        Ok(())
    }
}

impl InMemoryCache {
    /// Discard expired records even when the key will never be read again.
    pub async fn prune_expired(&self) {
        let now = Instant::now();
        self.entries
            .write()
            .await
            .retain(|_, item| item.stale_until > now);
    }
}

impl InMemoryPresenceStore {
    /// Discard expired records even when the key will never be read again.
    pub async fn prune_expired(&self) {
        let now = OffsetDateTime::now_utc();
        self.records
            .write()
            .await
            .retain(|_, item| item.expires_at > now);
    }
}

impl InMemoryLeaseCoordinator {
    /// Discard expired records even when the key will never be read again.
    pub async fn prune_expired(&self) {
        let now = Instant::now();
        self.leases
            .write()
            .await
            .retain(|_, item| item.expires_at > now);
    }
}
