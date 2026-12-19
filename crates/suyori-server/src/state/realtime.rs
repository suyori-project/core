//! Runtime routing for room notifications and viewer heartbeats.

use suyori_infra::memory::{InMemoryEventBus, InMemoryPresenceStore};
use suyori_infra::postgres::{PostgresEventBus, PostgresPresenceStore};
use suyori_infra::{
    BackendCapabilities, ClientTransport, EventBus, EventEnvelope, InfraError, PresenceRecord,
    PresenceStore,
};
use tokio::sync::broadcast;
use uuid::Uuid;

/// Event fan-out used by the public WebSocket endpoint.
#[derive(Clone)]
pub enum ActiveEventBus {
    /// Multi-replica PostgreSQL LISTEN/NOTIFY.
    Postgres(PostgresEventBus),
    /// Single-node broadcast channel.
    Memory(InMemoryEventBus),
}

impl ActiveEventBus {
    /// Backend capabilities for the Ops service.
    pub fn capabilities(&self) -> BackendCapabilities {
        match self {
            Self::Postgres(pg) => pg.capabilities(),
            Self::Memory(mem) => mem.capabilities(),
        }
    }

    pub(crate) fn subscribe(&self) -> broadcast::Receiver<EventEnvelope> {
        match self {
            Self::Postgres(pg) => pg.subscribe(),
            Self::Memory(mem) => mem.subscribe(),
        }
    }
}

impl ClientTransport for ActiveEventBus {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            implementation: "websocket",
            ..self.capabilities()
        }
    }

    async fn dispatch(&self, event: EventEnvelope) -> Result<(), InfraError> {
        match self {
            Self::Postgres(pg) => pg.publish(event).await,
            Self::Memory(mem) => mem.publish(event).await,
        }
    }
}

/// Ephemeral connection presence. A new connection can supersede a stale one.
pub enum ActivePresence {
    /// PostgreSQL-backed TTL records.
    Postgres(PostgresPresenceStore),
    /// Explicit single-node presence.
    Memory(InMemoryPresenceStore),
}

impl PresenceStore for ActivePresence {
    fn capabilities(&self) -> BackendCapabilities {
        match self {
            Self::Postgres(pg) => pg.capabilities(),
            Self::Memory(mem) => mem.capabilities(),
        }
    }

    async fn upsert(&self, record: PresenceRecord) -> Result<(), InfraError> {
        match self {
            Self::Postgres(pg) => pg.upsert(record).await,
            Self::Memory(mem) => mem.upsert(record).await,
        }
    }

    async fn get(&self, profile_id: Uuid) -> Result<Option<PresenceRecord>, InfraError> {
        match self {
            Self::Postgres(pg) => pg.get(profile_id).await,
            Self::Memory(mem) => mem.get(profile_id).await,
        }
    }

    async fn clear(&self, profile_id: Uuid) -> Result<(), InfraError> {
        match self {
            Self::Postgres(pg) => pg.clear(profile_id).await,
            Self::Memory(mem) => mem.clear(profile_id).await,
        }
    }
}

impl ActivePresence {
    pub(crate) async fn disconnect(&self, id: Uuid, connection: Uuid) -> Result<(), InfraError> {
        match self {
            Self::Postgres(pg) => pg.clear_connection(id, connection).await,
            Self::Memory(mem) => mem.clear_connection(id, connection).await,
        }
    }
}
