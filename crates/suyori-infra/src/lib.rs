//! Six modular infrastructure traits (`EventBus`, `ClientTransport`, `DistributedCache`,
//! `PresenceStore`, `OutboxQueue`, `LeaseCoordinator`) with PostgreSQL HA defaults,
//! single-node in-memory defaults, and optional Valkey/Redis and NATS adapters (ADR-0008).

#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod memory;
pub mod nats;
pub mod postgres;
pub mod traits;
pub mod valkey;

pub use traits::{
    BackendCapabilities, CacheEntry, CacheFreshness, ClientTransport, DistributedCache, EventBus,
    EventEnvelope, InfraError, LeaseCoordinator, OutboxItem, OutboxQueue, PresenceRecord,
    PresenceStore, verify_ha_capabilities,
};
