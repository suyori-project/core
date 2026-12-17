//! Six modular infrastructure traits (`EventBus`, `ClientTransport`, `DistributedCache`,
//! `PresenceStore`, `OutboxQueue`, `LeaseCoordinator`) with PostgreSQL HA and single-node
//! in-memory implementations (ADR-0008).

#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod memory;
pub mod postgres;
pub mod traits;

pub use traits::{
    BackendCapabilities, CacheEntry, CacheFreshness, ClientTransport, DistributedCache, EventBus,
    EventEnvelope, InfraError, LeaseCoordinator, OutboxItem, OutboxQueue, PresenceRecord,
    PresenceStore, verify_ha_capabilities,
};
