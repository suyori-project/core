//! Cache, leases and the durable delivery queue selected at startup.

use std::time::Duration;

use suyori_infra::memory::{InMemoryCache, InMemoryLeaseCoordinator};
use suyori_infra::postgres::{PostgresCache, PostgresLeaseCoordinator, PostgresOutbox};
use suyori_infra::{
    BackendCapabilities, CacheEntry, DistributedCache, InfraError, LeaseCoordinator, OutboxQueue,
};

pub(crate) enum ActiveCache {
    Postgres(PostgresCache),
    Memory(InMemoryCache),
}

impl DistributedCache for ActiveCache {
    fn capabilities(&self) -> BackendCapabilities {
        match self {
            Self::Postgres(pg) => pg.capabilities(),
            Self::Memory(mem) => mem.capabilities(),
        }
    }

    async fn get(&self, key: &str) -> Result<Option<CacheEntry>, InfraError> {
        match self {
            Self::Postgres(pg) => pg.get(key).await,
            Self::Memory(mem) => mem.get(key).await,
        }
    }

    async fn get_fresh(&self, keys: &[String]) -> Result<Vec<(String, Vec<u8>)>, InfraError> {
        match self {
            Self::Postgres(pg) => pg.get_fresh(keys).await,
            Self::Memory(mem) => mem.get_fresh(keys).await,
        }
    }

    async fn set(
        &self,
        key: &str,
        payload: Vec<u8>,
        fresh: Duration,
        stale: Duration,
    ) -> Result<(), InfraError> {
        match self {
            Self::Postgres(pg) => pg.set(key, payload, fresh, stale).await,
            Self::Memory(mem) => mem.set(key, payload, fresh, stale).await,
        }
    }

    async fn delete(&self, key: &str) -> Result<(), InfraError> {
        match self {
            Self::Postgres(pg) => pg.delete(key).await,
            Self::Memory(mem) => mem.delete(key).await,
        }
    }
}

pub(crate) enum ActiveLeases {
    Postgres(PostgresLeaseCoordinator),
    Memory(InMemoryLeaseCoordinator),
}

impl LeaseCoordinator for ActiveLeases {
    fn capabilities(&self) -> BackendCapabilities {
        match self {
            Self::Postgres(pg) => pg.capabilities(),
            Self::Memory(mem) => mem.capabilities(),
        }
    }

    async fn try_acquire(
        &self,
        key: &str,
        holder: &str,
        ttl: Duration,
    ) -> Result<bool, InfraError> {
        match self {
            Self::Postgres(pg) => pg.try_acquire(key, holder, ttl).await,
            Self::Memory(mem) => mem.try_acquire(key, holder, ttl).await,
        }
    }

    async fn release(&self, key: &str, holder: &str) -> Result<(), InfraError> {
        match self {
            Self::Postgres(pg) => pg.release(key, holder).await,
            Self::Memory(mem) => mem.release(key, holder).await,
        }
    }
}

pub(crate) enum ActiveOutbox {
    Postgres(PostgresOutbox),
    #[cfg(test)]
    Memory(suyori_infra::memory::InMemoryOutbox),
}

impl ActiveOutbox {
    pub(super) fn capabilities(&self) -> BackendCapabilities {
        match self {
            Self::Postgres(pg) => pg.capabilities(),
            #[cfg(test)]
            Self::Memory(mem) => mem.capabilities(),
        }
    }

    pub(crate) fn postgres(&self) -> Result<&PostgresOutbox, String> {
        match self {
            Self::Postgres(pg) => Ok(pg),
            #[cfg(test)]
            Self::Memory(_) => Err("durable outbox requires PostgreSQL".into()),
        }
    }

    pub(crate) async fn counts(&self, plugin: Option<&str>) -> Result<(i64, i64), InfraError> {
        match self {
            Self::Postgres(pg) => pg.counts(plugin).await,
            #[cfg(test)]
            Self::Memory(_) => Ok((0, 0)),
        }
    }
}

pub(super) struct ActiveBackends {
    pub event_bus: super::ActiveEventBus,
    pub presence: super::ActivePresence,
    pub cache: ActiveCache,
    pub outbox: ActiveOutbox,
    pub leases: ActiveLeases,
}
