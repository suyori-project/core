//! PostgreSQL HA implementations (`LISTEN/NOTIFY`, `SKIP LOCKED`, lease rows, TTL cache).

mod events;
mod outbox;
pub use events::PostgresEventBus;
pub use outbox::{DeliveryResult, PostgresOutbox};

use std::time::Duration;

use sqlx::{PgPool, Row};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::traits::{
    BackendCapabilities, CacheEntry, CacheFreshness, DistributedCache, InfraError,
    LeaseCoordinator, PresenceRecord, PresenceStore,
};

/// Embedded SQL migrations for Suyori canonical state and PostgreSQL HA tables.
pub static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations");

/// Run all embedded PostgreSQL migrations cleanly at startup.
pub async fn run_migrations(pool: &PgPool) -> Result<(), InfraError> {
    MIGRATOR
        .run(pool)
        .await
        .map_err(|err| InfraError::Backend(format!("migration failed: {err}")))
}

/// HA stale-while-revalidate cache backed by `infra_cache`.
#[derive(Debug, Clone)]
pub struct PostgresCache {
    pool: PgPool,
}

impl PostgresCache {
    /// Wrap a `PgPool` as a distributed cache.
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }
}

impl DistributedCache for PostgresCache {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            implementation: "postgres",
            supports_ha: true,
            durable: false,
            ordered: false,
        }
    }

    async fn get(&self, key: &str) -> Result<Option<CacheEntry>, InfraError> {
        let row = sqlx::query(
            "SELECT payload, fresh_until, stale_until FROM infra_cache WHERE cache_key = $1 AND stale_until > NOW()",
        )
        .bind(key)
        .fetch_optional(&self.pool)
        .await?;

        let Some(row) = row else {
            return Ok(None);
        };
        let payload: Vec<u8> = row.try_get("payload")?;
        let fresh_until: OffsetDateTime = row.try_get("fresh_until")?;
        let freshness = if fresh_until >= OffsetDateTime::now_utc() {
            CacheFreshness::Fresh
        } else {
            CacheFreshness::Stale
        };
        Ok(Some(CacheEntry { payload, freshness }))
    }

    async fn get_fresh(&self, keys: &[String]) -> Result<Vec<(String, Vec<u8>)>, InfraError> {
        Ok(sqlx::query_as(
            "SELECT cache_key, payload FROM infra_cache WHERE cache_key = ANY($1) AND fresh_until > NOW()",
        ).bind(keys).fetch_all(&self.pool).await?)
    }

    async fn set(
        &self,
        key: &str,
        payload: Vec<u8>,
        fresh_ttl: Duration,
        stale_ttl: Duration,
    ) -> Result<(), InfraError> {
        let fresh_secs = fresh_ttl.as_secs_f64();
        let total_secs = (fresh_ttl + stale_ttl).as_secs_f64();
        sqlx::query(
            "INSERT INTO infra_cache (cache_key, payload, fresh_until, stale_until)
             VALUES ($1, $2, NOW() + make_interval(secs => $3), NOW() + make_interval(secs => $4))
             ON CONFLICT (cache_key) DO UPDATE
               SET payload = EXCLUDED.payload,
                   fresh_until = EXCLUDED.fresh_until,
                   stale_until = EXCLUDED.stale_until",
        )
        .bind(key)
        .bind(payload)
        .bind(fresh_secs)
        .bind(total_secs)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn delete(&self, key: &str) -> Result<(), InfraError> {
        sqlx::query("DELETE FROM infra_cache WHERE cache_key = $1")
            .bind(key)
            .execute(&self.pool)
            .await?;
        Ok(())
    }
}

/// HA presence store backed by `infra_presence`.
#[derive(Debug, Clone)]
pub struct PostgresPresenceStore {
    pool: PgPool,
}

impl PostgresPresenceStore {
    /// Do not remove a replacement WebSocket’s presence on late disconnect.
    pub async fn clear_connection(
        &self,
        profile: Uuid,
        connection: Uuid,
    ) -> Result<(), InfraError> {
        sqlx::query(
            "DELETE FROM infra_presence WHERE profile_id=$1 AND payload_json->>'connection' = $2",
        )
        .bind(profile)
        .bind(connection.to_string())
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Wrap a `PgPool` as a presence store.
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }
}

impl PresenceStore for PostgresPresenceStore {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            implementation: "postgres",
            supports_ha: true,
            durable: false,
            ordered: false,
        }
    }

    async fn upsert(&self, record: PresenceRecord) -> Result<(), InfraError> {
        sqlx::query(
            "INSERT INTO infra_presence (profile_id, payload_json, expires_at)
             VALUES ($1, $2, $3)
             ON CONFLICT (profile_id) DO UPDATE
               SET payload_json = EXCLUDED.payload_json,
                   expires_at = EXCLUDED.expires_at",
        )
        .bind(record.profile_id)
        .bind(record.payload)
        .bind(record.expires_at)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn get(&self, profile_id: Uuid) -> Result<Option<PresenceRecord>, InfraError> {
        let row = sqlx::query(
            "SELECT payload_json, expires_at FROM infra_presence WHERE profile_id = $1 AND expires_at > NOW()",
        )
        .bind(profile_id)
        .fetch_optional(&self.pool)
        .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        Ok(Some(PresenceRecord {
            profile_id,
            payload: row.try_get("payload_json")?,
            expires_at: row.try_get("expires_at")?,
        }))
    }

    async fn clear(&self, profile_id: Uuid) -> Result<(), InfraError> {
        sqlx::query("DELETE FROM infra_presence WHERE profile_id = $1")
            .bind(profile_id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }
}

/// HA distributed lease coordinator backed by `infra_leases`.
#[derive(Debug, Clone)]
pub struct PostgresLeaseCoordinator {
    pool: PgPool,
}

impl PostgresLeaseCoordinator {
    /// Wrap a `PgPool` as a lease coordinator.
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }
}

impl LeaseCoordinator for PostgresLeaseCoordinator {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            implementation: "postgres",
            supports_ha: true,
            durable: true,
            ordered: false,
        }
    }

    async fn try_acquire(
        &self,
        lease_key: &str,
        holder_id: &str,
        ttl: Duration,
    ) -> Result<bool, InfraError> {
        let res = sqlx::query(
            "INSERT INTO infra_leases (lease_key, holder_id, expires_at, updated_at)
             VALUES ($1, $2, NOW() + make_interval(secs => $3), NOW())
             ON CONFLICT (lease_key) DO UPDATE
               SET holder_id = EXCLUDED.holder_id,
                   expires_at = EXCLUDED.expires_at,
                   updated_at = NOW()
             WHERE infra_leases.expires_at <= NOW()
                OR infra_leases.holder_id = EXCLUDED.holder_id",
        )
        .bind(lease_key)
        .bind(holder_id)
        .bind(ttl.as_secs_f64())
        .execute(&self.pool)
        .await?;
        Ok(res.rows_affected() > 0)
    }

    async fn release(&self, lease_key: &str, holder_id: &str) -> Result<(), InfraError> {
        sqlx::query("DELETE FROM infra_leases WHERE lease_key = $1 AND holder_id = $2")
            .bind(lease_key)
            .bind(holder_id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }
}
