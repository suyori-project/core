//! PostgreSQL HA implementations (`LISTEN/NOTIFY`, `SKIP LOCKED`, lease rows, TTL cache).

use std::time::Duration;

use sqlx::{PgPool, Row};
use time::OffsetDateTime;
use tokio::sync::broadcast;
use uuid::Uuid;

use crate::traits::{
    BackendCapabilities, CacheEntry, CacheFreshness, DistributedCache, EventBus, EventEnvelope,
    InfraError, LeaseCoordinator, OutboxItem, OutboxQueue, PresenceRecord, PresenceStore,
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

/// HA `EventBus` backed by PostgreSQL `LISTEN/NOTIFY` (`suyori_events` channel).
#[derive(Debug, Clone)]
pub struct PostgresEventBus {
    pool: PgPool,
    tx: broadcast::Sender<EventEnvelope>,
}

impl PostgresEventBus {
    /// Create a PostgreSQL `LISTEN/NOTIFY` event bus and spawn its background listener task.
    pub async fn connect(pool: PgPool, buffer_capacity: usize) -> Result<Self, InfraError> {
        let (tx, _) = broadcast::channel(buffer_capacity.max(64));
        let mut listener = sqlx::postgres::PgListener::connect_with(&pool).await?;
        listener.listen("suyori_events").await?;
        let tx_clone = tx.clone();

        tokio::spawn(async move {
            loop {
                match listener.recv().await {
                    Ok(notification) => {
                        if let Ok(envelope) =
                            serde_json::from_str::<EventEnvelope>(notification.payload())
                        {
                            let _ = tx_clone.send(envelope);
                        }
                    }
                    Err(err) => {
                        tracing::warn!(error = %err, "postgres LISTEN/NOTIFY recv error");
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                }
            }
        });

        Ok(Self { pool, tx })
    }
}

impl EventBus for PostgresEventBus {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            implementation: "postgres",
            supports_ha: true,
            durable: false,
            ordered: true,
        }
    }

    async fn publish(&self, event: EventEnvelope) -> Result<(), InfraError> {
        let encoded = serde_json::to_string(&event)?;
        sqlx::query("SELECT pg_notify('suyori_events', $1)")
            .bind(encoded)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    fn subscribe(&self) -> broadcast::Receiver<EventEnvelope> {
        self.tx.subscribe()
    }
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

/// Durable HA outbox backed by `infra_outbox` with `FOR UPDATE SKIP LOCKED`.
#[derive(Debug, Clone)]
pub struct PostgresOutbox {
    pool: PgPool,
}

impl PostgresOutbox {
    /// Wrap a `PgPool` as a durable outbox queue.
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }
}

impl OutboxQueue for PostgresOutbox {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            implementation: "postgres",
            supports_ha: true,
            durable: true,
            ordered: true,
        }
    }

    async fn enqueue(&self, topic: &str, payload: serde_json::Value) -> Result<Uuid, InfraError> {
        let event_id = Uuid::now_v7();
        sqlx::query("INSERT INTO infra_outbox (event_id, topic, payload_json) VALUES ($1, $2, $3)")
            .bind(event_id)
            .bind(topic)
            .bind(payload)
            .execute(&self.pool)
            .await?;
        Ok(event_id)
    }

    async fn claim_batch(
        &self,
        topic: &str,
        limit: usize,
        lease: Duration,
    ) -> Result<Vec<OutboxItem>, InfraError> {
        let rows = sqlx::query(
            "WITH due AS (
                SELECT event_id
                FROM infra_outbox
                WHERE topic = $1
                  AND completed_at IS NULL
                  AND available_at <= NOW()
                  AND (locked_until IS NULL OR locked_until <= NOW())
                ORDER BY available_at ASC, created_at ASC
                LIMIT $2
                FOR UPDATE SKIP LOCKED
             )
             UPDATE infra_outbox o
             SET attempts = o.attempts + 1,
                 locked_until = NOW() + make_interval(secs => $3)
             FROM due
             WHERE o.event_id = due.event_id
             RETURNING o.event_id, o.topic, o.payload_json, o.attempts",
        )
        .bind(topic)
        .bind(i64::try_from(limit).unwrap_or(50))
        .bind(lease.as_secs_f64())
        .fetch_all(&self.pool)
        .await?;

        let mut items = Vec::with_capacity(rows.len());
        for row in rows {
            let attempts: i32 = row.try_get("attempts")?;
            items.push(OutboxItem {
                event_id: row.try_get("event_id")?,
                topic: row.try_get("topic")?,
                payload: row.try_get("payload_json")?,
                attempts: u32::try_from(attempts).unwrap_or(0),
            });
        }
        Ok(items)
    }

    async fn ack(&self, event_id: Uuid) -> Result<(), InfraError> {
        sqlx::query(
            "UPDATE infra_outbox SET completed_at = NOW(), locked_until = NULL WHERE event_id = $1",
        )
        .bind(event_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn nack(
        &self,
        event_id: Uuid,
        retry_after: Duration,
        error: &str,
    ) -> Result<(), InfraError> {
        sqlx::query(
            "UPDATE infra_outbox
             SET locked_until = NULL,
                 available_at = NOW() + make_interval(secs => $2),
                 last_error = $3
             WHERE event_id = $1",
        )
        .bind(event_id)
        .bind(retry_after.as_secs_f64())
        .bind(error)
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
