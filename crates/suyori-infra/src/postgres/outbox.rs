//! Durable delivery, per-target coalescing and claim fencing.

use sqlx::{PgConnection, PgPool, Row};
use std::time::Duration;
use uuid::Uuid;

use crate::{BackendCapabilities, InfraError, OutboxItem, OutboxQueue};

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
        let mut conn = self.pool.acquire().await?;
        Self::enqueue_in(&mut conn, topic, payload).await
    }

    async fn claim_batch(
        &self,
        topic: &str,
        limit: usize,
        lease: Duration,
    ) -> Result<Vec<OutboxItem>, InfraError> {
        self.claim(topic, limit, lease, None).await
    }

    async fn ack(&self, event_id: Uuid) -> Result<(), InfraError> {
        sqlx::query(
            "UPDATE infra_outbox SET completed_at = NOW(), locked_until = NULL WHERE event_id = $1 AND profile_id IS NULL",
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
             WHERE event_id = $1 AND profile_id IS NULL",
        )
        .bind(event_id)
        .bind(retry_after.as_secs_f64())
        .bind(error)
        .execute(&self.pool)
        .await?;
        Ok(())
    }
}

/// Result of delivering an exclusively leased tracker mutation.
#[derive(Clone, Copy)]
pub enum DeliveryResult {
    /// The provider confirmed this mutation.
    Delivered,
    /// An outstanding operation or open circuit prevented a delivery attempt.
    Busy,
    /// Wait before retrying. Reasons must be static and free of provider details.
    Retry(Duration, &'static str),
    /// The retry budget has been exhausted.
    DeadLetter(&'static str),
}

impl PostgresOutbox {
    /// Record a standalone event in the transaction that produced it.
    pub async fn enqueue_in(
        conn: &mut PgConnection,
        topic: &str,
        payload: serde_json::Value,
    ) -> Result<Uuid, InfraError> {
        let event_id = Uuid::now_v7();
        sqlx::query("INSERT INTO infra_outbox (event_id, topic, payload_json) VALUES ($1, $2, $3)")
            .bind(event_id)
            .bind(topic)
            .bind(payload)
            .execute(conn)
            .await?;
        Ok(event_id)
    }

    async fn claim(
        &self,
        topic: &str,
        limit: usize,
        lease: Duration,
        event_id: Option<Uuid>,
    ) -> Result<Vec<OutboxItem>, InfraError> {
        let rows = sqlx::query(
            "WITH due AS (
                SELECT event_id
                FROM infra_outbox o
                WHERE topic = $1 AND ($5::uuid IS NULL OR o.event_id = $5)
                  AND (profile_id IS NULL OR EXISTS (SELECT 1 FROM profiles p
                      JOIN users u ON u.user_id=p.user_id WHERE p.profile_id=o.profile_id AND u.active))
                  AND NOT EXISTS (SELECT 1 FROM sync_conflicts c
                      WHERE c.profile_id=o.profile_id AND c.canonical_media_id=o.canonical_media_id
                        AND NOT c.resolved)
                  AND completed_at IS NULL AND dead_lettered_at IS NULL
                  AND available_at <= NOW()
                  AND (locked_until IS NULL OR locked_until <= NOW())
                ORDER BY available_at ASC, created_at ASC
                LIMIT $2
                FOR UPDATE SKIP LOCKED
             )
             UPDATE infra_outbox o
             SET attempts = o.attempts + 1, claim_id=$4,
                 locked_until = NOW() + make_interval(secs => $3)
             FROM due
             WHERE o.event_id = due.event_id
             RETURNING o.event_id, o.topic, o.payload_json, o.attempts, o.claim_id",
        )
        .bind(topic)
        .bind(i64::try_from(limit).unwrap_or(50))
        .bind(lease.as_secs_f64())
        .bind(Uuid::now_v7())
        .bind(event_id)
        .fetch_all(&self.pool)
        .await?;

        let mut items = Vec::with_capacity(rows.len());
        for row in rows {
            let attempts: i32 = row.try_get("attempts")?;
            items.push(OutboxItem {
                event_id: row.try_get("event_id")?,
                claim_id: row.try_get("claim_id")?,
                topic: row.try_get("topic")?,
                payload: row.try_get("payload_json")?,
                attempts: u32::try_from(attempts).unwrap_or(0),
            });
        }
        Ok(items)
    }

    /// Claim a specific freshly queued change during authenticated manual sync.
    pub async fn claim_change(
        &self,
        plugin: &str,
        event: Uuid,
        lease: Duration,
    ) -> Result<Option<OutboxItem>, InfraError> {
        Ok(self
            .claim(&format!("library_sync:{plugin}"), 1, lease, Some(event))
            .await?
            .pop())
    }

    /// Enqueue in the caller's transaction. Coalesce edits on one profile,
    /// plugin and media. An edit during delivery resets attempts but retains
    /// the lease until the older operation has stopped writing to the provider.
    pub async fn enqueue_tracker_in(
        &self,
        conn: &mut PgConnection,
        profile: Uuid,
        plugin: &str,
        media: Uuid,
        flags: serde_json::Value,
    ) -> Result<Option<Uuid>, InfraError> {
        Ok(sqlx::query_scalar(
            "INSERT INTO infra_outbox AS pending
             (event_id, topic, payload_json, profile_id, plugin_id, canonical_media_id)
             SELECT $1, $2, $3, l.profile_id, l.plugin_id, $6
             FROM profile_tracker_links l WHERE l.profile_id=$4 AND l.plugin_id=$5
             ON CONFLICT (profile_id, plugin_id, canonical_media_id)
                 WHERE profile_id IS NOT NULL AND completed_at IS NULL
             DO UPDATE SET payload_json=pending.payload_json || EXCLUDED.payload_json,
                 attempts=0, available_at=NOW(), last_error=NULL, dead_lettered_at=NULL RETURNING event_id",
        )
        .bind(Uuid::now_v7())
        .bind(format!("library_sync:{plugin}"))
        .bind(flags)
        .bind(profile)
        .bind(plugin)
        .bind(media)
        .fetch_optional(conn)
        .await?)
    }

    /// Current pending and dead-letter counts. Claimed items remain pending.
    pub async fn counts(&self, plugin: Option<&str>) -> Result<(i64, i64), InfraError> {
        Ok(sqlx::query_as(
            "SELECT COUNT(*) FILTER (WHERE dead_lettered_at IS NULL),
                    COUNT(*) FILTER (WHERE dead_lettered_at IS NOT NULL)
             FROM infra_outbox WHERE completed_at IS NULL AND profile_id IS NOT NULL
                AND ($1::text IS NULL OR plugin_id=$1)",
        )
        .bind(plugin)
        .fetch_one(&self.pool)
        .await?)
    }

    /// Resolve a still-current claim to its owning profile and media.
    pub async fn target(
        &self,
        item: &OutboxItem,
        plugin: &str,
    ) -> Result<Option<(Uuid, Uuid)>, InfraError> {
        Ok(sqlx::query_as(
            "SELECT o.profile_id,o.canonical_media_id FROM infra_outbox o
             JOIN profiles p ON p.profile_id=o.profile_id JOIN users u ON u.user_id=p.user_id
             WHERE event_id=$1 AND claim_id=$2 AND o.plugin_id=$3 AND o.attempts>0
                AND o.completed_at IS NULL AND o.dead_lettered_at IS NULL AND u.active
                AND NOT EXISTS (SELECT 1 FROM sync_conflicts c
                    WHERE c.profile_id=o.profile_id AND c.canonical_media_id=o.canonical_media_id
                      AND NOT c.resolved)
                AND o.locked_until>NOW()",
        )
        .bind(item.event_id)
        .bind(item.claim_id)
        .bind(plugin)
        .fetch_optional(&self.pool)
        .await?)
    }

    /// Settle exactly the leased revision. Stale completions cannot acknowledge
    /// a reclaimed lease or an edit queued while an RPC was in flight.
    pub async fn settle_tracker(
        &self,
        item: &OutboxItem,
        result: DeliveryResult,
    ) -> Result<(), InfraError> {
        let mut conn = self.pool.acquire().await?;
        self.settle_tracker_in(&mut conn, item, result)
            .await
            .map(|_| ())
    }

    /// Atomically update the delivery status alongside the corresponding sync snapshot.
    pub async fn settle_tracker_in(
        &self,
        conn: &mut PgConnection,
        item: &OutboxItem,
        result: DeliveryResult,
    ) -> Result<bool, InfraError> {
        Self::settle_claim(conn, item, result, true).await
    }

    /// Fence standalone events by claim and topic, including after lease expiry.
    pub async fn settle_event(
        &self,
        item: &OutboxItem,
        result: DeliveryResult,
    ) -> Result<(), InfraError> {
        let mut conn = self.pool.acquire().await?;
        Self::settle_claim(&mut conn, item, result, false)
            .await
            .map(|_| ())
    }

    async fn settle_claim(
        conn: &mut PgConnection,
        item: &OutboxItem,
        result: DeliveryResult,
        tracker: bool,
    ) -> Result<bool, InfraError> {
        let (delivered, busy, delay, error, dead) = match result {
            DeliveryResult::Delivered => (true, false, 0.0, None, false),
            DeliveryResult::Busy => (false, true, 1.0, None, false),
            DeliveryResult::Retry(wait, reason) => {
                (false, false, wait.as_secs_f64(), Some(reason), false)
            }
            DeliveryResult::DeadLetter(reason) => (false, false, 0.0, Some(reason), true),
        };
        let settled: Option<bool> = sqlx::query_scalar(
            "UPDATE infra_outbox SET locked_until=NULL, claim_id=NULL,
                completed_at=CASE WHEN attempts>0 AND $3 THEN NOW() END,
                dead_lettered_at=CASE WHEN attempts>0 AND $4 THEN NOW() END,
                last_error=CASE WHEN attempts>0 THEN $5 END,
                available_at=CASE WHEN attempts>0 THEN NOW()+make_interval(secs=>$6) ELSE NOW() END,
                attempts=CASE WHEN $7 THEN GREATEST(attempts-1,0) ELSE attempts END
             WHERE event_id=$1 AND claim_id=$2 AND (profile_id IS NOT NULL)=$8 AND topic=$9
                 AND completed_at IS NULL RETURNING completed_at IS NOT NULL",
        )
        .bind(item.event_id)
        .bind(item.claim_id)
        .bind(delivered)
        .bind(dead)
        .bind(error)
        .bind(delay)
        .bind(busy)
        .bind(tracker)
        .bind(&item.topic)
        .fetch_optional(conn)
        .await?;
        Ok(settled == Some(true))
    }
}
