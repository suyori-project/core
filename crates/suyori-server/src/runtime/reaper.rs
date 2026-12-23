//! Periodic expiry of credentials, replay keys, ephemeral records and sessions.

use std::time::Duration;

use suyori_infra::LeaseCoordinator;
use uuid::Uuid;

use crate::api::playback;
use crate::state::CoreState;
use crate::store::playback_pg::PlaybackId;

pub(super) async fn reap(state: &CoreState) -> Result<(), &'static str> {
    state.prune_local_backends().await;
    if !state
        .leases
        .try_acquire("reap", &Uuid::now_v7().to_string(), Duration::from_secs(10))
        .await
        .map_err(|_| "reaper lease unavailable")?
    {
        return Ok(());
    }
    let pool = state.store.pg_pool().ok_or("missing PostgreSQL")?;
    crate::store::presence_pg::expire(pool).await?;
    // Limit each pass and skip rows currently locked for consumption or renewal.
    for (table, expiry) in [
        (
            "user_sessions",
            "expires_at<=NOW() OR revoked_at IS NOT NULL",
        ),
        ("oidc_auth_states", "expires_at<=NOW()"),
        ("tracker_oauth_states", "expires_at<=NOW()"),
        ("infra_leases", "expires_at<=NOW()"),
        ("infra_cache", "stale_until<=NOW()"),
        ("infra_presence", "expires_at<=NOW()"),
        ("idempotency_keys", "created_at<=NOW()-INTERVAL '24 hours'"),
        ("infra_outbox", "completed_at<=NOW()-INTERVAL '24 hours'"),
    ] {
        let sql = format!(
            "DELETE FROM {table} WHERE ctid IN
            (SELECT ctid FROM {table} WHERE {expiry} LIMIT 1000 FOR UPDATE SKIP LOCKED)"
        );
        sqlx::query(&sql)
            .execute(pool)
            .await
            .map_err(|_| "record expiry failed")?;
    }

    // The usual stop path claims the session, opens encrypted handles, and
    // keeps failed remote releases available for another pass.
    let sessions = sqlx::query_as::<_, (Uuid, Uuid, Uuid)>(
        "SELECT p.user_id,s.profile_id,s.session_id FROM playback_sessions s
         JOIN profiles p ON s.profile_id=p.profile_id
         WHERE s.expires_at<=NOW() AND (s.stopping_until IS NULL OR s.stopping_until<=NOW())
         ORDER BY s.expires_at LIMIT 100",
    )
    .fetch_all(pool)
    .await
    .map_err(|_| "playback expiry lookup failed")?;
    for (user, profile, id) in sessions {
        if playback::expire(state, PlaybackId { user, profile, id })
            .await
            .is_err()
        {
            tracing::warn!("expired playback cleanup will retry");
        }
    }
    let replay_size = state
        .effective_config
        .config
        .media_relay
        .as_ref()
        .map(|c| c.revocation.replay_buffer_size)
        .unwrap_or(4096);
    crate::relay::prune_relay_tables(pool, replay_size).await?;
    Ok(())
}
