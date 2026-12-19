//! PostgreSQL persistence (with unit-test memory mirror) for 3-way sync snapshots and open sync conflicts.

use std::collections::HashMap;

use sqlx::Row;
use suyori_domain::sync::LibraryEntryState;
use time::OffsetDateTime;
use uuid::Uuid;

use super::{DataStore, OpenSyncConflict, SyncSnapshotRecord};

impl DataStore {
    /// Persist a 3-way sync baseline snapshot.
    pub async fn upsert_sync_snapshot(&self, snap: SyncSnapshotRecord) -> Result<(), String> {
        match self {
            Self::Postgres(pool) => upsert_sync_snapshot(pool, &snap).await,
            #[cfg(test)]
            Self::Memory(lock) => {
                lock.write().await.sync_snapshots.insert(
                    (
                        snap.profile_id,
                        snap.plugin_id.clone(),
                        snap.canonical_media_id,
                    ),
                    snap,
                );
                Ok(())
            }
        }
    }

    /// List all sync snapshots for `(profile_id, plugin_id)`.
    pub async fn list_sync_snapshots(
        &self,
        profile_id: Uuid,
        plugin_id: &str,
    ) -> Result<HashMap<Uuid, SyncSnapshotRecord>, String> {
        match self {
            Self::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT profile_id, plugin_id, canonical_media_id, remote_entry_id, snapshot_json, synced_at
                     FROM tracker_sync_snapshots WHERE profile_id = $1 AND plugin_id = $2",
                )
                .bind(profile_id)
                .bind(plugin_id)
                .fetch_all(pool)
                .await
                .map_err(|e| format!("list_sync_snapshots failed: {e}"))?;
                let mut out = HashMap::new();
                for r in rows {
                    let media_id: Uuid =
                        r.try_get("canonical_media_id").map_err(|e| e.to_string())?;
                    let val: serde_json::Value =
                        r.try_get("snapshot_json").map_err(|e| e.to_string())?;
                    let state: LibraryEntryState =
                        serde_json::from_value(val).map_err(|e| e.to_string())?;
                    out.insert(
                        media_id,
                        SyncSnapshotRecord {
                            profile_id,
                            plugin_id: plugin_id.to_owned(),
                            canonical_media_id: media_id,
                            remote_entry_id: r
                                .try_get("remote_entry_id")
                                .map_err(|e| e.to_string())?,
                            state,
                            synced_at: r.try_get("synced_at").map_err(|e| e.to_string())?,
                        },
                    );
                }
                Ok(out)
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let store = lock.read().await;
                Ok(store
                    .sync_snapshots
                    .iter()
                    .filter(|((pid, plug, _), _)| *pid == profile_id && plug == plugin_id)
                    .map(|((_, _, mid), v)| (*mid, v.clone()))
                    .collect())
            }
        }
    }

    /// Delete a sync snapshot after local+remote convergence on deletion.
    pub async fn delete_sync_snapshot(
        &self,
        profile_id: Uuid,
        plugin_id: &str,
        canonical_media_id: Uuid,
    ) -> Result<(), String> {
        match self {
            Self::Postgres(pool) => {
                delete_sync_snapshot(pool, profile_id, plugin_id, canonical_media_id).await
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                lock.write().await.sync_snapshots.remove(&(
                    profile_id,
                    plugin_id.to_owned(),
                    canonical_media_id,
                ));
                Ok(())
            }
        }
    }

    /// Record an open sync conflict.
    pub async fn insert_sync_conflict(&self, conflict: OpenSyncConflict) -> Result<(), String> {
        match self {
            Self::Postgres(pool) => insert_sync_conflict(pool, &conflict).await,
            #[cfg(test)]
            Self::Memory(lock) => {
                lock.write()
                    .await
                    .open_conflicts
                    .insert(conflict.conflict_id, conflict);
                Ok(())
            }
        }
    }

    pub(crate) async fn conflict_count(&self, plugin: Option<&str>) -> Result<u64, String> {
        match self {
            Self::Postgres(pool) => sqlx::query_scalar::<_, i64>(
                "SELECT COUNT(*) FROM sync_conflicts
                    WHERE NOT resolved AND ($1::text IS NULL OR plugin_id=$1)",
            )
            .bind(plugin)
            .fetch_one(pool)
            .await
            .map(|n| n as u64)
            .map_err(|_| "failed counting open conflicts".to_owned()),
            #[cfg(test)]
            Self::Memory(lock) => Ok(lock
                .read()
                .await
                .open_conflicts
                .values()
                .filter(|c| plugin.is_none_or(|id| c.plugin_id == id))
                .count() as u64),
        }
    }

    /// List unresolved sync conflicts (optionally filtered to one profile).
    pub async fn list_open_conflicts(
        &self,
        profile_id: Option<Uuid>,
        limit: usize,
    ) -> Result<Vec<OpenSyncConflict>, String> {
        match self {
            Self::Postgres(pool) => {
                let rows = if let Some(pid) = profile_id {
                    sqlx::query(
                        "SELECT conflict_id, profile_id, canonical_media_id, plugin_id,
                                field_name, local_value, remote_value, detected_at
                         FROM sync_conflicts
                         WHERE profile_id = $1 AND NOT resolved
                         ORDER BY detected_at DESC LIMIT $2",
                    )
                    .bind(pid)
                    .bind(i64::try_from(limit.max(1)).unwrap_or(50))
                    .fetch_all(pool)
                    .await
                    .map_err(|e| format!("list_open_conflicts failed: {e}"))?
                } else {
                    sqlx::query(
                        "SELECT conflict_id, profile_id, canonical_media_id, plugin_id,
                                field_name, local_value, remote_value, detected_at
                         FROM sync_conflicts
                         WHERE NOT resolved
                         ORDER BY detected_at DESC LIMIT $1",
                    )
                    .bind(i64::try_from(limit.max(1)).unwrap_or(50))
                    .fetch_all(pool)
                    .await
                    .map_err(|e| format!("list_open_conflicts failed: {e}"))?
                };
                rows.iter().map(conflict_from_row).collect()
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let store = lock.read().await;
                Ok(store
                    .open_conflicts
                    .values()
                    .filter(|c| profile_id.is_none_or(|pid| c.profile_id == pid))
                    .take(limit.max(1))
                    .cloned()
                    .collect())
            }
        }
    }

    /// Mark an open sync conflict resolved and return its record.
    pub async fn resolve_sync_conflict(
        &self,
        conflict_id: Uuid,
        profile_id: Uuid,
    ) -> Result<Option<OpenSyncConflict>, String> {
        match self {
            Self::Postgres(pool) => {
                let row = sqlx::query(
                    "UPDATE sync_conflicts SET resolved = TRUE, resolved_at = NOW()
                     WHERE conflict_id = $1 AND profile_id = $2 AND NOT resolved
                     RETURNING conflict_id, profile_id, canonical_media_id, plugin_id,
                               field_name, local_value, remote_value, detected_at",
                )
                .bind(conflict_id)
                .bind(profile_id)
                .fetch_optional(pool)
                .await
                .map_err(|e| format!("resolve_sync_conflict failed: {e}"))?;
                row.as_ref().map(conflict_from_row).transpose()
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let mut store = lock.write().await;
                if store
                    .open_conflicts
                    .get(&conflict_id)
                    .is_some_and(|c| c.profile_id == profile_id)
                {
                    Ok(store.open_conflicts.remove(&conflict_id))
                } else {
                    Ok(None)
                }
            }
        }
    }
}

fn conflict_from_row(row: &sqlx::postgres::PgRow) -> Result<OpenSyncConflict, String> {
    Ok(OpenSyncConflict {
        conflict_id: row.try_get("conflict_id").map_err(|e| e.to_string())?,
        profile_id: row.try_get("profile_id").map_err(|e| e.to_string())?,
        canonical_media_id: row
            .try_get("canonical_media_id")
            .map_err(|e| e.to_string())?,
        plugin_id: row.try_get("plugin_id").map_err(|e| e.to_string())?,
        field_name: row.try_get("field_name").map_err(|e| e.to_string())?,
        local_value: row.try_get("local_value").map_err(|e| e.to_string())?,
        remote_value: row.try_get("remote_value").map_err(|e| e.to_string())?,
        detected_at: row
            .try_get("detected_at")
            .unwrap_or_else(|_| OffsetDateTime::now_utc()),
    })
}

pub(super) async fn upsert_sync_snapshot(
    pool: impl sqlx::PgExecutor<'_>,
    snap: &SyncSnapshotRecord,
) -> Result<(), String> {
    let json = serde_json::to_value(&snap.state).map_err(|e| e.to_string())?;
    sqlx::query(
                    "INSERT INTO tracker_sync_snapshots (
                        profile_id, plugin_id, canonical_media_id, remote_entry_id, snapshot_json, synced_at
                     ) VALUES ($1,$2,$3,$4,$5,$6)
                     ON CONFLICT (profile_id, plugin_id, canonical_media_id) DO UPDATE
                       SET remote_entry_id = COALESCE(NULLIF(EXCLUDED.remote_entry_id, ''), tracker_sync_snapshots.remote_entry_id),
                           snapshot_json = EXCLUDED.snapshot_json,
                           synced_at = EXCLUDED.synced_at",
                )
                .bind(snap.profile_id)
                .bind(&snap.plugin_id)
                .bind(snap.canonical_media_id)
                .bind(&snap.remote_entry_id)
                .bind(json)
                .bind(snap.synced_at)
                .execute(pool)
                .await
                .map_err(|e| format!("upsert_sync_snapshot failed: {e}"))?;
    Ok(())
}

pub(super) async fn delete_sync_snapshot(
    pool: impl sqlx::PgExecutor<'_>,
    profile_id: Uuid,
    plugin_id: &str,
    canonical_media_id: Uuid,
) -> Result<(), String> {
    sqlx::query(
        "DELETE FROM tracker_sync_snapshots
                     WHERE profile_id = $1 AND plugin_id = $2 AND canonical_media_id = $3",
    )
    .bind(profile_id)
    .bind(plugin_id)
    .bind(canonical_media_id)
    .execute(pool)
    .await
    .map_err(|e| format!("delete_sync_snapshot failed: {e}"))?;
    Ok(())
}

pub(super) async fn insert_sync_conflict(
    pool: impl sqlx::PgExecutor<'_>,
    conflict: &OpenSyncConflict,
) -> Result<(), String> {
    sqlx::query(
        "INSERT INTO sync_conflicts (
                        conflict_id, profile_id, canonical_media_id, plugin_id,
                        field_name, local_value, remote_value, resolved, detected_at
                     ) VALUES ($1,$2,$3,$4,$5,$6,$7,FALSE,$8)",
    )
    .bind(conflict.conflict_id)
    .bind(conflict.profile_id)
    .bind(conflict.canonical_media_id)
    .bind(&conflict.plugin_id)
    .bind(&conflict.field_name)
    .bind(&conflict.local_value)
    .bind(&conflict.remote_value)
    .bind(conflict.detected_at)
    .execute(pool)
    .await
    .map_err(|e| format!("insert_sync_conflict failed: {e}"))?;
    Ok(())
}
