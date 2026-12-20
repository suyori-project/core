//! PostgreSQL persistence (with unit-test memory mirror) for profile library entries and watched episodes.

use sqlx::Row;
use suyori_domain::media::{CanonicalMedia, MediaDomain};
use suyori_domain::sync::{LibraryEntryState, WatchStatus};
use time::OffsetDateTime;
use uuid::Uuid;

use super::{DataStore, WatchedEpisodeRecord};

impl DataStore {
    /// Upsert a profile library entry in PostgreSQL.
    pub async fn upsert_library_entry(
        &self,
        profile_id: Uuid,
        canonical_media_id: Uuid,
        entry: LibraryEntryState,
        last_watched_at: Option<OffsetDateTime>,
    ) -> Result<(), String> {
        match self {
            Self::Postgres(pool) => {
                upsert_library_entry(
                    pool,
                    profile_id,
                    canonical_media_id,
                    &entry,
                    last_watched_at,
                )
                .await
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let mut store = lock.write().await;
                store
                    .dataset
                    .libraries
                    .entry(profile_id)
                    .or_default()
                    .insert(canonical_media_id, entry);
                if let Some(ts) = last_watched_at {
                    store
                        .dataset
                        .last_watched
                        .insert((profile_id, canonical_media_id), ts);
                }
                Ok(())
            }
        }
    }

    /// Fetch a single library entry for `(profile_id, canonical_media_id)`.
    pub async fn get_library_entry(
        &self,
        profile_id: Uuid,
        canonical_media_id: Uuid,
    ) -> Result<Option<LibraryEntryState>, String> {
        match self {
            Self::Postgres(pool) => get_library_entry(pool, profile_id, canonical_media_id).await,
            #[cfg(test)]
            Self::Memory(lock) => Ok(lock
                .read()
                .await
                .dataset
                .libraries
                .get(&profile_id)
                .and_then(|m| m.get(&canonical_media_id))
                .cloned()),
        }
    }

    /// List library entries for a profile, optionally filtered by domain and watch status.
    pub async fn list_library_entries(
        &self,
        profile_id: Uuid,
        domain: Option<MediaDomain>,
        statuses: &[WatchStatus],
    ) -> Result<Vec<(CanonicalMedia, LibraryEntryState)>, String> {
        match self {
            Self::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT l.canonical_media_id, l.status, l.progress_count, l.rewatch_count,
                            l.score_normalized, l.started_at, l.completed_at, l.notes,
                            l.is_private, l.custom_lists, l.updated_at
                     FROM library_entries l
                     JOIN canonical_media m ON m.canonical_id = l.canonical_media_id
                     WHERE l.profile_id = $1
                     ORDER BY l.updated_at DESC",
                )
                .bind(profile_id)
                .fetch_all(pool)
                .await
                .map_err(|e| format!("list_library_entries failed: {e}"))?;
                let mut out = Vec::new();
                for row in rows {
                    let media_id: Uuid = row
                        .try_get("canonical_media_id")
                        .map_err(|e| e.to_string())?;
                    let entry = library_entry_from_row(&row)?;
                    if !statuses.is_empty() && !statuses.contains(&entry.status) {
                        continue;
                    }
                    if let Some(media) = self.get_media(media_id).await? {
                        if domain.is_some_and(|d| media.domain != d) {
                            continue;
                        }
                        out.push((media, entry));
                    }
                }
                Ok(out)
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let store = lock.read().await;
                let Some(lib) = store.dataset.libraries.get(&profile_id) else {
                    return Ok(Vec::new());
                };
                let mut out = Vec::new();
                for (media_id, entry) in lib {
                    if !statuses.is_empty() && !statuses.contains(&entry.status) {
                        continue;
                    }
                    if let Some(media) = store.dataset.media.get(media_id) {
                        if domain.is_some_and(|d| media.domain != d) {
                            continue;
                        }
                        out.push((media.clone(), entry.clone()));
                    }
                }
                out.sort_by_key(|a| std::cmp::Reverse(a.1.updated_at));
                Ok(out)
            }
        }
    }

    /// Delete a library entry for `(profile_id, canonical_media_id)`.
    pub async fn delete_library_entry(
        &self,
        profile_id: Uuid,
        canonical_media_id: Uuid,
    ) -> Result<bool, String> {
        match self {
            Self::Postgres(pool) => {
                delete_library_entry(pool, profile_id, canonical_media_id).await
            }
            #[cfg(test)]
            Self::Memory(lock) => Ok(lock
                .write()
                .await
                .dataset
                .libraries
                .get_mut(&profile_id)
                .and_then(|m| m.remove(&canonical_media_id))
                .is_some()),
        }
    }

    /// Persist episode watch position / completion status.
    pub async fn upsert_watched_episode(&self, rec: WatchedEpisodeRecord) -> Result<(), String> {
        match self {
            Self::Postgres(pool) => upsert_watched_episode(pool, &rec).await,
            #[cfg(test)]
            Self::Memory(lock) => {
                lock.write()
                    .await
                    .watched_episodes
                    .insert((rec.profile_id, rec.canonical_episode_id), rec);
                Ok(())
            }
        }
    }

    /// Count completed watched episodes for `(profile_id, canonical_media_id)`.
    pub async fn count_completed_episodes(
        &self,
        profile_id: Uuid,
        canonical_media_id: Uuid,
    ) -> Result<u32, String> {
        match self {
            Self::Postgres(pool) => {
                count_completed_episodes(pool, profile_id, canonical_media_id).await
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let store = lock.read().await;
                Ok(store
                    .watched_episodes
                    .values()
                    .filter(|w| {
                        w.profile_id == profile_id
                            && w.canonical_media_id == canonical_media_id
                            && w.completed
                    })
                    .count() as u32)
            }
        }
    }
}

pub(super) fn library_entry_from_row(
    row: &sqlx::postgres::PgRow,
) -> Result<LibraryEntryState, String> {
    entry_from_row(row, "started_at", "updated_at")
}

pub(super) fn entry_from_row(
    row: &sqlx::postgres::PgRow,
    started_at: &str,
    updated_at: &str,
) -> Result<LibraryEntryState, String> {
    let status_raw: String = row.try_get("status").map_err(|e| e.to_string())?;
    let status = WatchStatus::parse(&status_raw).unwrap_or(WatchStatus::PlanToWatch);
    let progress: i32 = row.try_get("progress_count").unwrap_or(0);
    let rewatch: i32 = row.try_get("rewatch_count").unwrap_or(0);
    let score: Option<i32> = row.try_get("score_normalized").unwrap_or(None);
    Ok(LibraryEntryState {
        status,
        progress_count: progress.max(0) as u32,
        rewatch_count: rewatch.max(0) as u32,
        score_normalized: score.and_then(|v| u8::try_from(v).ok()),
        started_at: row.try_get(started_at).unwrap_or(None),
        completed_at: row.try_get("completed_at").unwrap_or(None),
        notes: row.try_get("notes").unwrap_or_default(),
        is_private: row.try_get("is_private").unwrap_or(false),
        custom_lists: row.try_get("custom_lists").unwrap_or_default(),
        updated_at: row
            .try_get(updated_at)
            .unwrap_or_else(|_| OffsetDateTime::now_utc()),
    })
}

pub(super) async fn upsert_library_entry(
    pool: impl sqlx::PgExecutor<'_>,
    profile_id: Uuid,
    canonical_media_id: Uuid,
    entry: &LibraryEntryState,
    last_watched_at: Option<OffsetDateTime>,
) -> Result<(), String> {
    sqlx::query(
                    "INSERT INTO library_entries (
                        profile_id, canonical_media_id, status, progress_count, rewatch_count,
                        score_normalized, started_at, completed_at, last_watched_at,
                        notes, is_private, custom_lists, updated_at
                     ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
                     ON CONFLICT (profile_id, canonical_media_id) DO UPDATE
                       SET status = EXCLUDED.status,
                           progress_count = EXCLUDED.progress_count,
                           rewatch_count = EXCLUDED.rewatch_count,
                           score_normalized = EXCLUDED.score_normalized,
                           started_at = EXCLUDED.started_at,
                           completed_at = EXCLUDED.completed_at,
                           last_watched_at = GREATEST(EXCLUDED.last_watched_at, library_entries.last_watched_at),
                           notes = EXCLUDED.notes,
                           is_private = EXCLUDED.is_private,
                           custom_lists = EXCLUDED.custom_lists,
                           updated_at = EXCLUDED.updated_at",
                )
                .bind(profile_id)
                .bind(canonical_media_id)
                .bind(entry.status.as_str())
                .bind(entry.progress_count as i32)
                .bind(entry.rewatch_count as i32)
                .bind(entry.score_normalized.map(i32::from))
                .bind(entry.started_at)
                .bind(entry.completed_at)
                .bind(last_watched_at)
                .bind(&entry.notes)
                .bind(entry.is_private)
                .bind(&entry.custom_lists)
                .bind(entry.updated_at)
                .execute(pool)
                .await
                .map_err(|e| format!("upsert_library_entry failed: {e}"))?;
    Ok(())
}

pub(super) async fn get_library_entry(
    pool: impl sqlx::PgExecutor<'_>,
    profile_id: Uuid,
    canonical_media_id: Uuid,
) -> Result<Option<LibraryEntryState>, String> {
    let row = sqlx::query(
        "SELECT status, progress_count, rewatch_count, score_normalized,
                            started_at, completed_at, notes, is_private, custom_lists, updated_at
                     FROM library_entries
                     WHERE profile_id = $1 AND canonical_media_id = $2",
    )
    .bind(profile_id)
    .bind(canonical_media_id)
    .fetch_optional(pool)
    .await
    .map_err(|e| format!("get_library_entry failed: {e}"))?;
    row.as_ref().map(library_entry_from_row).transpose()
}

pub(super) async fn delete_library_entry(
    pool: impl sqlx::PgExecutor<'_>,
    profile_id: Uuid,
    canonical_media_id: Uuid,
) -> Result<bool, String> {
    let res = sqlx::query(
        "DELETE FROM library_entries WHERE profile_id = $1 AND canonical_media_id = $2",
    )
    .bind(profile_id)
    .bind(canonical_media_id)
    .execute(pool)
    .await
    .map_err(|e| format!("delete_library_entry failed: {e}"))?;
    Ok(res.rows_affected() > 0)
}

pub(super) async fn upsert_watched_episode(
    pool: impl sqlx::PgExecutor<'_>,
    rec: &WatchedEpisodeRecord,
) -> Result<(), String> {
    sqlx::query(
                    "INSERT INTO watched_episodes (
                        profile_id, canonical_media_id, canonical_episode_id,
                        position_seconds, duration_seconds, completed, watched_at
                     ) VALUES ($1,$2,$3,$4,$5,$6,$7)
                     ON CONFLICT (profile_id, canonical_episode_id) DO UPDATE
                       SET position_seconds = CASE WHEN EXCLUDED.watched_at >= watched_episodes.watched_at THEN EXCLUDED.position_seconds ELSE watched_episodes.position_seconds END,
                           duration_seconds = GREATEST(watched_episodes.duration_seconds, EXCLUDED.duration_seconds),
                           completed = watched_episodes.completed OR EXCLUDED.completed,
                           watched_at = GREATEST(EXCLUDED.watched_at, watched_episodes.watched_at)",
                )
                .bind(rec.profile_id)
                .bind(rec.canonical_media_id)
                .bind(rec.canonical_episode_id)
                .bind(rec.position_seconds)
                .bind(rec.duration_seconds)
                .bind(rec.completed)
                .bind(rec.watched_at)
                .execute(pool)
                .await
                .map_err(|e| format!("upsert_watched_episode failed: {e}"))?;
    Ok(())
}

pub(super) async fn count_completed_episodes(
    pool: impl sqlx::PgExecutor<'_>,
    profile_id: Uuid,
    canonical_media_id: Uuid,
) -> Result<u32, String> {
    let row = sqlx::query(
        "SELECT COUNT(*)::int AS cnt FROM watched_episodes
                     WHERE profile_id = $1 AND canonical_media_id = $2 AND completed = TRUE",
    )
    .bind(profile_id)
    .bind(canonical_media_id)
    .fetch_one(pool)
    .await
    .map_err(|e| format!("count_completed_episodes failed: {e}"))?;
    let cnt: i32 = row.try_get("cnt").map_err(|e| e.to_string())?;
    Ok(cnt.max(0) as u32)
}
