//! Batched read-side watched episode IDs and playback resume progress.

use std::collections::HashMap;

use sqlx::Row;
use time::OffsetDateTime;
use uuid::Uuid;

use super::DataStore;

/// Saved playback resume position for an episode or whole title.
#[derive(Debug, Clone)]
pub struct PlaybackResumeRecord {
    /// Episode UUID for episode-level progress; `None` for movie/title-level progress.
    pub canonical_episode_id: Option<Uuid>,
    /// Playback position in seconds.
    pub position_seconds: f64,
    /// Known duration in seconds.
    pub duration_seconds: f64,
    /// Timestamp when this position was recorded.
    pub updated_at: OffsetDateTime,
}

/// Aggregated watched episode IDs and resume progress for one `(profile, media)`.
#[derive(Debug, Clone, Default)]
pub struct EntryPlaybackProgress {
    /// Completed episode UUIDs sorted deterministically.
    pub watched_episode_ids: Vec<Uuid>,
    /// Most recent saved resume position for this title, if any.
    pub resume: Option<PlaybackResumeRecord>,
    /// All saved episode and title-level playback positions ordered newest first.
    pub episode_progress: Vec<PlaybackResumeRecord>,
}

impl DataStore {
    #[cfg(test)]
    pub(crate) async fn upsert_title_progress(
        &self,
        profile_id: Uuid,
        canonical_media_id: Uuid,
        position_seconds: f64,
        duration_seconds: f64,
        updated_at: OffsetDateTime,
    ) -> Result<(), String> {
        let Self::Memory(lock) = self else {
            return Ok(());
        };
        let mut store = lock.write().await;
        let key = (profile_id, canonical_media_id);
        let replace = store
            .playback_progress
            .get(&key)
            .is_none_or(|prev| updated_at >= prev.updated_at);
        if replace {
            store.playback_progress.insert(
                key,
                PlaybackResumeRecord {
                    canonical_episode_id: None,
                    position_seconds,
                    duration_seconds,
                    updated_at,
                },
            );
        }
        Ok(())
    }

    /// Load watched episode IDs and saved resume positions for one `(profile, media)`.
    pub async fn load_entry_progress(
        &self,
        profile_id: Uuid,
        canonical_media_id: Uuid,
    ) -> Result<EntryPlaybackProgress, String> {
        let mut map = self
            .load_entry_progress_batch(profile_id, &[canonical_media_id])
            .await?;
        Ok(map.remove(&canonical_media_id).unwrap_or_default())
    }

    /// Batch-load watched episode IDs and saved resume positions for `(profile, media_ids)`.
    pub async fn load_entry_progress_batch(
        &self,
        profile_id: Uuid,
        media_ids: &[Uuid],
    ) -> Result<HashMap<Uuid, EntryPlaybackProgress>, String> {
        if media_ids.is_empty() {
            return Ok(HashMap::new());
        }
        let mut by_media: HashMap<Uuid, EntryPlaybackProgress> = HashMap::new();
        match self {
            Self::Postgres(pool) => {
                let ep_rows = sqlx::query(
                    "SELECT canonical_media_id, canonical_episode_id, position_seconds,
                            duration_seconds, completed, watched_at
                     FROM watched_episodes
                     WHERE profile_id = $1 AND canonical_media_id = ANY($2)",
                )
                .bind(profile_id)
                .bind(media_ids)
                .fetch_all(pool)
                .await
                .map_err(|e| format!("load watched_episodes failed: {e}"))?;

                for row in ep_rows {
                    let media_id: Uuid = row
                        .try_get("canonical_media_id")
                        .map_err(|e| e.to_string())?;
                    let ep_id: Uuid = row
                        .try_get("canonical_episode_id")
                        .map_err(|e| e.to_string())?;
                    let position_seconds: f64 = row.try_get("position_seconds").unwrap_or(0.0);
                    let duration_seconds: f64 = row.try_get("duration_seconds").unwrap_or(0.0);
                    let completed: bool = row.try_get("completed").unwrap_or(false);
                    let watched_at: OffsetDateTime = row
                        .try_get("watched_at")
                        .unwrap_or_else(|_| OffsetDateTime::now_utc());

                    let bucket = by_media.entry(media_id).or_default();
                    if completed {
                        bucket.watched_episode_ids.push(ep_id);
                    }
                    if position_seconds > 0.0 || duration_seconds > 0.0 {
                        bucket.episode_progress.push(PlaybackResumeRecord {
                            canonical_episode_id: Some(ep_id),
                            position_seconds,
                            duration_seconds,
                            updated_at: watched_at,
                        });
                    }
                }

                let title_rows = sqlx::query(
                    "SELECT canonical_media_id, position_seconds, duration_seconds, recorded_at
                     FROM playback_progress
                     WHERE profile_id = $1 AND canonical_media_id = ANY($2)",
                )
                .bind(profile_id)
                .bind(media_ids)
                .fetch_all(pool)
                .await
                .map_err(|e| format!("load playback_progress failed: {e}"))?;

                for row in title_rows {
                    let media_id: Uuid = row
                        .try_get("canonical_media_id")
                        .map_err(|e| e.to_string())?;
                    let position_seconds: f64 = row.try_get("position_seconds").unwrap_or(0.0);
                    let duration_seconds: f64 = row.try_get("duration_seconds").unwrap_or(0.0);
                    let updated_at: OffsetDateTime = row
                        .try_get("recorded_at")
                        .unwrap_or_else(|_| OffsetDateTime::now_utc());
                    if position_seconds > 0.0 || duration_seconds > 0.0 {
                        by_media.entry(media_id).or_default().episode_progress.push(
                            PlaybackResumeRecord {
                                canonical_episode_id: None,
                                position_seconds,
                                duration_seconds,
                                updated_at,
                            },
                        );
                    }
                }
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let store = lock.read().await;
                let wanted: std::collections::HashSet<Uuid> = media_ids.iter().copied().collect();
                for rec in store.watched_episodes.values() {
                    if rec.profile_id != profile_id || !wanted.contains(&rec.canonical_media_id) {
                        continue;
                    }
                    let bucket = by_media.entry(rec.canonical_media_id).or_default();
                    if rec.completed {
                        bucket.watched_episode_ids.push(rec.canonical_episode_id);
                    }
                    if rec.position_seconds > 0.0 || rec.duration_seconds > 0.0 {
                        bucket.episode_progress.push(PlaybackResumeRecord {
                            canonical_episode_id: Some(rec.canonical_episode_id),
                            position_seconds: rec.position_seconds,
                            duration_seconds: rec.duration_seconds,
                            updated_at: rec.watched_at,
                        });
                    }
                }
                for ((pid, mid), rec) in &store.playback_progress {
                    if *pid != profile_id || !wanted.contains(mid) {
                        continue;
                    }
                    if rec.position_seconds > 0.0 || rec.duration_seconds > 0.0 {
                        by_media
                            .entry(*mid)
                            .or_default()
                            .episode_progress
                            .push(rec.clone());
                    }
                }
            }
        }

        for bucket in by_media.values_mut() {
            bucket.watched_episode_ids.sort_unstable();
            bucket.watched_episode_ids.dedup();
            bucket.episode_progress.sort_by(|a, b| {
                b.updated_at
                    .cmp(&a.updated_at)
                    .then_with(|| a.canonical_episode_id.cmp(&b.canonical_episode_id))
            });
            bucket.resume = bucket.episode_progress.first().cloned();
        }
        Ok(by_media)
    }
}
