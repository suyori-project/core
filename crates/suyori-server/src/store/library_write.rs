//! One short transaction per local library mutation, including the replay
//! guard, watch position and per-tracker delivery intents. Never hold this
//! transaction across plugin calls.

use sqlx::{Postgres, Transaction};
use suyori_domain::media::CanonicalMedia;
use suyori_domain::sync::LibraryEntryState;
use time::OffsetDateTime;
use uuid::Uuid;

use super::{DataStore, WatchedEpisodeRecord, hash_token, library_pg};
use crate::state::CoreState;

#[derive(Default)]
pub(crate) struct Clears {
    pub score: bool,
    pub notes: bool,
    pub custom_lists: bool,
}

impl Clears {
    fn flags(&self) -> serde_json::Value {
        let mut flags = serde_json::json!({});
        for (key, clear) in [
            ("clear_score", self.score),
            ("clear_notes", self.notes),
            ("clear_custom_lists", self.custom_lists),
        ] {
            if clear {
                flags[key] = true.into();
            }
        }
        flags
    }
}

enum Write {
    Postgres(Transaction<'static, Postgres>),
    #[cfg(test)]
    Memory,
}

pub(crate) struct LibraryEdit<'a> {
    state: &'a CoreState,
    profile: Uuid,
    media: &'a CanonicalMedia,
    write: Write,
    pub current: Option<LibraryEntryState>,
    pub replayed: bool,
}

impl<'a> LibraryEdit<'a> {
    pub async fn begin(
        state: &'a CoreState,
        owner: Uuid,
        profile: Uuid,
        media: &'a CanonicalMedia,
        operation: &str,
        key: &str,
    ) -> Result<Self, String> {
        let key = key.trim();
        let id = (!key.is_empty()).then(|| {
            format!(
                "{operation}:{profile}:{}:{}",
                media.canonical_id,
                hex::encode(hash_token(key))
            )
        });
        let (write, current, replayed) = match &state.store {
            DataStore::Postgres(pool) => {
                let mut tx = pool
                    .begin()
                    .await
                    .map_err(|_| "cannot begin library edit")?;
                sqlx::query(
                    "SELECT p.profile_id FROM profiles p JOIN users u ON u.user_id=p.user_id
                    WHERE p.user_id=$1 AND p.profile_id=$2 AND u.active FOR UPDATE OF p",
                )
                .bind(owner)
                .bind(profile)
                .fetch_one(&mut *tx)
                .await
                .map_err(|_| "unknown profile")?;
                let replayed = if let Some(id) = id {
                    sqlx::query("INSERT INTO idempotency_keys(idempotency_key) VALUES($1) ON CONFLICT DO NOTHING")
                        .bind(id).execute(&mut *tx).await.map_err(|_| "cannot record library event")?
                        .rows_affected() == 0
                } else {
                    false
                };
                let current =
                    library_pg::get_library_entry(&mut *tx, profile, media.canonical_id).await?;
                (Write::Postgres(tx), current, replayed)
            }
            #[cfg(test)]
            DataStore::Memory(_) => {
                let current = state
                    .store
                    .get_library_entry(profile, media.canonical_id)
                    .await?;
                let replayed = !state
                    .store
                    .claim_idempotency_key(id.as_deref().unwrap_or_default())
                    .await?;
                (Write::Memory, current, replayed)
            }
        };
        Ok(Self {
            state,
            profile,
            media,
            write,
            current,
            replayed,
        })
    }

    pub async fn watched(&mut self, rec: WatchedEpisodeRecord) -> Result<(), String> {
        if rec.profile_id != self.profile
            || rec.canonical_media_id != self.media.canonical_id
            || self.replayed
        {
            return Err("invalid watch event".into());
        }
        match &mut self.write {
            Write::Postgres(tx) => library_pg::upsert_watched_episode(&mut **tx, &rec).await,
            #[cfg(test)]
            Write::Memory => self.state.store.upsert_watched_episode(rec).await,
        }
    }

    pub async fn completed_count(&mut self) -> Result<u32, String> {
        match &mut self.write {
            Write::Postgres(tx) => {
                library_pg::count_completed_episodes(
                    &mut **tx,
                    self.profile,
                    self.media.canonical_id,
                )
                .await
            }
            #[cfg(test)]
            Write::Memory => {
                self.state
                    .store
                    .count_completed_episodes(self.profile, self.media.canonical_id)
                    .await
            }
        }
    }

    /// None as the entry deletes it. None as the dispatch policy is a local-only edit.
    pub async fn save(
        self,
        entry: Option<&LibraryEntryState>,
        watched: Option<OffsetDateTime>,
        dispatch: Option<Clears>,
    ) -> Result<(), String> {
        if self.replayed {
            return Err("duplicate event".into());
        }
        let media = self.media.canonical_id;
        match self.write {
            Write::Postgres(mut tx) => {
                if let Some(entry) = entry {
                    library_pg::upsert_library_entry(&mut *tx, self.profile, media, entry, watched)
                        .await?;
                } else {
                    library_pg::delete_library_entry(&mut *tx, self.profile, media).await?;
                }
                if let Some(clears) = dispatch {
                    let queue = self.state.outbox.postgres()?;
                    for binding in &self.state.effective_config.config.library_sync.trackers {
                        if matches!(binding.sync_role.as_str(), "bidirectional" | "push_only")
                            && binding
                                .domains
                                .iter()
                                .any(|d| d == self.media.domain.as_str())
                        {
                            queue
                                .enqueue_tracker_in(
                                    &mut tx,
                                    self.profile,
                                    &binding.plugin_id,
                                    media,
                                    clears.flags(),
                                )
                                .await
                                .map_err(|_| "cannot queue tracker update")?;
                        }
                    }
                }
                tx.commit()
                    .await
                    .map_err(|_| "cannot commit library edit".to_owned())
            }
            #[cfg(test)]
            Write::Memory => {
                if let Some(entry) = entry {
                    self.state
                        .store
                        .upsert_library_entry(self.profile, media, entry.clone(), watched)
                        .await
                } else {
                    self.state
                        .store
                        .delete_library_entry(self.profile, media)
                        .await
                        .map(|_| ())
                }
            }
        }
    }
}
