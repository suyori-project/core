//! PostgreSQL persistence (with unit-test memory mirror) for user profiles and encrypted tracker links.

use sqlx::Row;
use time::OffsetDateTime;
use uuid::Uuid;

use super::{DataStore, PlaybackPrefsJson, ProfileRecord, StoredTrackerLink, TrackerLinkInfo};

impl DataStore {
    /// List strictly the profiles owned by `user_id` (multi-user isolation).
    pub async fn list_profiles_for_user(
        &self,
        user_id: Uuid,
    ) -> Result<Vec<ProfileRecord>, String> {
        match self {
            Self::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT p.profile_id, p.user_id, p.name, p.is_default, p.playback_prefs_json, u.roles
                     FROM profiles p
                     JOIN users u ON u.user_id = p.user_id
                     WHERE p.user_id = $1
                     ORDER BY p.is_default DESC, p.created_at ASC",
                )
                .bind(user_id)
                .fetch_all(pool)
                .await
                .map_err(|e| format!("list_profiles_for_user failed: {e}"))?;
                let mut out = Vec::with_capacity(rows.len());
                for row in rows {
                    let mut rec = profile_from_row(&row)?;
                    rec.tracker_links = self.list_tracker_link_infos(rec.profile_id).await?;
                    out.push(rec);
                }
                Ok(out)
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let store = lock.read().await;
                Ok(store
                    .profiles
                    .values()
                    .filter(|p| p.user_id == user_id)
                    .cloned()
                    .collect())
            }
        }
    }

    /// Fetch a profile only within the authenticated user’s account.
    pub async fn get_owned_profile(
        &self,
        profile_id: Uuid,
        user_id: Uuid,
    ) -> Result<Option<ProfileRecord>, String> {
        match self {
            Self::Postgres(pool) => {
                let row = sqlx::query(
                    "SELECT p.profile_id, p.user_id, p.name, p.is_default, p.playback_prefs_json, u.roles
                     FROM profiles p
                     JOIN users u ON u.user_id = p.user_id
                     WHERE p.profile_id = $1 AND p.user_id = $2",
                )
                .bind(profile_id)
                .bind(user_id)
                .fetch_optional(pool)
                .await
                .map_err(|e| format!("get_profile failed: {e}"))?;
                match row {
                    Some(r) => {
                        let mut rec = profile_from_row(&r)?;
                        rec.tracker_links = self.list_tracker_link_infos(rec.profile_id).await?;
                        Ok(Some(rec))
                    }
                    None => Ok(None),
                }
            }
            #[cfg(test)]
            Self::Memory(lock) => Ok(lock
                .read()
                .await
                .profiles
                .get(&profile_id)
                .filter(|p| p.user_id == user_id)
                .cloned()),
        }
    }

    /// Create or update a profile owned by `profile.user_id`.
    pub async fn upsert_profile(&self, profile: ProfileRecord) -> Result<ProfileRecord, String> {
        let prefs = PlaybackPrefsJson {
            preferred_audio_languages: profile.preferred_audio_languages.clone(),
            preferred_subtitle_languages: profile.preferred_subtitle_languages.clone(),
            auto_skip_intro: profile.auto_skip_intro,
            auto_skip_outro: profile.auto_skip_outro,
            prefer_original_audio: profile.prefer_original_audio,
        };
        let prefs_val = serde_json::to_value(&prefs).map_err(|e| e.to_string())?;
        match self {
            Self::Postgres(pool) => {
                sqlx::query(
                    "INSERT INTO profiles (profile_id, user_id, name, is_default, playback_prefs_json)
                     VALUES ($1, $2, $3, $4, $5)
                     ON CONFLICT (profile_id) DO UPDATE
                       SET name = EXCLUDED.name,
                           is_default = EXCLUDED.is_default,
                           playback_prefs_json = EXCLUDED.playback_prefs_json,
                           updated_at = NOW() WHERE profiles.user_id = EXCLUDED.user_id",
                )
                .bind(profile.profile_id)
                .bind(profile.user_id)
                .bind(&profile.name)
                .bind(profile.is_default)
                .bind(prefs_val)
                .execute(pool)
                .await
                .map_err(|e| format!("upsert_profile failed: {e}"))?;
                self.get_owned_profile(profile.profile_id, profile.user_id)
                    .await?
                    .ok_or_else(|| "profile vanished after upsert".into())
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                lock.write()
                    .await
                    .profiles
                    .insert(profile.profile_id, profile.clone());
                Ok(profile)
            }
        }
    }

    /// Persist an AEAD-encrypted external tracker OAuth link for `(profile_id, plugin_id)`.
    pub async fn upsert_tracker_link(&self, link: StoredTrackerLink) -> Result<(), String> {
        match self {
            Self::Postgres(pool) => {
                sqlx::query(
                    "INSERT INTO profile_tracker_links (
                        profile_id, plugin_id, account_handle, encrypted_tokens_aead,
                        aead_nonce, declaratively_managed, last_watermark, last_synced_at
                     ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                     ON CONFLICT (profile_id, plugin_id) DO UPDATE
                       SET account_handle = EXCLUDED.account_handle,
                           encrypted_tokens_aead = EXCLUDED.encrypted_tokens_aead,
                           aead_nonce = EXCLUDED.aead_nonce,
                           declaratively_managed = EXCLUDED.declaratively_managed,
                           last_watermark = COALESCE(EXCLUDED.last_watermark, profile_tracker_links.last_watermark),
                           last_synced_at = COALESCE(EXCLUDED.last_synced_at, profile_tracker_links.last_synced_at),
                           updated_at = NOW()",
                )
                .bind(link.profile_id)
                .bind(&link.plugin_id)
                .bind(&link.account_handle)
                .bind(&link.encrypted_tokens_aead)
                .bind(&link.aead_nonce)
                .bind(link.declaratively_managed)
                .bind(&link.last_watermark)
                .bind(link.last_synced_at)
                .execute(pool)
                .await
                .map_err(|e| format!("upsert_tracker_link failed: {e}"))?;
                Ok(())
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let mut store = lock.write().await;
                let info = TrackerLinkInfo {
                    plugin_id: link.plugin_id.clone(),
                    account_handle: link.account_handle.clone(),
                    declaratively_managed: link.declaratively_managed,
                    last_synced_at: link.last_synced_at,
                };
                if let Some(p) = store.profiles.get_mut(&link.profile_id) {
                    p.tracker_links.retain(|l| l.plugin_id != link.plugin_id);
                    p.tracker_links.push(info);
                }
                store
                    .tracker_links
                    .insert((link.profile_id, link.plugin_id.clone()), link);
                Ok(())
            }
        }
    }

    /// Update sync watermark and `last_synced_at` after a successful tracker sync.
    pub async fn update_tracker_sync_cursor(
        &self,
        profile_id: Uuid,
        plugin_id: &str,
        watermark: Option<String>,
        synced_at: OffsetDateTime,
    ) -> Result<(), String> {
        match self {
            Self::Postgres(pool) => {
                sqlx::query(
                    "UPDATE profile_tracker_links
                     SET last_watermark = COALESCE($3, last_watermark),
                         last_synced_at = $4,
                         updated_at = NOW()
                     WHERE profile_id = $1 AND plugin_id = $2",
                )
                .bind(profile_id)
                .bind(plugin_id)
                .bind(&watermark)
                .bind(synced_at)
                .execute(pool)
                .await
                .map_err(|e| format!("update_tracker_sync_cursor failed: {e}"))?;
                Ok(())
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let mut store = lock.write().await;
                if let Some(link) = store
                    .tracker_links
                    .get_mut(&(profile_id, plugin_id.to_owned()))
                {
                    if watermark.is_some() {
                        link.last_watermark = watermark;
                    }
                    link.last_synced_at = Some(synced_at);
                }
                if let Some(p) = store.profiles.get_mut(&profile_id)
                    && let Some(info) = p
                        .tracker_links
                        .iter_mut()
                        .find(|l| l.plugin_id == plugin_id)
                {
                    info.last_synced_at = Some(synced_at);
                }
                Ok(())
            }
        }
    }

    /// Fetch full encrypted tracker link records for a profile.
    pub async fn list_stored_tracker_links(
        &self,
        profile_id: Uuid,
    ) -> Result<Vec<StoredTrackerLink>, String> {
        match self {
            Self::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT profile_id, plugin_id, account_handle, encrypted_tokens_aead,
                            aead_nonce, declaratively_managed, last_watermark, last_synced_at
                     FROM profile_tracker_links WHERE profile_id = $1 ORDER BY plugin_id ASC",
                )
                .bind(profile_id)
                .fetch_all(pool)
                .await
                .map_err(|e| format!("list_stored_tracker_links failed: {e}"))?;
                rows.iter().map(tracker_link_from_row).collect()
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let store = lock.read().await;
                Ok(store
                    .tracker_links
                    .iter()
                    .filter(|((pid, _), _)| *pid == profile_id)
                    .map(|(_, v)| v.clone())
                    .collect())
            }
        }
    }

    /// Fetch non-secret tracker link summaries for a profile.
    pub async fn list_tracker_link_infos(
        &self,
        profile_id: Uuid,
    ) -> Result<Vec<TrackerLinkInfo>, String> {
        Ok(self
            .list_stored_tracker_links(profile_id)
            .await?
            .into_iter()
            .map(|l| TrackerLinkInfo {
                plugin_id: l.plugin_id,
                account_handle: l.account_handle,
                declaratively_managed: l.declaratively_managed,
                last_synced_at: l.last_synced_at,
            })
            .collect())
    }

    /// Remove a tracker link (and its sync snapshots) for `(profile_id, plugin_id)`.
    pub async fn delete_tracker_link(
        &self,
        profile_id: Uuid,
        plugin_id: &str,
    ) -> Result<(), String> {
        match self {
            Self::Postgres(pool) => {
                sqlx::query(
                    "DELETE FROM profile_tracker_links WHERE profile_id = $1 AND plugin_id = $2",
                )
                .bind(profile_id)
                .bind(plugin_id)
                .execute(pool)
                .await
                .map_err(|e| format!("delete_tracker_link failed: {e}"))?;
                sqlx::query(
                    "DELETE FROM tracker_sync_snapshots WHERE profile_id = $1 AND plugin_id = $2",
                )
                .bind(profile_id)
                .bind(plugin_id)
                .execute(pool)
                .await
                .map_err(|e| format!("delete_tracker_snapshots failed: {e}"))?;
                Ok(())
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let mut store = lock.write().await;
                store
                    .tracker_links
                    .remove(&(profile_id, plugin_id.to_owned()));
                if let Some(p) = store.profiles.get_mut(&profile_id) {
                    p.tracker_links.retain(|l| l.plugin_id != plugin_id);
                }
                store
                    .sync_snapshots
                    .retain(|(pid, plug, _), _| !(*pid == profile_id && plug == plugin_id));
                Ok(())
            }
        }
    }

    /// Latest successful sync timestamp for a given library plugin across all profiles (for `OpsService`).
    pub async fn latest_sync_time_for_plugin(
        &self,
        plugin_id: &str,
    ) -> Result<Option<OffsetDateTime>, String> {
        match self {
            Self::Postgres(pool) => {
                let row = sqlx::query(
                    "SELECT MAX(last_synced_at) AS latest FROM profile_tracker_links WHERE plugin_id = $1",
                )
                .bind(plugin_id)
                .fetch_one(pool)
                .await
                .map_err(|e| format!("latest_sync_time_for_plugin failed: {e}"))?;
                row.try_get("latest").map_err(|e| e.to_string())
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let store = lock.read().await;
                Ok(store
                    .tracker_links
                    .values()
                    .filter(|l| l.plugin_id == plugin_id)
                    .filter_map(|l| l.last_synced_at)
                    .max())
            }
        }
    }
}

fn profile_from_row(row: &sqlx::postgres::PgRow) -> Result<ProfileRecord, String> {
    let prefs_val: serde_json::Value = row
        .try_get("playback_prefs_json")
        .unwrap_or_else(|_| serde_json::json!({}));
    let prefs: PlaybackPrefsJson = serde_json::from_value(prefs_val).unwrap_or_default();
    let roles_vec: Vec<String> = row.try_get("roles").unwrap_or_default();
    Ok(ProfileRecord {
        profile_id: row.try_get("profile_id").map_err(|e| e.to_string())?,
        user_id: row.try_get("user_id").map_err(|e| e.to_string())?,
        name: row.try_get("name").map_err(|e| e.to_string())?,
        is_default: row.try_get("is_default").map_err(|e| e.to_string())?,
        roles: roles_vec.into_iter().collect(),
        preferred_audio_languages: prefs.preferred_audio_languages,
        preferred_subtitle_languages: prefs.preferred_subtitle_languages,
        auto_skip_intro: prefs.auto_skip_intro,
        auto_skip_outro: prefs.auto_skip_outro,
        prefer_original_audio: prefs.prefer_original_audio,
        tracker_links: Vec::new(),
    })
}

fn tracker_link_from_row(row: &sqlx::postgres::PgRow) -> Result<StoredTrackerLink, String> {
    Ok(StoredTrackerLink {
        profile_id: row.try_get("profile_id").map_err(|e| e.to_string())?,
        plugin_id: row.try_get("plugin_id").map_err(|e| e.to_string())?,
        account_handle: row.try_get("account_handle").map_err(|e| e.to_string())?,
        encrypted_tokens_aead: row
            .try_get("encrypted_tokens_aead")
            .map_err(|e| e.to_string())?,
        aead_nonce: row.try_get("aead_nonce").map_err(|e| e.to_string())?,
        declaratively_managed: row
            .try_get("declaratively_managed")
            .map_err(|e| e.to_string())?,
        last_watermark: row.try_get("last_watermark").map_err(|e| e.to_string())?,
        last_synced_at: row.try_get("last_synced_at").map_err(|e| e.to_string())?,
    })
}
