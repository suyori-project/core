//! Encrypted tracker credentials and synchronization watermarks.

use sqlx::{PgPool, Postgres, Row, Transaction};
use time::OffsetDateTime;
use uuid::Uuid;

use super::{DataStore, StoredTrackerLink, TrackerLinkInfo};

/// Serialize link changes against local writes and reconciliation. A different
/// account has its own history. Deleting the old link also cascades its queued
/// deliveries, while refreshing the same account retains pending work.
async fn edit_link(
    pool: &PgPool,
    user: Uuid,
    profile: Uuid,
    plugin: &str,
    replacement: Option<&str>,
) -> Result<Transaction<'static, Postgres>, String> {
    let mut tx = pool.begin().await.map_err(|_| "cannot edit tracker link")?;
    sqlx::query(
        "SELECT p.profile_id FROM profiles p JOIN users u ON u.user_id=p.user_id
         WHERE p.user_id=$1 AND p.profile_id=$2 AND u.active
         AND NOT EXISTS (SELECT 1 FROM profile_tracker_links l WHERE l.profile_id=p.profile_id
                         AND l.plugin_id=$3 AND l.declaratively_managed) FOR UPDATE OF p",
    )
    .bind(user)
    .bind(profile)
    .bind(plugin)
    .fetch_one(&mut *tx)
    .await
    .map_err(|_| "profile unavailable")?;
    let removed = sqlx::query(
        "DELETE FROM profile_tracker_links WHERE profile_id=$1 AND plugin_id=$2
         AND account_handle IS DISTINCT FROM $3",
    )
    .bind(profile)
    .bind(plugin)
    .bind(replacement)
    .execute(&mut *tx)
    .await
    .map_err(|_| "cannot remove tracker link")?;
    if removed.rows_affected() > 0 || replacement.is_none() {
        for query in [
            "DELETE FROM tracker_sync_snapshots WHERE profile_id=$1 AND plugin_id=$2",
            "DELETE FROM sync_conflicts WHERE profile_id=$1 AND plugin_id=$2 AND NOT resolved",
        ] {
            sqlx::query(query)
                .bind(profile)
                .bind(plugin)
                .execute(&mut *tx)
                .await
                .map_err(|_| "cannot clear previous tracker state")?;
        }
    }
    Ok(tx)
}

impl DataStore {
    /// Seed a tracker link on an in-memory test profile.
    #[cfg(test)]
    pub async fn upsert_tracker_link(&self, link: StoredTrackerLink) -> Result<(), String> {
        let Self::Memory(lock) = self else {
            return Err("test tracker fixture requires an in-memory profile".into());
        };
        let user = lock
            .read()
            .await
            .profiles
            .get(&link.profile_id)
            .ok_or("profile unavailable")?
            .user_id;
        self.upsert_owned_tracker_link(user, link).await
    }

    pub(crate) async fn upsert_owned_tracker_link(
        &self,
        user: Uuid,
        link: StoredTrackerLink,
    ) -> Result<(), String> {
        match self {
            Self::Postgres(pool) => {
                let mut tx = edit_link(
                    pool,
                    user,
                    link.profile_id,
                    &link.plugin_id,
                    Some(&link.account_handle),
                )
                .await?;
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
                .execute(&mut *tx)
                .await
                .map_err(|_| "cannot save tracker link")?;
                tx.commit()
                    .await
                    .map_err(|_| "cannot commit tracker link".into())
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let mut store = lock.write().await;
                if store
                    .profiles
                    .get(&link.profile_id)
                    .is_none_or(|p| p.user_id != user)
                {
                    return Err("profile unavailable".into());
                }
                if store
                    .tracker_links
                    .get(&(link.profile_id, link.plugin_id.clone()))
                    .is_some_and(|previous| previous.account_handle != link.account_handle)
                {
                    store.sync_snapshots.retain(|(id, plugin, _), _| {
                        *id != link.profile_id || plugin != &link.plugin_id
                    });
                    store.open_conflicts.retain(|_, c| {
                        c.profile_id != link.profile_id || c.plugin_id != link.plugin_id
                    });
                }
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
        link: &StoredTrackerLink,
        watermark: Option<String>,
        synced_at: OffsetDateTime,
    ) -> Result<(), String> {
        let profile_id = link.profile_id;
        let plugin_id = link.plugin_id.as_str();
        match self {
            Self::Postgres(pool) => {
                sqlx::query(
                    "UPDATE profile_tracker_links
                     SET last_watermark = COALESCE($3, last_watermark),
                         last_synced_at = $4,
                         updated_at = NOW()
                     WHERE profile_id = $1 AND plugin_id = $2 AND aead_nonce=$5
                     RETURNING profile_id",
                )
                .bind(profile_id)
                .bind(plugin_id)
                .bind(&watermark)
                .bind(synced_at)
                .bind(&link.aead_nonce)
                .fetch_one(pool)
                .await
                .map_err(|_| "tracker link changed")?;
                Ok(())
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let mut store = lock.write().await;
                if let Some(link) = store
                    .tracker_links
                    .get_mut(&(profile_id, plugin_id.to_owned()))
                    .filter(|current| current.aead_nonce == link.aead_nonce)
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
    pub(crate) async fn delete_tracker_link(
        &self,
        user: Uuid,
        profile_id: Uuid,
        plugin_id: &str,
    ) -> Result<(), String> {
        match self {
            Self::Postgres(pool) => edit_link(pool, user, profile_id, plugin_id, None)
                .await?
                .commit()
                .await
                .map_err(|_| "cannot commit tracker unlink".into()),
            #[cfg(test)]
            Self::Memory(lock) => {
                let mut store = lock.write().await;
                if store
                    .profiles
                    .get(&profile_id)
                    .is_none_or(|p| p.user_id != user)
                {
                    return Err("profile unavailable".into());
                }
                store
                    .open_conflicts
                    .retain(|_, c| c.profile_id != profile_id || c.plugin_id != plugin_id);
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
