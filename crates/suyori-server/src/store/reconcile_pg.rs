//! Commit optimistic tracker merges and outbound acknowledgements. A local
//! edit made while the tracker was being queried always wins the race.

use suyori_domain::sync::LibraryEntryState;
use suyori_infra::OutboxItem;
use suyori_infra::postgres::DeliveryResult;
use time::OffsetDateTime;
use uuid::Uuid;

use super::{
    DataStore, OpenSyncConflict, StoredTrackerLink, SyncSnapshotRecord, library_pg, sync_pg,
};
use crate::state::CoreState;

pub(crate) enum LocalChange {
    Keep,
    Save(LibraryEntryState),
    Remove,
}

pub(crate) enum Baseline {
    Save(Box<SyncSnapshotRecord>),
    Remove,
    Queue,
}

pub(crate) struct Reconciliation<'a> {
    pub media: Uuid,
    pub expected: Option<&'a LibraryEntryState>,
    pub local: LocalChange,
    pub baseline: Baseline,
    pub conflicts: Vec<OpenSyncConflict>,
}

pub(crate) enum Applied {
    Superseded,
    Saved,
    Queued(Uuid),
}

impl CoreState {
    pub(crate) async fn reconcile(
        &self,
        link: &StoredTrackerLink,
        change: Reconciliation<'_>,
    ) -> Result<Applied, String> {
        let profile = link.profile_id;
        let plugin = &link.plugin_id;
        let media = change.media;
        let mut tx = match &self.store {
            DataStore::Postgres(pool) => {
                pool.begin().await.map_err(|_| "sync transaction failed")?
            }
            #[cfg(test)]
            DataStore::Memory(_) => {
                for conflict in change.conflicts {
                    self.store.insert_sync_conflict(conflict).await?;
                }
                match change.local {
                    LocalChange::Keep => {}
                    LocalChange::Remove => {
                        self.store.delete_library_entry(profile, media).await?;
                    }
                    LocalChange::Save(entry) => {
                        self.store
                            .upsert_library_entry(profile, media, entry.clone(), None)
                            .await?
                    }
                }
                match change.baseline {
                    Baseline::Save(snap) => self.store.upsert_sync_snapshot(*snap).await?,
                    Baseline::Remove => {
                        self.store
                            .delete_sync_snapshot(profile, plugin, media)
                            .await?
                    }
                    Baseline::Queue => return Err("durable delivery requires PostgreSQL".into()),
                }
                return Ok(Applied::Saved);
            }
        };
        sqlx::query(
            "SELECT p.profile_id FROM profiles p JOIN users u ON u.user_id=p.user_id
            JOIN profile_tracker_links l ON l.profile_id=p.profile_id
            WHERE p.profile_id=$1 AND l.plugin_id=$2 AND l.aead_nonce=$3 AND u.active
            FOR UPDATE OF p,l",
        )
        .bind(profile)
        .bind(plugin)
        .bind(&link.aead_nonce)
        .fetch_one(&mut *tx)
        .await
        .map_err(|_| "tracker link changed")?;
        let pending = sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(
            SELECT 1 FROM infra_outbox WHERE profile_id=$1 AND plugin_id=$2
            AND canonical_media_id=$3 AND completed_at IS NULL)",
        )
        .bind(profile)
        .bind(plugin)
        .bind(media)
        .fetch_one(&mut *tx)
        .await
        .map_err(|_| "outbox unavailable")?;
        if pending
            || library_pg::get_library_entry(&mut *tx, profile, media)
                .await?
                .as_ref()
                != change.expected
        {
            return Ok(Applied::Superseded);
        }
        for conflict in change.conflicts {
            sync_pg::insert_sync_conflict(&mut *tx, &conflict).await?;
        }
        match change.local {
            LocalChange::Keep => {}
            LocalChange::Remove => {
                library_pg::delete_library_entry(&mut *tx, profile, media).await?;
            }
            LocalChange::Save(entry) => {
                library_pg::upsert_library_entry(&mut *tx, profile, media, &entry, None).await?
            }
        }
        let mut result = Applied::Saved;
        match change.baseline {
            Baseline::Save(snap) => sync_pg::upsert_sync_snapshot(&mut *tx, &snap).await?,
            Baseline::Remove => {
                sync_pg::delete_sync_snapshot(&mut *tx, profile, plugin, media).await?
            }
            Baseline::Queue => {
                let id = self
                    .outbox
                    .postgres()?
                    .enqueue_tracker_in(&mut tx, profile, plugin, media, serde_json::json!({}))
                    .await
                    .map_err(|_| "outbox unavailable")?
                    .ok_or("missing tracker link")?;
                result = Applied::Queued(id);
            }
        }
        tx.commit()
            .await
            .map_err(|_| "cannot commit tracker changes")?;
        Ok(result)
    }

    pub(crate) async fn confirm_delivery(
        &self,
        item: &OutboxItem,
        link: &StoredTrackerLink,
        media: Uuid,
        current: Option<LibraryEntryState>,
        remote_entry_id: String,
    ) -> Result<bool, String> {
        let profile = link.profile_id;
        let plugin = &link.plugin_id;
        let pool = self.store.pg_pool().ok_or("missing PostgreSQL")?;
        let mut tx = pool
            .begin()
            .await
            .map_err(|_| "cannot confirm tracker change")?;
        // Lock the link before the outbox row, matching reconcile and unlink.
        sqlx::query(
            "SELECT profile_id FROM profile_tracker_links WHERE profile_id=$1
            AND plugin_id=$2 AND aead_nonce=$3 FOR UPDATE",
        )
        .bind(profile)
        .bind(plugin)
        .bind(&link.aead_nonce)
        .fetch_one(&mut *tx)
        .await
        .map_err(|_| "tracker link changed")?;
        let confirmed = self
            .outbox
            .postgres()?
            .settle_tracker_in(&mut tx, item, DeliveryResult::Delivered)
            .await
            .map_err(|_| "outbox unavailable")?;
        if confirmed {
            if let Some(state) = current {
                sync_pg::upsert_sync_snapshot(
                    &mut *tx,
                    &SyncSnapshotRecord {
                        profile_id: profile,
                        plugin_id: plugin.clone(),
                        canonical_media_id: media,
                        remote_entry_id,
                        state,
                        synced_at: OffsetDateTime::now_utc(),
                    },
                )
                .await?;
            } else {
                sync_pg::delete_sync_snapshot(&mut *tx, profile, plugin, media).await?;
            }
            sqlx::query(
                "UPDATE profile_tracker_links SET last_synced_at=NOW(),updated_at=NOW()
                WHERE profile_id=$1 AND plugin_id=$2",
            )
            .bind(profile)
            .bind(plugin)
            .execute(&mut *tx)
            .await
            .map_err(|_| "cannot update sync time")?;
        }
        tx.commit()
            .await
            .map_err(|_| "cannot commit tracker delivery")?;
        Ok(confirmed)
    }
}
