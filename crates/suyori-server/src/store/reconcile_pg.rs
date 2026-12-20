//! Commit optimistic tracker merges and outbound acknowledgements. A local
//! edit made while the tracker was being queried always wins the race.

use suyori_domain::media::CanonicalEpisode;
use suyori_domain::sync::LibraryEntryState;
mod watches;
use suyori_infra::OutboxItem;
use suyori_infra::postgres::DeliveryResult;
use time::OffsetDateTime;
use uuid::Uuid;

use super::library_write::Clears;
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
    Queue(Clears),
    Review(Option<Box<LibraryEntryState>>),
}

pub(crate) struct Reconciliation<'a> {
    pub media: Uuid,
    pub watched: Vec<CanonicalEpisode>,
    pub expected: Option<&'a LibraryEntryState>,
    pub local: LocalChange,
    pub baseline: Baseline,
    pub review: bool,
    pub conflicts: Vec<OpenSyncConflict>,
}

pub(crate) enum Applied {
    Superseded,
    Changed(Option<Box<LibraryEntryState>>),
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
                    Baseline::Review(_) => {}
                    Baseline::Queue(_) => return Err("durable delivery requires PostgreSQL".into()),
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
        // Freeze the disputed title until its owner decides. A scheduled
        // rescan must not advance its baseline, duplicate or erase the inbox.
        let frozen = sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM sync_conflicts WHERE profile_id=$1
             AND canonical_media_id=$2 AND NOT resolved AND plugin_id=$3)",
        )
        .bind(profile)
        .bind(media)
        .bind(plugin)
        .fetch_one(&mut *tx)
        .await
        .map_err(|_| "inbox unavailable")?;
        let pending=sqlx::query_scalar::<_,bool>(
            "SELECT COALESCE(payload_json->'reviewed'='true'::jsonb,FALSE) FROM infra_outbox
             WHERE profile_id=$1 AND plugin_id=$2 AND canonical_media_id=$3 AND completed_at IS NULL FOR UPDATE"
        ).bind(profile).bind(plugin).bind(media).fetch_optional(&mut *tx).await.map_err(|_|"outbox unavailable")?;
        if frozen || pending.is_some_and(|approved| approved || !change.review) {
            return Ok(Applied::Superseded);
        }
        let latest = library_pg::get_library_entry(&mut *tx, profile, media).await?;
        if latest.as_ref() != change.expected {
            return Ok(Applied::Changed(latest.map(Box::new)));
        }
        if pending.is_some() && !matches!(change.baseline, Baseline::Queue(_)) {
            // The review either converged without a push or suspended it
            // in the inbox. No prior claim may bypass the decision.
            sqlx::query("UPDATE infra_outbox SET completed_at=NOW(), locked_until=NULL, claim_id=NULL
                 WHERE profile_id=$1 AND plugin_id=$2 AND canonical_media_id=$3 AND completed_at IS NULL")
                .bind(profile).bind(plugin).bind(media).execute(&mut *tx).await.map_err(|_|"cannot retire pending review")?;
        }
        if !change.conflicts.is_empty() {
            use crate::runtime::notices::{Notice, targets};
            Notice::Conflict.enqueue(&mut tx, &targets(self)).await?;
        }
        for conflict in change.conflicts {
            sync_pg::insert_sync_conflict(&mut *tx, &conflict).await?;
            if let Baseline::Review(Some(restored)) = &change.baseline {
                sqlx::query("UPDATE sync_conflicts SET remote_entry_json=$2 WHERE conflict_id=$1")
                    .bind(conflict.conflict_id)
                    .bind(serde_json::to_value(restored).map_err(|_| "cannot encode tracker edit")?)
                    .execute(&mut *tx)
                    .await
                    .map_err(|_| "cannot preserve tracker edit")?;
            }
        }
        match change.local {
            LocalChange::Keep => {}
            LocalChange::Remove => {
                library_pg::delete_library_entry(&mut *tx, profile, media).await?;
            }
            LocalChange::Save(entry) => {
                library_pg::upsert_library_entry(&mut *tx, profile, media, &entry, None).await?;
                watches::merge(&mut tx, profile, media, &change.watched, entry.updated_at).await?;
            }
        }
        let mut result = Applied::Saved;
        match change.baseline {
            Baseline::Save(snap) => sync_pg::upsert_sync_snapshot(&mut *tx, &snap).await?,
            Baseline::Remove => {
                sync_pg::delete_sync_snapshot(&mut *tx, profile, plugin, media).await?
            }
            Baseline::Review(_) => {}
            Baseline::Queue(clears) => {
                let mut flags = clears.flags();
                if change.review {
                    flags["reviewed"] = true.into();
                }
                let id = self
                    .outbox
                    .postgres()?
                    .enqueue_tracker_in(&mut tx, profile, plugin, media, flags)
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

impl DataStore {
    // Include locally deleted titles which won't occur in either full list.
    pub(crate) async fn review_targets(
        &self,
        link: &StoredTrackerLink,
        domain: suyori_domain::media::MediaDomain,
    ) -> Result<Vec<Uuid>, String> {
        let pool = self.pg_pool().ok_or("a persistent store is required")?;
        sqlx::query_scalar(
            "SELECT o.canonical_media_id FROM infra_outbox o JOIN canonical_media m ON o.canonical_media_id=m.canonical_id
              JOIN profile_tracker_links l ON l.profile_id=o.profile_id AND l.plugin_id=o.plugin_id
             WHERE o.profile_id=$1 AND o.plugin_id=$2 AND l.aead_nonce=$3 AND m.domain=$4 AND o.completed_at IS NULL"
        ).bind(link.profile_id).bind(&link.plugin_id).bind(&link.aead_nonce).bind(domain.as_str())
            .fetch_all(pool).await.map_err(|_|"review targets unavailable".into())
    }
}
