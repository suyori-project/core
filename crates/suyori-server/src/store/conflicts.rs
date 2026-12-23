//! Owner-scoped conflict inbox and atomic resolution. Serialize with normal
//! edits, reconciliation and account replacement by locking the profile first.
use sqlx::Row;
use time::OffsetDateTime;
use uuid::Uuid;

use super::{
    DataStore, OpenSyncConflict, ProfileRecord, SyncSnapshotRecord, library_pg,
    library_write::Clears, sync_pg,
};
use crate::state::CoreState;
use suyori_domain::media::{CanonicalMedia, MediaDomain};
use suyori_domain::sync::{ConflictPolicy, LibraryEntryState, resolve_field};

impl DataStore {
    pub(crate) async fn owned_conflicts(
        &self,
        owner: &ProfileRecord,
        offset: u32,
        size: u32,
    ) -> Result<Vec<(OpenSyncConflict, MediaDomain)>, String> {
        let pool = self.pg_pool().ok_or("a persistent store is required")?;
        let rows=sqlx::query(
            "SELECT c.*, m.domain FROM sync_conflicts c JOIN canonical_media m ON m.canonical_id=c.canonical_media_id
               JOIN profiles p ON p.profile_id=c.profile_id JOIN users u ON u.user_id=p.user_id
             WHERE c.profile_id=$1 AND p.user_id=$2 AND u.active AND NOT c.resolved
             ORDER BY c.detected_at DESC,c.conflict_id DESC LIMIT $3 OFFSET $4"
        ).bind(owner.profile_id).bind(owner.user_id).bind(i64::from(size)).bind(i64::from(offset))
            .fetch_all(pool).await.map_err(|_|"cannot read conflicts")?;
        rows.iter()
            .map(|r| {
                let domain = MediaDomain::parse(r.try_get("domain").map_err(|_| "invalid domain")?)
                    .map_err(|_| "invalid domain")?;
                Ok((sync_pg::conflict_from_row(r)?, domain))
            })
            .collect()
    }
}

impl CoreState {
    pub(crate) async fn resolve_conflict(
        &self,
        owner: &ProfileRecord,
        id: Uuid,
        choice: ConflictPolicy,
    ) -> Result<Option<(CanonicalMedia, Option<LibraryEntryState>)>, String> {
        let profile = owner.profile_id;
        let pool = self
            .store
            .pg_pool()
            .ok_or("a persistent store is required")?;
        // Load shared metadata before acquiring a database transaction. A
        // second pool connection may not be available once we hold a lock.
        let Some(media_id) = sqlx::query_scalar::<_,Uuid>(
            "SELECT c.canonical_media_id FROM sync_conflicts c
               JOIN profiles p ON p.profile_id=c.profile_id JOIN users u ON u.user_id=p.user_id
             WHERE c.conflict_id=$1 AND c.profile_id=$2 AND p.user_id=$3 AND u.active AND NOT c.resolved"
        ).bind(id).bind(profile).bind(owner.user_id).fetch_optional(pool).await.map_err(|_|"conflict unavailable")?
        else {return Ok(None)};
        let media = self
            .store
            .get_media(media_id)
            .await?
            .ok_or("media unavailable")?;
        let mut tx = pool.begin().await.map_err(|_| "cannot begin resolution")?;
        sqlx::query(
            "SELECT 1 FROM profiles p JOIN users u USING(user_id)
            WHERE p.profile_id=$1 AND p.user_id=$2 AND u.active FOR UPDATE OF p",
        )
        .bind(profile)
        .bind(owner.user_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(|_| "profile unavailable")?;
        let Some(row) = sqlx::query(
            "SELECT * FROM sync_conflicts WHERE conflict_id=$1 AND profile_id=$2
                AND canonical_media_id=$3 AND NOT resolved FOR UPDATE",
        )
        .bind(id)
        .bind(profile)
        .bind(media_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|_| "conflict unavailable")?
        else {
            return Ok(None);
        };
        let record = sync_pg::conflict_from_row(&row)?;
        let restored = row
            .try_get::<Option<serde_json::Value>, _>("remote_entry_json")
            .map_err(|_| "missing tracker entry")?
            .map(serde_json::from_value)
            .transpose()
            .map_err(|_| "invalid tracker entry")?;
        let current = library_pg::get_library_entry(&mut *tx, profile, media_id).await?;
        let now = OffsetDateTime::now_utc();
        let resolved = resolve_field(
            current.clone(),
            &record.field_name,
            &record.remote_value,
            restored,
            choice,
            now,
        )?;
        if let Some(entry) = &resolved {
            library_pg::upsert_library_entry(&mut *tx, profile, media_id, entry, None).await?;
        } else {
            library_pg::delete_library_entry(&mut *tx, profile, media_id).await?;
        }
        sqlx::query(
            "UPDATE sync_conflicts SET resolved=TRUE,resolved_at=NOW(),
             remote_entry_json=NULL WHERE profile_id=$1 AND conflict_id=$2",
        )
        .bind(profile)
        .bind(id)
        .execute(&mut *tx)
        .await
        .map_err(|_| "cannot resolve conflict")?;

        let mut clears = Clears::between(current.as_ref(), resolved.as_ref());
        if let Some(entry) = &resolved {
            // Keeping an already-empty local field is also an explicit clear.
            match record.field_name.as_str() {
                "score_normalized" => clears.score |= entry.score_normalized.is_none(),
                "notes" => clears.notes |= entry.notes.is_empty(),
                "custom_lists" => clears.custom_lists |= entry.custom_lists.is_empty(),
                "started_at" => clears.started_at |= entry.started_at.is_none(),
                "completed_at" => clears.completed_at |= entry.completed_at.is_none(),
                _ => {}
            }
        }
        // Delivery remains paused while any sibling field awaits the owner's
        // decision. Every resolution contributes its explicit clears.
        self.queue_library_changes(&mut tx, profile, &media, clears, Some(&record.plugin_id))
            .await?;
        if self
            .effective_config
            .config
            .library_sync
            .trackers
            .iter()
            .any(|b| b.plugin_id == record.plugin_id && b.sync_role == "pull_only")
        {
            if let Some(state) = resolved.clone() {
                sync_pg::upsert_sync_snapshot(
                    &mut *tx,
                    &SyncSnapshotRecord {
                        profile_id: profile,
                        plugin_id: record.plugin_id,
                        canonical_media_id: media_id,
                        remote_entry_id: String::new(),
                        state,
                        synced_at: now,
                    },
                )
                .await?;
            } else {
                sync_pg::delete_sync_snapshot(&mut *tx, profile, &record.plugin_id, media_id)
                    .await?;
            }
        }
        tx.commit().await.map_err(|_| "cannot commit resolution")?;
        Ok(Some((media, resolved)))
    }
}
