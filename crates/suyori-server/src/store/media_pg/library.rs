//! A bounded page, total and canonical details from one owner-scoped snapshot.
use super::DataStore;
use super::dataset::{EXTERNAL_IDS, media_with_ids};
use crate::store::{ProfileRecord, library_pg::entry_from_row};
use sqlx::Row;
use suyori_domain::media::{CanonicalMedia, MediaDomain};
use suyori_domain::sync::{LibraryEntryState, WatchStatus};
use uuid::Uuid;

type LibraryRow = (CanonicalMedia, LibraryEntryState);

impl DataStore {
    pub(crate) async fn owned_library_page(
        &self,
        owner: &ProfileRecord,
        domain: Option<MediaDomain>,
        statuses: &[WatchStatus],
        offset: u32,
        size: u32,
    ) -> Result<(Vec<LibraryRow>, u64), String> {
        match self {
            Self::Postgres(pool) => {
                // Only keys are needed to count and sort. Resolve large metadata
                // and aggregate provider references for at most one page.
                let query = format!(
                    "WITH eligible AS (
                        SELECT l.canonical_media_id, l.updated_at, l.profile_id
                        FROM library_entries l JOIN profiles p USING(profile_id)
                        JOIN users u USING(user_id)
                        JOIN canonical_media m ON m.canonical_id=l.canonical_media_id
                        WHERE p.profile_id=$1 AND p.user_id=$2 AND u.active
                          AND ($3::text IS NULL OR m.domain=$3)
                          AND (cardinality($4::text[])=0 OR l.status=ANY($4))
                    ), page AS (
                        SELECT * FROM eligible
                        ORDER BY updated_at DESC, canonical_media_id
                        LIMIT $5 OFFSET $6
                    )
                    SELECT totals.n, m.*, {EXTERNAL_IDS},
                           l.status, l.progress_count, l.rewatch_count, l.score_normalized,
                           l.started_at AS entry_started_at, l.completed_at, l.notes,
                           l.is_private, l.custom_lists, l.updated_at AS entry_updated_at
                    FROM (SELECT count(*) AS n FROM eligible) totals
                    LEFT JOIN page ON true
                    LEFT JOIN library_entries l USING(profile_id, canonical_media_id)
                    LEFT JOIN canonical_media m ON m.canonical_id=page.canonical_media_id
                    ORDER BY page.updated_at DESC, page.canonical_media_id"
                );
                let statuses: Vec<_> = statuses.iter().map(|s| s.as_str()).collect();
                let rows = sqlx::query(&query)
                    .bind(owner.profile_id)
                    .bind(owner.user_id)
                    .bind(domain.map(|d| d.as_str()))
                    .bind(statuses)
                    .bind(i64::from(size))
                    .bind(i64::from(offset))
                    .fetch_all(pool)
                    .await
                    .map_err(|_| "library query failed")?;
                let mut total = 0;
                let mut out = Vec::with_capacity(rows.len());
                for row in rows {
                    total = row
                        .try_get::<i64, _>("n")
                        .map_err(|_| "invalid library count")? as u64;
                    // The outer join preserves the total for an empty page.
                    if row
                        .try_get::<Option<Uuid>, _>("canonical_id")
                        .map_err(|_| "invalid library key")?
                        .is_some()
                    {
                        out.push((
                            media_with_ids(&row)?,
                            entry_from_row(&row, "entry_started_at", "entry_updated_at")?,
                        ));
                    }
                }
                Ok((out, total))
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                if lock
                    .read()
                    .await
                    .profiles
                    .get(&owner.profile_id)
                    .is_none_or(|p| p.user_id != owner.user_id)
                {
                    return Err("wrong profile".into());
                }
                let mut entries = self
                    .list_library_entries(owner.profile_id, domain, statuses)
                    .await?;
                entries.sort_by_key(|(m, e)| (std::cmp::Reverse(e.updated_at), m.canonical_id));
                let total = entries.len() as u64;
                Ok((
                    entries
                        .into_iter()
                        .skip(offset as usize)
                        .take(size as usize)
                        .collect(),
                    total,
                ))
            }
        }
    }
}
