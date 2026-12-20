//! PostgreSQL evaluates the full statement and returns only bounded, ordered
//! UUIDs. Materialize just the requested page, with one owner-scoped library read.
use sqlx::Row;
use std::collections::{BTreeMap, HashMap};
use suyori_domain::media::{CanonicalMedia, MediaDomain};
use suyori_domain::smart_view::{CompiledSql, SqlParam};
use suyori_domain::sync::LibraryEntryState;
use uuid::Uuid;

use super::{DataStore, rows::media_from_row};
use crate::store::{ProfileRecord, library_pg::library_entry_from_row};

/// Add the canonical references for the page in the same domain and snapshot.
pub(super) const EXTERNAL_IDS: &str = "COALESCE((SELECT jsonb_agg(jsonb_build_object(
   'domain',x.domain,'provider',x.provider,'value',x.external_value,
   'confidence',x.confidence,'source_plugin_id',x.source_plugin_id)
   ORDER BY x.provider,x.external_value)
 FROM media_external_ids x WHERE x.canonical_id=m.canonical_id AND x.domain=m.domain),
 '[]'::jsonb) AS external_ids";

pub(super) fn media_with_ids(row: &sqlx::postgres::PgRow) -> Result<CanonicalMedia, String> {
    let mut media = media_from_row(row)?;
    media.external_ids = serde_json::from_value(
        row.try_get("external_ids")
            .map_err(|_| "missing external IDs")?,
    )
    .map_err(|_| "invalid external IDs")?;
    Ok(media)
}

pub(crate) struct CatalogMembers {
    pub domain: MediaDomain,
    /// None is reserved for a local domain-wide catalog. An empty remote
    /// catalog binds an empty array and can never expand to the whole domain.
    pub ids: Option<Vec<Uuid>>,
    pub degraded: bool,
}

pub(crate) type PresentedMedia = (CanonicalMedia, Option<LibraryEntryState>);

impl DataStore {
    pub(crate) async fn select_view(
        &self,
        owner: &ProfileRecord,
        compiled: CompiledSql,
        catalogs: &BTreeMap<String, CatalogMembers>,
    ) -> Result<Vec<Uuid>, String> {
        let pool = self
            .pg_pool()
            .ok_or("SmartView execution requires PostgreSQL")?;
        if compiled.params.first() != Some(&SqlParam::Uuid(owner.profile_id)) {
            return Err("profile binding mismatch".into());
        }
        let owner_index = compiled.params.len() + 1;
        let statement = format!(
            "SELECT ARRAY(SELECT v.canonical_id FROM ({}) v)
             FROM profiles p JOIN users u ON p.user_id=u.user_id
             WHERE p.profile_id=$1 AND p.user_id=${owner_index} AND u.active",
            compiled.sql
        );
        let mut query = sqlx::query_scalar::<_, Vec<Uuid>>(&statement);
        for param in compiled.params {
            query = match param {
                SqlParam::Text(v) => query.bind(v),
                SqlParam::Int(v) => query.bind(v),
                SqlParam::Float(v) => query.bind(v),
                SqlParam::Bool(v) => query.bind(v),
                SqlParam::Uuid(v) => query.bind(v),
                SqlParam::TextArray(v) => query.bind(v),
                SqlParam::CatalogIds(id) => {
                    query.bind(catalogs.get(&id).ok_or("unknown catalog")?.ids.as_deref())
                }
                SqlParam::CatalogDomain(id) => {
                    query.bind(catalogs.get(&id).ok_or("unknown catalog")?.domain.as_str())
                }
            };
        }
        query.bind(owner.user_id).fetch_one(pool).await.map_err(|err|{
            tracing::warn!(code=?err.as_database_error().and_then(|e|e.code()),"SmartView selection failed");
            "view selection failed".to_owned()
        })
    }

    pub(crate) async fn display_media(
        &self,
        owner: &ProfileRecord,
        ids: &[Uuid],
    ) -> Result<Vec<PresentedMedia>, String> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        match self {
            Self::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT l.* FROM library_entries l JOIN profiles p USING(profile_id)
                     JOIN users u USING(user_id) WHERE l.profile_id=$1 AND p.user_id=$2 AND u.active
                     AND l.canonical_media_id=ANY($3)",
                )
                .bind(owner.profile_id)
                .bind(owner.user_id)
                .bind(ids)
                .fetch_all(pool)
                .await
                .map_err(|_| "could not load view library entries")?;
                let mut entries = HashMap::<Uuid, LibraryEntryState>::new();
                for row in rows {
                    let id = row
                        .try_get("canonical_media_id")
                        .map_err(|_| "invalid library key")?;
                    entries.insert(id, library_entry_from_row(&row)?);
                }
                let statement = format!(
                    "SELECT m.*, {EXTERNAL_IDS}
                     FROM unnest($1::uuid[]) WITH ORDINALITY AS selected(id,ord)
                     JOIN canonical_media m ON m.canonical_id=selected.id
                     WHERE EXISTS(SELECT 1 FROM profiles p JOIN users u USING(user_id)
                         WHERE p.profile_id=$2 AND p.user_id=$3 AND u.active)
                     ORDER BY selected.ord"
                );
                let rows = sqlx::query(&statement)
                    .bind(ids)
                    .bind(owner.profile_id)
                    .bind(owner.user_id)
                    .fetch_all(pool)
                    .await
                    .map_err(|_| "could not load view titles")?;
                rows.into_iter()
                    .map(|row| {
                        let media = media_with_ids(&row)?;
                        let entry = entries.remove(&media.canonical_id);
                        Ok((media, entry))
                    })
                    .collect()
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let data = lock.read().await;
                if data
                    .profiles
                    .get(&owner.profile_id)
                    .is_none_or(|p| p.user_id != owner.user_id)
                {
                    return Err("wrong profile".into());
                }
                let library = data.dataset.libraries.get(&owner.profile_id);
                Ok(ids
                    .iter()
                    .filter_map(|id| {
                        Some((
                            data.dataset.media.get(id)?.clone(),
                            library.and_then(|l| l.get(id)).cloned(),
                        ))
                    })
                    .collect())
            }
        }
    }
}
