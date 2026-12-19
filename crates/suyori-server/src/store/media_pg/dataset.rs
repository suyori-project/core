use super::{DataStore, rows::media_from_row};
use crate::store::library_pg::library_entry_from_row;
use sqlx::Row;
use std::collections::{BTreeMap, HashMap};
use suyori_domain::media::{CanonicalRelation, RelationType};
use suyori_domain::smart_view::InMemoryDataset;
use time::OffsetDateTime;
use uuid::Uuid;

impl DataStore {
    /// Build a profile-scoped [`InMemoryDataset`] snapshot directly from PostgreSQL
    /// for SmartView and Shelf layout evaluation.
    pub async fn load_dataset_for_profile(
        &self,
        profile_id: Uuid,
    ) -> Result<InMemoryDataset, String> {
        match self {
            Self::Postgres(pool) => {
                let media_rows = sqlx::query(
                    "SELECT canonical_id, domain, anime_format, release_status, primary_title,
                            titles_json, synopses_json, release_year, started_at, ended_at,
                            total_episodes, runtime_seconds, genres, tags, studios,
                            community_score, artwork_json, is_adult, franchise_root_id, updated_at
                     FROM canonical_media",
                )
                .fetch_all(pool)
                .await
                .map_err(|e| format!("load_dataset media failed: {e}"))?;

                let mut media_map = BTreeMap::new();
                for row in &media_rows {
                    let m = media_from_row(row)?;
                    media_map.insert(m.canonical_id, m);
                }

                let rel_rows = sqlx::query(
                    "SELECT source_id, target_id, relation_type, source_plugin_id FROM media_relations",
                )
                .fetch_all(pool)
                .await
                .map_err(|e| format!("load_dataset relations failed: {e}"))?;
                for row in rel_rows {
                    let source_id: Uuid = row.try_get("source_id").map_err(|e| e.to_string())?;
                    let target_id: Uuid = row.try_get("target_id").map_err(|e| e.to_string())?;
                    let rel_raw: String =
                        row.try_get("relation_type").map_err(|e| e.to_string())?;
                    let plugin: String =
                        row.try_get("source_plugin_id").map_err(|e| e.to_string())?;
                    if let (Some(m), Ok(rt)) =
                        (media_map.get_mut(&source_id), RelationType::parse(&rel_raw))
                    {
                        m.relations.push(CanonicalRelation {
                            target_id,
                            relation_type: rt,
                            source_plugin_id: plugin,
                        });
                    }
                }

                let lib_rows = sqlx::query(
                    "SELECT canonical_media_id, status, progress_count, rewatch_count,
                            score_normalized, started_at, completed_at, last_watched_at,
                            notes, is_private, custom_lists, updated_at
                     FROM library_entries WHERE profile_id = $1",
                )
                .bind(profile_id)
                .fetch_all(pool)
                .await
                .map_err(|e| format!("load_dataset library failed: {e}"))?;

                let mut profile_lib = HashMap::new();
                let mut last_watched = HashMap::new();
                for row in lib_rows {
                    let mid: Uuid = row
                        .try_get("canonical_media_id")
                        .map_err(|e| e.to_string())?;
                    let entry = library_entry_from_row(&row)?;
                    if let Ok(Some(lw)) =
                        row.try_get::<Option<OffsetDateTime>, _>("last_watched_at")
                    {
                        last_watched.insert((profile_id, mid), lw);
                    }
                    profile_lib.insert(mid, entry);
                }

                let mut libraries = HashMap::new();
                libraries.insert(profile_id, profile_lib);

                Ok(InMemoryDataset {
                    media: media_map,
                    libraries,
                    last_watched,
                    catalog_items: BTreeMap::new(),
                    degraded_catalogs: BTreeMap::new(),
                })
            }
            #[cfg(test)]
            Self::Memory(lock) => Ok(lock.read().await.dataset.clone()),
        }
    }
}
