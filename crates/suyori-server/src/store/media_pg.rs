//! PostgreSQL persistence (with unit-test memory mirror) for canonical media, episodes, and view projection.

mod airing;
pub(crate) use airing::{AiringKey, AiringQuery};
mod dataset;
mod library;
pub(crate) use dataset::{CatalogMembers, PresentedMedia};
mod rows;
mod sources;
mod titles;
mod write;
pub(crate) use sources::{Claim, MetadataRecord, Source};

use sqlx::Row;
use suyori_domain::media::{CanonicalEpisode, CanonicalMedia, MediaDomain};
use uuid::Uuid;

use super::DataStore;
pub(super) use rows::episode_from_row;
use rows::{load_external_ids, load_relations, media_from_row};

impl DataStore {
    /// Look up canonical media UUID by `(provider, domain, external_value)`.
    pub async fn find_media_by_external_id(
        &self,
        provider: &str,
        domain: MediaDomain,
        external_value: &str,
    ) -> Result<Option<Uuid>, String> {
        match self {
            Self::Postgres(pool) => {
                let row = sqlx::query(
                    "SELECT canonical_id FROM media_external_ids
                     WHERE provider = $1 AND domain = $2 AND external_value = $3",
                )
                .bind(provider)
                .bind(domain.as_str())
                .bind(external_value)
                .fetch_optional(pool)
                .await
                .map_err(|e| format!("find_media_by_external_id failed: {e}"))?;
                match row {
                    Some(r) => Ok(Some(r.try_get("canonical_id").map_err(|e| e.to_string())?)),
                    None => Ok(None),
                }
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let store = lock.read().await;
                Ok(store
                    .dataset
                    .media
                    .values()
                    .find(|m| {
                        m.domain == domain
                            && m.external_ids.iter().any(|e| {
                                e.provider.eq_ignore_ascii_case(provider)
                                    && e.value == external_value
                            })
                    })
                    .map(|m| m.canonical_id))
            }
        }
    }

    /// Fetch one canonical media item along with its external IDs and relations.
    pub async fn get_media(&self, canonical_id: Uuid) -> Result<Option<CanonicalMedia>, String> {
        match self {
            Self::Postgres(pool) => {
                let row = sqlx::query(
                    "SELECT canonical_id, domain, anime_format, release_status, primary_title,
                            titles_json, synopses_json, release_year, started_at, ended_at,
                            total_episodes, runtime_seconds, genres, tags, studios,
                            community_score, artwork_json, is_adult, franchise_root_id, updated_at,
                            backdrop_url, next_airing_episode, next_airing_at
                     FROM canonical_media WHERE canonical_id = $1",
                )
                .bind(canonical_id)
                .fetch_optional(pool)
                .await
                .map_err(|e| format!("get_media failed: {e}"))?;
                let Some(row) = row else {
                    return Ok(None);
                };
                let mut media = media_from_row(&row)?;
                media.external_ids = load_external_ids(pool, canonical_id).await?;
                media.relations = load_relations(pool, canonical_id).await?;
                Ok(Some(media))
            }
            #[cfg(test)]
            Self::Memory(lock) => Ok(lock.read().await.dataset.media.get(&canonical_id).cloned()),
        }
    }

    /// List canonical episodes for a media item ordered by kind and episode number.
    pub async fn list_episodes(
        &self,
        canonical_media_id: Uuid,
    ) -> Result<Vec<CanonicalEpisode>, String> {
        match self {
            Self::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT canonical_episode_id, canonical_media_id, kind, season_number,
                            episode_number, absolute_number, titles_json, aired_at, runtime_seconds,
                            still_url, is_filler, is_recap, external_ids_json
                     FROM canonical_episodes
                     WHERE canonical_media_id = $1
                     ORDER BY season_number ASC NULLS FIRST, episode_number ASC",
                )
                .bind(canonical_media_id)
                .fetch_all(pool)
                .await
                .map_err(|e| format!("list_episodes failed: {e}"))?;
                rows.iter().map(episode_from_row).collect()
            }
            #[cfg(test)]
            Self::Memory(lock) => Ok(lock
                .read()
                .await
                .dataset
                .episodes
                .get(&canonical_media_id)
                .cloned()
                .unwrap_or_default()),
        }
    }

    /// Search stored canonical media by title substring and optional domain.
    pub async fn search_media(
        &self,
        query: &str,
        domain: Option<MediaDomain>,
        limit: usize,
    ) -> Result<Vec<CanonicalMedia>, String> {
        match self {
            Self::Postgres(pool) => {
                let pattern = format!("%{}%", query.trim());
                let rows = if let Some(dom) = domain {
                    sqlx::query(
                        "SELECT canonical_id, domain, anime_format, release_status, primary_title,
                                titles_json, synopses_json, release_year, started_at, ended_at,
                                total_episodes, runtime_seconds, genres, tags, studios,
                                community_score, artwork_json, is_adult, franchise_root_id, updated_at,
                            backdrop_url, next_airing_episode, next_airing_at
                         FROM canonical_media
                         WHERE domain = $1 AND (primary_title ILIKE $2 OR titles_json::text ILIKE $2)
                         ORDER BY community_score DESC NULLS LAST, primary_title ASC
                         LIMIT $3",
                    )
                    .bind(dom.as_str())
                    .bind(&pattern)
                    .bind(i64::try_from(limit.max(1)).unwrap_or(20))
                    .fetch_all(pool)
                    .await
                    .map_err(|e| format!("search_media failed: {e}"))?
                } else {
                    sqlx::query(
                        "SELECT canonical_id, domain, anime_format, release_status, primary_title,
                                titles_json, synopses_json, release_year, started_at, ended_at,
                                total_episodes, runtime_seconds, genres, tags, studios,
                                community_score, artwork_json, is_adult, franchise_root_id, updated_at,
                            backdrop_url, next_airing_episode, next_airing_at
                         FROM canonical_media
                         WHERE primary_title ILIKE $1 OR titles_json::text ILIKE $1
                         ORDER BY community_score DESC NULLS LAST, primary_title ASC
                         LIMIT $2",
                    )
                    .bind(&pattern)
                    .bind(i64::try_from(limit.max(1)).unwrap_or(20))
                    .fetch_all(pool)
                    .await
                    .map_err(|e| format!("search_media failed: {e}"))?
                };
                let mut out = Vec::with_capacity(rows.len());
                for r in rows {
                    let mut m = media_from_row(&r)?;
                    m.external_ids = load_external_ids(pool, m.canonical_id).await?;
                    out.push(m);
                }
                Ok(out)
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let q = query.trim().to_ascii_lowercase();
                let store = lock.read().await;
                Ok(store
                    .dataset
                    .media
                    .values()
                    .filter(|m| domain.is_none_or(|d| m.domain == d))
                    .filter(|m| {
                        q.is_empty()
                            || m.primary_title.to_ascii_lowercase().contains(&q)
                            || m.titles
                                .iter()
                                .any(|t| t.value.to_ascii_lowercase().contains(&q))
                    })
                    .take(limit.max(1))
                    .cloned()
                    .collect())
            }
        }
    }
}

impl DataStore {
    /// Only real, completed episodes for the exact account being delivered.
    /// A count does not determine season or episode numbering.
    pub(crate) async fn tracker_episodes(
        &self,
        link: &super::StoredTrackerLink,
        media: Uuid,
    ) -> Result<Vec<CanonicalEpisode>, String> {
        let pool = self.pg_pool().ok_or("a persistent store is required")?;
        let rows=sqlx::query(
            "SELECT e.* FROM watched_episodes w
              JOIN canonical_episodes e USING (canonical_episode_id,canonical_media_id)
              JOIN profile_tracker_links l ON l.profile_id=w.profile_id
              JOIN profiles p ON p.profile_id=w.profile_id JOIN users u ON u.user_id=p.user_id
             WHERE w.profile_id=$1 AND l.plugin_id=$2 AND l.aead_nonce=$3 AND w.canonical_media_id=$4
               AND w.completed AND u.active AND e.season_number IS NOT NULL
             ORDER BY e.season_number,e.episode_number,e.canonical_episode_id"
        ).bind(link.profile_id).bind(&link.plugin_id).bind(&link.aead_nonce).bind(media)
            .fetch_all(pool).await.map_err(|_|"cannot read episode history")?;
        rows.iter().map(rows::episode_from_row).collect()
    }
}
