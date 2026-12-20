//! PostgreSQL persistence (with unit-test memory mirror) for canonical media, episodes, and view projection.

mod dataset;
pub(crate) use dataset::{CatalogMembers, PresentedMedia};
mod rows;
mod titles;

use sqlx::Row;
use suyori_domain::media::{CanonicalEpisode, CanonicalMedia, MediaDomain};
use uuid::Uuid;

use super::DataStore;
use rows::{episode_from_row, load_external_ids, load_relations, media_from_row};

impl DataStore {
    /// Upsert canonical media, external IDs, relations, and episodes cleanly into PostgreSQL.
    pub async fn upsert_canonical_media(
        &self,
        media: CanonicalMedia,
        episodes: Vec<CanonicalEpisode>,
    ) -> Result<(), String> {
        match self {
            Self::Postgres(pool) => {
                let titles_json = serde_json::to_value(&media.titles).map_err(|e| e.to_string())?;
                let synopses_json =
                    serde_json::to_value(&media.synopses).map_err(|e| e.to_string())?;
                let artwork_json =
                    serde_json::to_value(&media.artwork).map_err(|e| e.to_string())?;

                sqlx::query(
                    "INSERT INTO canonical_media (
                        canonical_id, domain, anime_format, release_status, primary_title,
                        titles_json, synopses_json, release_year, started_at, ended_at,
                        total_episodes, runtime_seconds, genres, tags, studios,
                        community_score, artwork_json, is_adult, franchise_root_id, updated_at
                     ) VALUES (
                        $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20
                     )
                     ON CONFLICT (canonical_id) DO UPDATE
                       SET anime_format = COALESCE(EXCLUDED.anime_format, canonical_media.anime_format),
                           release_status = EXCLUDED.release_status,
                           primary_title = EXCLUDED.primary_title,
                           titles_json = EXCLUDED.titles_json,
                           synopses_json = EXCLUDED.synopses_json,
                           release_year = COALESCE(EXCLUDED.release_year, canonical_media.release_year),
                           started_at = COALESCE(EXCLUDED.started_at, canonical_media.started_at),
                           ended_at = COALESCE(EXCLUDED.ended_at, canonical_media.ended_at),
                           total_episodes = COALESCE(EXCLUDED.total_episodes, canonical_media.total_episodes),
                           runtime_seconds = COALESCE(EXCLUDED.runtime_seconds, canonical_media.runtime_seconds),
                           genres = EXCLUDED.genres,
                           tags = EXCLUDED.tags,
                           studios = EXCLUDED.studios,
                           community_score = COALESCE(EXCLUDED.community_score, canonical_media.community_score),
                           artwork_json = EXCLUDED.artwork_json,
                           is_adult = EXCLUDED.is_adult,
                           franchise_root_id = COALESCE(EXCLUDED.franchise_root_id, canonical_media.franchise_root_id),
                           updated_at = NOW()",
                )
                .bind(media.canonical_id)
                .bind(media.domain.as_str())
                .bind(media.anime_format.map(|f| f.as_str()))
                .bind(media.release_status.as_str())
                .bind(&media.primary_title)
                .bind(titles_json)
                .bind(synopses_json)
                .bind(media.release_year.map(|v| v as i32))
                .bind(media.started_at)
                .bind(media.ended_at)
                .bind(media.total_episodes.map(|v| v as i32))
                .bind(media.runtime_seconds.map(|v| v as i32))
                .bind(&media.genres)
                .bind(&media.tags)
                .bind(&media.studios)
                .bind(media.community_score)
                .bind(artwork_json)
                .bind(media.is_adult)
                .bind(media.franchise_root_id)
                .bind(media.updated_at)
                .execute(pool)
                .await
                .map_err(|e| format!("upsert_canonical_media failed: {e}"))?;

                for ext in &media.external_ids {
                    sqlx::query(
                        "INSERT INTO media_external_ids (
                            canonical_id, provider, domain, external_value, confidence, source_plugin_id
                         ) VALUES ($1, $2, $3, $4, $5, $6)
                         ON CONFLICT (provider, domain, external_value) DO UPDATE
                           SET canonical_id = EXCLUDED.canonical_id,
                               confidence = EXCLUDED.confidence,
                               source_plugin_id = EXCLUDED.source_plugin_id,
                               updated_at = NOW()",
                    )
                    .bind(media.canonical_id)
                    .bind(&ext.provider)
                    .bind(ext.domain.as_str())
                    .bind(&ext.value)
                    .bind(ext.confidence)
                    .bind(&ext.source_plugin_id)
                    .execute(pool)
                    .await
                    .map_err(|e| format!("upsert media_external_ids failed: {e}"))?;
                }

                for rel in &media.relations {
                    let _ = sqlx::query(
                        "INSERT INTO media_relations (source_id, target_id, relation_type, source_plugin_id)
                         VALUES ($1, $2, $3, $4)
                         ON CONFLICT (source_id, target_id, relation_type) DO NOTHING",
                    )
                    .bind(media.canonical_id)
                    .bind(rel.target_id)
                    .bind(rel.relation_type.as_str())
                    .bind(&rel.source_plugin_id)
                    .execute(pool)
                    .await;
                }

                for ep in episodes {
                    let ep_titles = serde_json::to_value(&ep.titles).map_err(|e| e.to_string())?;
                    sqlx::query(
                        "INSERT INTO canonical_episodes (
                            canonical_episode_id, canonical_media_id, kind, season_number,
                            episode_number, absolute_number, titles_json, aired_at, runtime_seconds
                         ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
                         ON CONFLICT (canonical_episode_id) DO UPDATE
                           SET season_number = EXCLUDED.season_number,
                               episode_number = EXCLUDED.episode_number,
                               absolute_number = EXCLUDED.absolute_number,
                               titles_json = CASE WHEN EXCLUDED.titles_json = '[]'::jsonb
                                 THEN canonical_episodes.titles_json ELSE EXCLUDED.titles_json END,
                               aired_at = COALESCE(EXCLUDED.aired_at, canonical_episodes.aired_at),
                               runtime_seconds = COALESCE(EXCLUDED.runtime_seconds, canonical_episodes.runtime_seconds)
                             WHERE canonical_episodes.canonical_media_id = EXCLUDED.canonical_media_id",
                    )
                    .bind(ep.canonical_episode_id)
                    .bind(media.canonical_id)
                    .bind(ep.kind.as_str())
                    .bind(ep.season_number.map(|v| v as i32))
                    .bind(ep.episode_number as i32)
                    .bind(ep.absolute_number.map(|v| v as i32))
                    .bind(ep_titles)
                    .bind(ep.aired_at)
                    .bind(ep.runtime_seconds.map(|v| v as i32))
                    .execute(pool)
                    .await
                    .map_err(|e| format!("upsert canonical_episodes failed: {e}"))?;
                }
                Ok(())
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let id = media.canonical_id;
                let mut store = lock.write().await;
                store.dataset.media.insert(id, media);
                if !episodes.is_empty() {
                    store.episodes_by_media.insert(id, episodes);
                }
                Ok(())
            }
        }
    }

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
                            community_score, artwork_json, is_adult, franchise_root_id, updated_at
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
                            episode_number, absolute_number, titles_json, aired_at, runtime_seconds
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
                .episodes_by_media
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
                                community_score, artwork_json, is_adult, franchise_root_id, updated_at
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
                                community_score, artwork_json, is_adult, franchise_root_id, updated_at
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
