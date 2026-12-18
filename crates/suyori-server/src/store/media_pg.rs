//! PostgreSQL persistence (with unit-test memory mirror) for canonical media, episodes, and dataset loading.

use std::collections::{BTreeMap, HashMap};

use sqlx::Row;
use suyori_domain::media::{
    AnimeFormat, Artwork, CanonicalEpisode, CanonicalMedia, CanonicalRelation, EpisodeKind,
    ExternalId, LocalizedText, MediaDomain, RelationType, ReleaseStatus,
};
use suyori_domain::smart_view::InMemoryDataset;
use time::OffsetDateTime;
use uuid::Uuid;

use super::DataStore;
use super::library_pg::library_entry_from_row;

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
                               titles_json = EXCLUDED.titles_json,
                               aired_at = COALESCE(EXCLUDED.aired_at, canonical_episodes.aired_at),
                               runtime_seconds = COALESCE(EXCLUDED.runtime_seconds, canonical_episodes.runtime_seconds)",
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
            Self::Memory(lock) => Ok(lock.read().await.dataset.clone()),
        }
    }
}

async fn load_external_ids(
    pool: &sqlx::PgPool,
    canonical_id: Uuid,
) -> Result<Vec<ExternalId>, String> {
    let rows = sqlx::query(
        "SELECT provider, domain, external_value, confidence, source_plugin_id
         FROM media_external_ids WHERE canonical_id = $1",
    )
    .bind(canonical_id)
    .fetch_all(pool)
    .await
    .map_err(|e| format!("load_external_ids failed: {e}"))?;
    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        let dom_raw: String = r.try_get("domain").map_err(|e| e.to_string())?;
        let domain = MediaDomain::parse(&dom_raw).unwrap_or(MediaDomain::Anime);
        out.push(ExternalId {
            provider: r.try_get("provider").map_err(|e| e.to_string())?,
            domain,
            value: r.try_get("external_value").map_err(|e| e.to_string())?,
            confidence: r.try_get("confidence").unwrap_or(1.0),
            source_plugin_id: r.try_get("source_plugin_id").map_err(|e| e.to_string())?,
        });
    }
    Ok(out)
}

async fn load_relations(
    pool: &sqlx::PgPool,
    canonical_id: Uuid,
) -> Result<Vec<CanonicalRelation>, String> {
    let rows = sqlx::query(
        "SELECT target_id, relation_type, source_plugin_id
         FROM media_relations WHERE source_id = $1",
    )
    .bind(canonical_id)
    .fetch_all(pool)
    .await
    .map_err(|e| format!("load_relations failed: {e}"))?;
    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        let rt_raw: String = r.try_get("relation_type").map_err(|e| e.to_string())?;
        if let Ok(relation_type) = RelationType::parse(&rt_raw) {
            out.push(CanonicalRelation {
                target_id: r.try_get("target_id").map_err(|e| e.to_string())?,
                relation_type,
                source_plugin_id: r.try_get("source_plugin_id").map_err(|e| e.to_string())?,
            });
        }
    }
    Ok(out)
}

fn media_from_row(row: &sqlx::postgres::PgRow) -> Result<CanonicalMedia, String> {
    let dom_raw: String = row.try_get("domain").map_err(|e| e.to_string())?;
    let domain = MediaDomain::parse(&dom_raw).unwrap_or(MediaDomain::Anime);
    let fmt_raw: Option<String> = row.try_get("anime_format").unwrap_or(None);
    let anime_format = fmt_raw.as_deref().and_then(|s| match s {
        "tv" => Some(AnimeFormat::Tv),
        "movie" => Some(AnimeFormat::Movie),
        "ova" => Some(AnimeFormat::Ova),
        "ona" => Some(AnimeFormat::Ona),
        "special" => Some(AnimeFormat::Special),
        "music" => Some(AnimeFormat::Music),
        _ => None,
    });
    let rel_raw: String = row.try_get("release_status").unwrap_or_default();
    let release_status = match rel_raw.as_str() {
        "finished" => ReleaseStatus::Finished,
        "releasing" => ReleaseStatus::Releasing,
        "not_yet_released" => ReleaseStatus::NotYetReleased,
        "cancelled" => ReleaseStatus::Cancelled,
        "hiatus" => ReleaseStatus::Hiatus,
        _ => ReleaseStatus::Unknown,
    };
    let titles_val: serde_json::Value = row
        .try_get("titles_json")
        .unwrap_or_else(|_| serde_json::json!([]));
    let synopses_val: serde_json::Value = row
        .try_get("synopses_json")
        .unwrap_or_else(|_| serde_json::json!([]));
    let artwork_val: serde_json::Value = row
        .try_get("artwork_json")
        .unwrap_or_else(|_| serde_json::json!([]));
    let titles: Vec<LocalizedText> = serde_json::from_value(titles_val).unwrap_or_default();
    let synopses: Vec<LocalizedText> = serde_json::from_value(synopses_val).unwrap_or_default();
    let artwork: Vec<Artwork> = serde_json::from_value(artwork_val).unwrap_or_default();
    let release_year: Option<i32> = row.try_get("release_year").unwrap_or(None);
    let total_ep: Option<i32> = row.try_get("total_episodes").unwrap_or(None);
    let runtime: Option<i32> = row.try_get("runtime_seconds").unwrap_or(None);

    Ok(CanonicalMedia {
        canonical_id: row.try_get("canonical_id").map_err(|e| e.to_string())?,
        domain,
        anime_format,
        release_status,
        primary_title: row.try_get("primary_title").map_err(|e| e.to_string())?,
        titles,
        synopses,
        release_year: release_year.and_then(|v| u32::try_from(v).ok()),
        started_at: row.try_get("started_at").unwrap_or(None),
        ended_at: row.try_get("ended_at").unwrap_or(None),
        total_episodes: total_ep.and_then(|v| u32::try_from(v).ok()),
        runtime_seconds: runtime.and_then(|v| u32::try_from(v).ok()),
        genres: row.try_get("genres").unwrap_or_default(),
        tags: row.try_get("tags").unwrap_or_default(),
        studios: row.try_get("studios").unwrap_or_default(),
        community_score: row.try_get("community_score").unwrap_or(None),
        artwork,
        is_adult: row.try_get("is_adult").unwrap_or(false),
        franchise_root_id: row.try_get("franchise_root_id").unwrap_or(None),
        external_ids: Vec::new(),
        relations: Vec::new(),
        updated_at: row
            .try_get("updated_at")
            .unwrap_or_else(|_| OffsetDateTime::now_utc()),
    })
}

fn episode_from_row(row: &sqlx::postgres::PgRow) -> Result<CanonicalEpisode, String> {
    let kind_raw: String = row.try_get("kind").unwrap_or_default();
    let kind = match kind_raw.as_str() {
        "special" => EpisodeKind::Special,
        "credit" => EpisodeKind::Credit,
        "trailer" => EpisodeKind::Trailer,
        "parody" => EpisodeKind::Parody,
        "other" => EpisodeKind::Other,
        _ => EpisodeKind::Regular,
    };
    let titles_val: serde_json::Value = row
        .try_get("titles_json")
        .unwrap_or_else(|_| serde_json::json!([]));
    let titles: Vec<LocalizedText> = serde_json::from_value(titles_val).unwrap_or_default();
    let season: Option<i32> = row.try_get("season_number").unwrap_or(None);
    let ep_num: i32 = row.try_get("episode_number").unwrap_or(1);
    let abs_num: Option<i32> = row.try_get("absolute_number").unwrap_or(None);
    let runtime: Option<i32> = row.try_get("runtime_seconds").unwrap_or(None);

    Ok(CanonicalEpisode {
        canonical_episode_id: row
            .try_get("canonical_episode_id")
            .map_err(|e| e.to_string())?,
        canonical_media_id: row
            .try_get("canonical_media_id")
            .map_err(|e| e.to_string())?,
        kind,
        season_number: season.and_then(|v| u32::try_from(v).ok()),
        episode_number: ep_num.max(0) as u32,
        absolute_number: abs_num.and_then(|v| u32::try_from(v).ok()),
        titles,
        aired_at: row.try_get("aired_at").unwrap_or(None),
        runtime_seconds: runtime.and_then(|v| u32::try_from(v).ok()),
    })
}
