//! Serialize competing ingestions by the sorted set of external IDs.
//! No SQL transaction or lock is held while calling a provider.

use super::{DataStore, MetadataRecord, sources};
use sqlx::PgConnection;
use suyori_domain::media::{CanonicalEpisode, CanonicalMedia};
use uuid::Uuid;

impl DataStore {
    /// Persist one canonical record without transferring another title's identifiers.
    pub async fn upsert_canonical_media(
        &self,
        media: CanonicalMedia,
        episodes: Vec<CanonicalEpisode>,
    ) -> Result<(), String> {
        let id = media.canonical_id;
        let actual = self.persist_media(media, episodes, None).await?;
        if id != actual {
            return Err("canonical identifier already assigned".into());
        }
        Ok(())
    }

    /// Return the actual owner of the provider IDs, including when a second
    /// replica won a concurrent insert after this replica's initial lookup.
    pub(crate) async fn persist_media(
        &self,
        media: CanonicalMedia,
        episodes: Vec<CanonicalEpisode>,
        record: Option<MetadataRecord>,
    ) -> Result<Uuid, String> {
        media.validate().map_err(|_| "invalid canonical domain")?;
        let id = media.canonical_id;
        if episodes.iter().any(|ep| ep.canonical_media_id != id) {
            return Err("episode owner mismatch".into());
        }
        match self {
            Self::Postgres(pool) => {
                let mut tx = pool
                    .begin()
                    .await
                    .map_err(|_| "cannot begin metadata update")?;
                if let Some(winner) = other_owner(&mut tx, &media, record.as_ref()).await? {
                    tx.rollback()
                        .await
                        .map_err(|_| "cannot release identifier locks")?;
                    return Ok(winner);
                }
                save(&mut tx, &media, episodes).await?;
                if let Some(record) = record {
                    sources::store_sources(&mut tx, id, &record).await?;
                }
                sources::resolve_claims(&mut tx, id).await?;
                tx.commit().await.map_err(|_| "cannot commit metadata")?;
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let mut store = lock.write().await;
                if let Some(winner) = store.dataset.media.values().find(|other| {
                    other.domain == media.domain
                        && other.canonical_id != id
                        && other.external_ids.iter().any(|a| {
                            media.external_ids.iter().any(|b| {
                                a.provider.eq_ignore_ascii_case(&b.provider) && a.value == b.value
                            })
                        })
                }) {
                    return Ok(winner.canonical_id);
                }
                store.dataset.media.insert(id, media);
                if !episodes.is_empty() {
                    store.dataset.episodes.insert(id, episodes);
                }
                if let Some(record) = record {
                    store.metadata.insert(id, record);
                }
            }
        }
        Ok(id)
    }
}

async fn other_owner(
    conn: &mut PgConnection,
    media: &CanonicalMedia,
    record: Option<&MetadataRecord>,
) -> Result<Option<Uuid>, String> {
    let mut providers = Vec::new();
    let mut values = Vec::new();
    for ext in &media.external_ids {
        providers.push(ext.provider.as_str());
        values.push(ext.value.as_str());
    }
    // Include pending targets so two replicas inserting reciprocal relations
    // cannot both finish before the other title has become visible.
    let mut keys = providers
        .iter()
        .zip(&values)
        .map(|(p, v)| format!("{}:{p}:{v}", media.domain.as_str()))
        .collect::<Vec<_>>();
    if let Some(record) = record {
        for edge in record.sources.iter().flat_map(|s| &s.claims) {
            keys.push(format!(
                "{}:{}:{}",
                media.domain.as_str(),
                edge.target.provider,
                edge.target.value
            ));
        }
    }
    sqlx::query(
        "SELECT pg_advisory_xact_lock(k)
         FROM (SELECT DISTINCT hashtextextended(alias, 18333) AS k FROM unnest($1::text[]) alias ORDER BY k) locks")
        .bind(keys).execute(&mut *conn).await.map_err(|_|"cannot acquire identifier locks")?;
    let owners=sqlx::query_scalar::<_,Uuid>(
        "SELECT DISTINCT x.canonical_id FROM unnest($1::text[], $2::text[]) AS ids(provider,value)
            JOIN media_external_ids x ON x.provider=ids.provider AND x.external_value=ids.value AND x.domain=$3
         UNION SELECT canonical_id FROM canonical_media WHERE canonical_id=$4")
        .bind(providers).bind(values).bind(media.domain.as_str()).bind(media.canonical_id)
        .fetch_all(conn).await.map_err(|_|"cannot verify identifier ownership")?;
    match owners.as_slice() {
        [] => Ok(None),
        [owner] => Ok((*owner != media.canonical_id).then_some(*owner)),
        _ => Err("ambiguous canonical identifiers".into()),
    }
}

async fn save(
    conn: &mut PgConnection,
    media: &CanonicalMedia,
    episodes: Vec<CanonicalEpisode>,
) -> Result<(), String> {
    let titles_json = serde_json::to_value(&media.titles).map_err(|e| e.to_string())?;
    let synopses_json = serde_json::to_value(&media.synopses).map_err(|e| e.to_string())?;
    let artwork_json = serde_json::to_value(&media.artwork).map_err(|e| e.to_string())?;

    let result = sqlx::query(
        "INSERT INTO canonical_media (
            canonical_id, domain, anime_format, release_status, primary_title,
            titles_json, synopses_json, release_year, started_at, ended_at,
            total_episodes, runtime_seconds, genres, tags, studios,
            community_score, artwork_json, is_adult, franchise_root_id, updated_at,
            backdrop_url,next_airing_episode,next_airing_at
         ) VALUES (
            $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23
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
               backdrop_url = COALESCE(EXCLUDED.backdrop_url,canonical_media.backdrop_url),
               next_airing_episode=EXCLUDED.next_airing_episode,
               next_airing_at=EXCLUDED.next_airing_at,
               is_adult = EXCLUDED.is_adult,
               franchise_root_id = COALESCE(EXCLUDED.franchise_root_id, canonical_media.franchise_root_id),
               updated_at = NOW()
            WHERE canonical_media.domain=EXCLUDED.domain",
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
    .bind(&media.backdrop_url)
    .bind(media.next_airing_episode.and_then(|n|i32::try_from(n).ok()))
    .bind(media.next_airing_at)
    .execute(&mut *conn)
    .await
    .map_err(|e| format!("upsert_canonical_media failed: {e}"))?;

    if result.rows_affected() != 1 {
        return Err("canonical domain mismatch".into());
    }
    for ext in &media.external_ids {
        sqlx::query(
            "INSERT INTO media_external_ids (
                canonical_id, provider, domain, external_value, confidence, source_plugin_id
             ) VALUES ($1, $2, $3, $4, $5, $6)
             ON CONFLICT (provider, domain, external_value) DO UPDATE
               SET confidence = EXCLUDED.confidence,
                   source_plugin_id = EXCLUDED.source_plugin_id,
                   updated_at = NOW()
           WHERE media_external_ids.canonical_id=EXCLUDED.canonical_id",
        )
        .bind(media.canonical_id)
        .bind(&ext.provider)
        .bind(ext.domain.as_str())
        .bind(&ext.value)
        .bind(ext.confidence)
        .bind(&ext.source_plugin_id)
        .execute(&mut *conn)
        .await
        .map_err(|_| "cannot persist media_external_ids")?;
    }

    for rel in &media.relations {
        sqlx::query(
            "INSERT INTO media_relations (source_id, target_id, relation_type, source_plugin_id)
             SELECT $1, $2, $3, $4 WHERE EXISTS (SELECT 1 FROM canonical_media WHERE canonical_id=$2 AND domain=$5 AND canonical_id<>$1)
             ON CONFLICT (source_id, target_id, relation_type) DO NOTHING",
        )
        .bind(media.canonical_id)
        .bind(rel.target_id)
        .bind(rel.relation_type.as_str())
        .bind(&rel.source_plugin_id)
        .bind(media.domain.as_str())
        .execute(&mut *conn)
        .await.map_err(|_|"cannot persist canonical relation")?;
    }

    for ep in episodes {
        let ep_titles = serde_json::to_value(&ep.titles).map_err(|e| e.to_string())?;
        sqlx::query(
            "INSERT INTO canonical_episodes (
                canonical_episode_id, canonical_media_id, kind, season_number,
                episode_number, absolute_number, titles_json, aired_at, runtime_seconds,
                still_url,is_filler,is_recap,external_ids_json
             ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
             ON CONFLICT (canonical_episode_id) DO UPDATE
               SET season_number = EXCLUDED.season_number,
                   episode_number = EXCLUDED.episode_number,
                   absolute_number = EXCLUDED.absolute_number,
                   titles_json = CASE WHEN EXCLUDED.titles_json = '[]'::jsonb
                     THEN canonical_episodes.titles_json ELSE EXCLUDED.titles_json END,
                   aired_at = COALESCE(EXCLUDED.aired_at, canonical_episodes.aired_at),
                   still_url=COALESCE(EXCLUDED.still_url,canonical_episodes.still_url),
                   is_filler=COALESCE(EXCLUDED.is_filler,canonical_episodes.is_filler),
                   is_recap=COALESCE(EXCLUDED.is_recap,canonical_episodes.is_recap),
                   external_ids_json=CASE WHEN EXCLUDED.external_ids_json='[]'::jsonb
                      THEN canonical_episodes.external_ids_json ELSE EXCLUDED.external_ids_json END,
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
        .bind(ep.still_url).bind(ep.is_filler).bind(ep.is_recap)
        .bind(sqlx::types::Json(ep.external_ids))
        .execute(&mut *conn)
        .await
        .map_err(|_|"cannot persist canonical_episodes")?;
    }

    Ok(())
}
