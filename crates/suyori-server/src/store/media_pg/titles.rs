//! Store all providers' episode observations in one transaction. Lock only
//! after network requests finish and merge against the latest canonical rows.
use super::{DataStore, episode_from_row};
use sqlx::{Row, types::Json};
use suyori_domain::media::{
    CanonicalEpisode, CanonicalMedia,
    episodes::{EpisodeOrigins, merge_episodes},
};

impl DataStore {
    pub(crate) async fn cache_episode_metadata(
        &self,
        media: &CanonicalMedia,
        order: &[String],
        batches: Vec<(String, Vec<CanonicalEpisode>)>,
    ) -> Result<Vec<CanonicalEpisode>, String> {
        let id = media.canonical_id;
        match self {
            Self::Postgres(pool) => {
                let mut tx = pool
                    .begin()
                    .await
                    .map_err(|_| "cannot start episode merge")?;
                sqlx::query("SELECT canonical_id FROM canonical_media WHERE canonical_id=$1 AND domain=$2 FOR UPDATE")
                    .bind(id).bind(media.domain.as_str()).fetch_one(&mut *tx).await.map_err(|_|"unknown episode owner")?;
                let rows = sqlx::query(
                    "SELECT * FROM canonical_episodes WHERE canonical_media_id=$1 FOR UPDATE",
                )
                .bind(id)
                .fetch_all(&mut *tx)
                .await
                .map_err(|_| "cannot read current episodes")?;
                let mut episodes = Vec::with_capacity(rows.len());
                let mut origins = EpisodeOrigins::new();
                for row in rows {
                    let ep = episode_from_row(&row)?;
                    let mut fields = row
                        .try_get::<Json<std::collections::BTreeMap<String, String>>, _>(
                            "field_sources",
                        )
                        .map_err(|_| "invalid episode origins")?
                        .0;
                    if fields.is_empty()
                        && let Some(source) = row
                            .try_get::<Option<String>, _>("metadata_plugin_id")
                            .map_err(|_| "invalid episode source")?
                    {
                        fields.insert("titles".into(), source.clone());
                        if ep.runtime_seconds.is_some() {
                            fields.insert("runtime".into(), source.clone());
                        }
                        if ep.aired_at.is_some() {
                            fields.insert("aired_at".into(), source);
                        }
                    }
                    origins.insert(ep.canonical_episode_id, fields);
                    episodes.push(ep);
                }
                merge_episodes(
                    media.domain,
                    id,
                    &mut episodes,
                    &mut origins,
                    order,
                    batches,
                );
                let records=episodes.iter().map(|ep|{
                    let fields=origins.get(&ep.canonical_episode_id);
                    serde_json::json!({
                        "id":ep.canonical_episode_id,"kind":ep.kind.as_str(),"season":ep.season_number,
                        "number":ep.episode_number,"absolute":ep.absolute_number,"titles":ep.titles,
                        "runtime":ep.runtime_seconds,"air":ep.aired_at.map(|t|t.unix_timestamp()),
                        "micros":ep.aired_at.map(|t|t.microsecond()),"still":ep.still_url,
                        "filler":ep.is_filler,"recap":ep.is_recap,"ids":ep.external_ids,
                        "source":fields.and_then(|f|f.get("titles")),"origins":fields
                    })
                }).collect::<Vec<_>>();
                sqlx::query(
                    "INSERT INTO canonical_episodes AS existing
                    (canonical_episode_id,canonical_media_id,kind,season_number,episode_number,
                     absolute_number,titles_json,runtime_seconds,aired_at,still_url,is_filler,
                     is_recap,external_ids_json,metadata_plugin_id,field_sources)
                     SELECT id,$1,kind,season,number,absolute,titles,runtime,
                            to_timestamp(air)+micros*INTERVAL '1 microsecond',
                            still,filler,recap,ids,source,origins
                     FROM jsonb_to_recordset($2) AS incoming(
                         id uuid, kind text, season int, number int, absolute int,
                         titles jsonb, runtime int, air bigint, micros int, still text,
                         filler boolean, recap boolean, ids jsonb, source text, origins jsonb)
                     ON CONFLICT (canonical_episode_id) DO UPDATE SET
                         titles_json=EXCLUDED.titles_json,metadata_plugin_id=EXCLUDED.metadata_plugin_id,
                         runtime_seconds=EXCLUDED.runtime_seconds,aired_at=EXCLUDED.aired_at,
                         still_url=EXCLUDED.still_url,is_filler=EXCLUDED.is_filler,is_recap=EXCLUDED.is_recap,
                         external_ids_json=EXCLUDED.external_ids_json,field_sources=EXCLUDED.field_sources
                     WHERE existing.canonical_media_id=$1 AND existing.kind=EXCLUDED.kind
                       AND existing.episode_number=EXCLUDED.episode_number
                       AND existing.season_number IS NOT DISTINCT FROM EXCLUDED.season_number
                       AND existing IS DISTINCT FROM EXCLUDED"
                ).bind(id).bind(Json(records)).execute(&mut *tx).await.map_err(|_|"cannot save episode merge")?;
                // Use the same ownership projection as a later read, including
                // when a competing title won a provider ID in another replica.
                let episodes = sqlx::query(
                    "SELECT * FROM mapped_episodes WHERE canonical_media_id=$1
                     ORDER BY season_number NULLS FIRST, episode_number, kind, canonical_episode_id",
                )
                .bind(id)
                .fetch_all(&mut *tx)
                .await
                .map_err(|_| "cannot read merged episode mappings")?
                .iter()
                .map(episode_from_row)
                .collect::<Result<Vec<_>, _>>()?;
                tx.commit()
                    .await
                    .map_err(|_| "cannot commit episode merge")?;
                Ok(episodes)
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let mut data = lock.write().await;
                let mut episodes = data.dataset.episodes.remove(&id).unwrap_or_default();
                merge_episodes(
                    media.domain,
                    id,
                    &mut episodes,
                    &mut data.episode_fields,
                    order,
                    batches,
                );
                data.dataset.episodes.insert(id, episodes.clone());
                Ok(episodes)
            }
        }
    }
}
