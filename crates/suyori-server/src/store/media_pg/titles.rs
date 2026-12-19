//! Persist provider titles without replacing existing episode IDs or watch history.

use sqlx::types::Json;
use suyori_domain::media::CanonicalEpisode;
use uuid::Uuid;

use super::DataStore;

impl DataStore {
    pub(crate) async fn cache_episode_titles(
        &self,
        media_id: Uuid,
        episodes: &[CanonicalEpisode],
    ) -> Result<(), String> {
        match self {
            Self::Postgres(pool) => {
                let rows = episodes
                    .iter()
                    .map(|ep| {
                        serde_json::json!({
                            "id": ep.canonical_episode_id, "kind": ep.kind.as_str(),
                            "season": ep.season_number, "number": ep.episode_number,
                            "absolute": ep.absolute_number, "titles": ep.titles,
                            "aired_at": ep.aired_at.map(|time| time.unix_timestamp()),
                            "runtime": ep.runtime_seconds
                        })
                    })
                    .collect::<Vec<_>>();
                sqlx::query(
                    "INSERT INTO canonical_episodes AS existing
                     (canonical_episode_id, canonical_media_id, kind, season_number,
                      episode_number, absolute_number, titles_json, aired_at, runtime_seconds)
                     SELECT id, $1, kind, season, number, absolute, titles, to_timestamp(aired_at), runtime
                     FROM jsonb_to_recordset($2) AS updates(
                       id uuid, kind text, season int, number int, absolute int,
                       titles jsonb, aired_at double precision, runtime int)
                     ON CONFLICT (canonical_episode_id) DO UPDATE SET titles_json=EXCLUDED.titles_json
                     WHERE existing.canonical_media_id=$1 AND existing.kind=EXCLUDED.kind
                       AND existing.episode_number=EXCLUDED.episode_number
                       AND existing.season_number IS NOT DISTINCT FROM EXCLUDED.season_number
                       AND existing.titles_json='[]'::jsonb",
                )
                .bind(media_id)
                .bind(Json(rows))
                .execute(pool)
                .await
                .map_err(|_| "episode title cache write failed".to_string())?;
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let mut data = lock.write().await;
                let current = data.episodes_by_media.entry(media_id).or_default();
                for ep in episodes {
                    if let Some(existing) = current
                        .iter_mut()
                        .find(|item| item.canonical_episode_id == ep.canonical_episode_id)
                    {
                        if existing.titles.is_empty() {
                            existing.titles.clone_from(&ep.titles);
                        }
                    } else {
                        current.push(ep.clone());
                    }
                }
            }
        }
        Ok(())
    }
}
