//! Preserve confirmed tracker episode references in the same transaction as
//! the winning library edit. Never derive coordinates from an aggregate count.
use sqlx::{PgConnection, types::Json};
use suyori_domain::media::CanonicalEpisode;
use time::OffsetDateTime;
use uuid::Uuid;

pub(super) async fn merge(
    conn: &mut PgConnection,
    profile: Uuid,
    media: Uuid,
    watched: &[CanonicalEpisode],
    updated: OffsetDateTime,
) -> Result<(), String> {
    if watched.is_empty() {
        return Ok(());
    }
    let rows = watched
        .iter()
        .map(|ep| {
            serde_json::json!({
                "id":ep.canonical_episode_id,"kind":ep.kind.as_str(),"season":ep.season_number,
                "number":ep.episode_number,"abs":ep.absolute_number
            })
        })
        .collect::<Vec<_>>();
    sqlx::query(
       "INSERT INTO canonical_episodes(canonical_episode_id,canonical_media_id,kind,season_number,episode_number,absolute_number)
        SELECT x.id,$1,x.kind,x.season,x.number,x.abs
          FROM jsonb_to_recordset($2) AS x(id uuid,kind text,season int,number int,abs int)
         WHERE NOT EXISTS (SELECT 1 FROM canonical_episodes e WHERE e.canonical_media_id=$1
                 AND e.kind=x.kind AND e.season_number IS NOT DISTINCT FROM x.season AND e.episode_number=x.number)
         ON CONFLICT(canonical_episode_id) DO NOTHING")
       .bind(media).bind(Json(&rows)).execute(&mut *conn).await.map_err(|_|"cannot store tracker episode references")?;
    sqlx::query(
       "INSERT INTO watched_episodes(profile_id,canonical_media_id,canonical_episode_id,completed,watched_at)
         SELECT $1,$2,e.canonical_episode_id,true,$4
           FROM jsonb_to_recordset($3) AS x(kind text,season int,number int)
           JOIN canonical_episodes e ON e.canonical_media_id=$2 AND e.kind=x.kind
             AND e.season_number IS NOT DISTINCT FROM x.season AND e.episode_number=x.number
         ON CONFLICT(profile_id,canonical_episode_id) DO UPDATE
            SET completed=true, watched_at=EXCLUDED.watched_at
          WHERE watched_episodes.canonical_media_id=$2 AND watched_episodes.watched_at<=EXCLUDED.watched_at")
       .bind(profile).bind(media).bind(Json(rows)).bind(updated).execute(conn).await.map_err(|_|"cannot store tracker watch history")?;
    Ok(())
}
