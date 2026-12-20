//! Reconcile identifiers without changing any pre-existing shared title,
//! identifier, episode or cross-domain association.
use super::records::{Data, Episode, Media};
use super::{Error, conflict, db};
use serde::Serialize;
use sqlx::{PgConnection, types::Json};
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

#[derive(Serialize)]
struct Part {
    media: Uuid,
    #[serde(flatten)]
    episode: Episode,
}

pub(super) struct Additions {
    pub media: Vec<Media>,
    episodes: Vec<Part>,
    pub known: u64,
}

const TITLES:&str = "WITH incoming AS (
    SELECT * FROM jsonb_to_recordset($1) AS i(canonical_media_id uuid,domain text,external_ids jsonb)
), matches AS (
    SELECT i.canonical_media_id AS source,m.canonical_id,m.domain=i.domain AS compatible
      FROM incoming i JOIN canonical_media m ON m.canonical_id=i.canonical_media_id
    UNION
    SELECT i.canonical_media_id,x.canonical_id,m.domain=i.domain
      FROM incoming i CROSS JOIN LATERAL jsonb_to_recordset(i.external_ids) AS e(provider text,value text)
      JOIN media_external_ids x ON x.provider=e.provider AND x.external_value=e.value AND x.domain=i.domain
      JOIN canonical_media m ON m.canonical_id=x.canonical_id
) SELECT * FROM matches";

const EPISODES:&str = "WITH incoming AS (
    SELECT * FROM jsonb_to_recordset($1) AS i(media uuid, canonical_episode_id uuid, kind text, season_number int, episode_number int)
), matches AS (
    SELECT i.canonical_episode_id AS source,e.canonical_episode_id,
      (e.canonical_media_id=i.media AND e.kind=i.kind AND e.season_number IS NOT DISTINCT FROM i.season_number
         AND e.episode_number=i.episode_number) AS compatible
      FROM incoming i JOIN canonical_episodes e ON e.canonical_episode_id=i.canonical_episode_id
    UNION
    SELECT i.canonical_episode_id,e.canonical_episode_id,true
      FROM incoming i JOIN canonical_episodes e ON e.canonical_media_id=i.media AND e.kind=i.kind
        AND e.season_number IS NOT DISTINCT FROM i.season_number AND e.episode_number=i.episode_number
) SELECT * FROM matches";

async fn matches(
    conn: &mut PgConnection,
    sql: &str,
    rows: impl Serialize + Send + Sync,
) -> Result<BTreeMap<Uuid, Uuid>, Error> {
    let matches = sqlx::query_as::<_, (Uuid, Uuid, bool)>(sql)
        .bind(Json(rows))
        .fetch_all(&mut *conn)
        .await
        .map_err(db)?;
    let mut ids = BTreeMap::new();
    let mut resolved = BTreeSet::new();
    for (source, destination, compatible) in matches {
        if !compatible || ids.insert(source, destination).is_some() || !resolved.insert(destination)
        {
            return Err(conflict());
        }
    }
    Ok(ids)
}

/// All occurrences are checked against declared references before remapping.
pub(super) async fn reconcile(
    conn: &mut PgConnection,
    data: &mut Data,
) -> Result<Additions, Error> {
    let ids = matches(conn, TITLES, &data.media).await?;
    let local = |id: Uuid| ids.get(&id).copied().unwrap_or(id);
    let mut parts = Vec::new();
    let mut media = Vec::new();
    for mut title in std::mem::take(&mut data.media) {
        let id = title.canonical_media_id;
        for episode in std::mem::take(&mut title.episodes) {
            parts.push(Part {
                media: local(id),
                episode,
            });
        }
        if !ids.contains_key(&id) {
            media.push(title);
        }
    }
    let episode_ids = matches(conn, EPISODES, &parts).await?;
    parts.retain(|p| !episode_ids.contains_key(&p.episode.canonical_episode_id));
    let episode = |id: Uuid| episode_ids.get(&id).copied().unwrap_or(id);
    for row in &mut data.entries {
        row.canonical_media_id = local(row.canonical_media_id);
    }
    for row in &mut data.lists {
        row.canonical_media_id = local(row.canonical_media_id);
    }
    for row in &mut data.watched {
        row.canonical_media_id = local(row.canonical_media_id);
        row.canonical_episode_id = episode(row.canonical_episode_id);
    }
    for row in &mut data.progress {
        row.canonical_media_id = local(row.canonical_media_id);
        row.canonical_episode_id = row.canonical_episode_id.map(episode);
    }
    Ok(Additions {
        media,
        episodes: parts,
        known: ids.len() as u64,
    })
}

impl Additions {
    pub async fn apply(&self, conn: &mut PgConnection) -> Result<(), Error> {
        if !self.media.is_empty() {
            sqlx::query("INSERT INTO canonical_media(canonical_id,domain,primary_title,anime_format,
                 release_year,total_episodes,runtime_seconds)
               SELECT * FROM jsonb_to_recordset($1) AS m(canonical_media_id uuid,domain text,
                 primary_title text,anime_format text,release_year int,total_episodes int,runtime_seconds int)")
                 .bind(Json(&self.media)).execute(&mut *conn).await.map_err(db)?;
            sqlx::query("INSERT INTO media_external_ids(canonical_id,provider,domain,external_value,source_plugin_id)
               SELECT i.canonical_media_id,e.provider,i.domain,e.value,'portable_archive'
               FROM jsonb_to_recordset($1) AS i(canonical_media_id uuid,domain text,external_ids jsonb)
               CROSS JOIN LATERAL jsonb_to_recordset(i.external_ids) AS e(provider text,value text)")
               .bind(Json(&self.media)).execute(&mut *conn).await.map_err(db)?;
        }
        if !self.episodes.is_empty() {
            sqlx::query("INSERT INTO canonical_episodes(canonical_episode_id,canonical_media_id,kind,season_number,
                episode_number,absolute_number,runtime_seconds)
              SELECT * FROM jsonb_to_recordset($1) AS e(canonical_episode_id uuid,media uuid,kind text,
                season_number int,episode_number int,absolute_number int,runtime_seconds int)")
              .bind(Json(&self.episodes)).execute(&mut *conn).await.map_err(db)?;
        }
        Ok(())
    }
}
