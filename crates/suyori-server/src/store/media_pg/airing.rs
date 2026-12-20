//! One bounded page of dated episodes and their optional owned library overlay.
use super::{
    DataStore,
    dataset::{EXTERNAL_IDS, media_with_ids},
    rows::episode_from_row,
};
use crate::store::library_pg::library_entry_from_row;
use sqlx::Row;
use std::collections::HashMap;
use suyori_domain::{
    media::{CanonicalEpisode, CanonicalMedia, MediaDomain},
    sync::LibraryEntryState,
};
use time::OffsetDateTime;
use uuid::Uuid;

pub(crate) type AiringKey = (OffsetDateTime, Uuid, Uuid);

pub(crate) struct AiringQuery {
    pub user: Uuid,
    pub profile: Option<Uuid>,
    pub domain: Option<MediaDomain>,
    pub start: OffsetDateTime,
    pub end: OffsetDateTime,
    pub after: Option<AiringKey>,
    pub limit: u32,
}

pub(crate) struct Airing {
    pub episode: CanonicalEpisode,
    pub media: CanonicalMedia,
    pub entry: Option<LibraryEntryState>,
}

impl DataStore {
    pub(crate) async fn scheduled_episodes(&self, q: AiringQuery) -> Result<Vec<Airing>, String> {
        match self {
            Self::Postgres(pool) => {
                let mut tx = pool.begin().await.map_err(|_| "calendar unavailable")?;
                sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
                    .execute(&mut *tx)
                    .await
                    .map_err(|_| "cannot establish calendar snapshot")?;
                let rows = sqlx::query(
                    "SELECT e.* FROM canonical_episodes e
                     JOIN canonical_media m ON m.canonical_id=e.canonical_media_id
                     WHERE e.aired_at >= $1 AND e.aired_at < $2
                       AND m.domain IN ('anime','show') AND m.anime_format IS DISTINCT FROM 'movie'
                       AND ($3::text IS NULL OR m.domain=$3)
                       AND ($4::timestamptz IS NULL OR
                         (e.aired_at,e.canonical_media_id,e.canonical_episode_id)>($4,$5,$6))
                       AND EXISTS (SELECT FROM users u WHERE u.user_id=$7 AND u.active
                            AND ($8::uuid IS NULL OR EXISTS (
                                SELECT FROM profiles p WHERE p.profile_id=$8 AND p.user_id=u.user_id)))
                     ORDER BY e.aired_at,e.canonical_media_id,e.canonical_episode_id LIMIT $9",
                )
                .bind(q.start)
                .bind(q.end)
                .bind(q.domain.map(|d| d.as_str()))
                .bind(q.after.map(|key| key.0))
                .bind(q.after.map(|key| key.1))
                .bind(q.after.map(|key| key.2))
                .bind(q.user)
                .bind(q.profile)
                .bind(i64::from(q.limit))
                .fetch_all(&mut *tx)
                .await
                .map_err(|_| "cannot load calendar")?;
                let episodes = rows
                    .iter()
                    .map(episode_from_row)
                    .collect::<Result<Vec<_>, _>>()?;
                let ids = episodes
                    .iter()
                    .map(|ep| ep.canonical_media_id)
                    .collect::<Vec<_>>();
                let mut media = HashMap::new();
                for row in sqlx::query(&format!(
                    "SELECT m.*, {EXTERNAL_IDS} FROM canonical_media m WHERE m.canonical_id=ANY($1)"
                ))
                .bind(&ids)
                .fetch_all(&mut *tx)
                .await
                .map_err(|_| "cannot load calendar titles")?
                {
                    let item = media_with_ids(&row)?;
                    media.insert(item.canonical_id, item);
                }
                let mut entries = HashMap::<Uuid, LibraryEntryState>::new();
                if let Some(profile) = q.profile {
                    for row in sqlx::query(
                        "SELECT l.* FROM library_entries l JOIN profiles p USING(profile_id)
                         JOIN users u USING(user_id) WHERE l.profile_id=$1 AND p.user_id=$2
                         AND u.active AND l.canonical_media_id=ANY($3)",
                    )
                    .bind(profile)
                    .bind(q.user)
                    .bind(&ids)
                    .fetch_all(&mut *tx)
                    .await
                    .map_err(|_| "cannot load calendar library")?
                    {
                        let id = row
                            .try_get("canonical_media_id")
                            .map_err(|_| "invalid library key")?;
                        entries.insert(id, library_entry_from_row(&row)?);
                    }
                }
                tx.commit()
                    .await
                    .map_err(|_| "cannot finish calendar snapshot")?;
                episodes
                    .into_iter()
                    .map(|episode| {
                        let id = episode.canonical_media_id;
                        Ok(Airing {
                            media: media.get(&id).ok_or("missing calendar media")?.clone(),
                            entry: entries.get(&id).cloned(),
                            episode,
                        })
                    })
                    .collect()
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                use suyori_domain::media::AnimeFormat;
                let data = lock.read().await;
                if q.profile
                    .is_some_and(|id| data.profiles.get(&id).is_none_or(|p| p.user_id != q.user))
                {
                    return Err("wrong profile".into());
                }
                let library = q.profile.and_then(|id| data.dataset.libraries.get(&id));
                let mut selected = vec![];
                for (id, episodes) in &data.dataset.episodes {
                    let Some(media) = data.dataset.media.get(id) else {
                        continue;
                    };
                    if media.domain == MediaDomain::Movie
                        || media.anime_format == Some(AnimeFormat::Movie)
                        || q.domain.is_some_and(|d| d != media.domain)
                    {
                        continue;
                    }
                    for ep in episodes {
                        let Some(at) = ep.aired_at else { continue };
                        let key = (at, *id, ep.canonical_episode_id);
                        if at >= q.start && at < q.end && q.after.is_none_or(|last| key > last) {
                            selected.push((
                                key,
                                Airing {
                                    media: media.clone(),
                                    episode: ep.clone(),
                                    entry: library.and_then(|entries| entries.get(id)).cloned(),
                                },
                            ));
                        }
                    }
                }
                selected.sort_unstable_by_key(|row| row.0);
                Ok(selected
                    .into_iter()
                    .take(q.limit as usize)
                    .map(|row| row.1)
                    .collect())
            }
        }
    }
}
