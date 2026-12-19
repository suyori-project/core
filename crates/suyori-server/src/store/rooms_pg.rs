//! Watch Together room state. A single conditional write arbitrates competing replicas.

use sqlx::types::Json;
use suyori_domain::watch_together::WatchTogetherRoomState as Room;
use uuid::Uuid;

use super::DataStore;

impl DataStore {
    pub(crate) async fn room(&self, id: Uuid) -> Result<Option<Room>, String> {
        match self {
            Self::Postgres(pool) => sqlx::query_scalar::<_, Json<Room>>(
                "SELECT state_json FROM watch_together_rooms WHERE room_id = $1",
            )
            .bind(id)
            .fetch_optional(pool)
            .await
            .map(|r| r.map(|j| j.0))
            .map_err(|_| "room lookup failed".into()),
            #[cfg(test)]
            Self::Memory(lock) => Ok(lock.read().await.watch_together_rooms.get(&id).cloned()),
        }
    }

    // An absent revision means creation only. Late updates can never resurrect a closed room.
    pub(crate) async fn save_room(
        &self,
        room: &Room,
        previous: Option<u64>,
        actor: Uuid,
        owner: Uuid,
    ) -> Result<bool, String> {
        match self {
            Self::Postgres(pool) => {
                let result = match previous {
                    None => {
                        sqlx::query(
                            "INSERT INTO watch_together_rooms
                           (room_id, host_profile_id, media_id, episode_id, state_json)
                         SELECT $1, profile_id, $2, $3, $4 FROM profiles
                         WHERE profile_id=$5 AND user_id=$6 ON CONFLICT DO NOTHING",
                        )
                        .bind(room.room_id)
                        .bind(room.canonical_media_id)
                        .bind(room.canonical_episode_id)
                        .bind(Json(room))
                        .bind(actor)
                        .bind(owner)
                        .execute(pool)
                        .await
                    }
                    Some(revision) if room.participants.is_empty() => {
                        sqlx::query(
                            "DELETE FROM watch_together_rooms
                         WHERE room_id=$1 AND revision=$2 AND host_profile_id=$3
                           AND EXISTS (SELECT FROM profiles WHERE profile_id=$3 AND user_id=$4)",
                        )
                        .bind(room.room_id)
                        .bind(revision as i64)
                        .bind(actor)
                        .bind(owner)
                        .execute(pool)
                        .await
                    }
                    Some(revision) => {
                        sqlx::query(
                            "UPDATE watch_together_rooms SET host_profile_id=$1, state_json=$2,
                           revision=revision+1, updated_at=NOW()
                         WHERE room_id=$3 AND revision=$4
                           AND EXISTS (SELECT FROM profiles WHERE profile_id=$5 AND user_id=$6)",
                        )
                        .bind(room.host_profile_id)
                        .bind(Json(room))
                        .bind(room.room_id)
                        .bind(revision as i64)
                        .bind(actor)
                        .bind(owner)
                        .execute(pool)
                        .await
                    }
                };
                result
                    .map(|res| res.rows_affected() == 1)
                    .map_err(|_| "room update failed".into())
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let mut data = lock.write().await;
                if data.profiles.get(&actor).is_none_or(|p| p.user_id != owner)
                    || data
                        .watch_together_rooms
                        .get(&room.room_id)
                        .map(|r| r.revision)
                        != previous
                {
                    return Ok(false);
                }
                if room.participants.is_empty() {
                    data.watch_together_rooms.remove(&room.room_id);
                } else {
                    data.watch_together_rooms.insert(room.room_id, room.clone());
                }
                Ok(true)
            }
        }
    }
}
