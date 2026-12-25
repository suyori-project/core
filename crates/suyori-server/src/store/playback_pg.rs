//! Per-profile playback leases shared by all replicas. Upstream session IDs and
//! provider track references are sealed with the server key and never logged.

use super::acquisition_pg::Acquisition;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use suyori_contracts::suyori::common::v1::ClientCapabilities;
use time::OffsetDateTime;
use uuid::Uuid;

use super::{DataStore, SecretCipher};

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Handle {
    pub plugin: String,
    pub id: String,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) enum SubtitleRef {
    Storage { item: Handle, format: String },
    Provider(Handle),
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub(crate) struct Resources {
    pub source: Option<Handle>,
    pub transform: Option<Handle>,
    pub subtitles: Vec<SubtitleRef>,
    #[serde(default)]
    pub context: Option<PlaybackContext>,
    #[serde(default)]
    pub prewarm: Option<Handle>,
    #[serde(default)]
    pub acquisition: Option<Box<Acquisition>>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct PlaybackContext {
    pub media: Uuid,
    pub episode: Option<Uuid>,
    pub variant_id: Option<String>,
    #[serde(default)]
    pub client: Option<ClientCapabilities>,
    #[serde(default)]
    pub option: String,
    #[serde(default)]
    pub excluded: BTreeSet<String>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Access {
    Read,
    Stop,
    Fail,
    Expire,
}

#[derive(Clone, Copy)]
pub(crate) struct PlaybackId {
    pub user: Uuid,
    pub profile: Uuid,
    pub id: Uuid,
}

impl PlaybackId {
    pub(super) fn aad(&self) -> Vec<u8> {
        format!("playback:{}:{}:{}", self.user, self.profile, self.id).into_bytes()
    }
}

#[cfg(test)]
#[derive(Debug)]
pub(crate) struct MemorySession {
    profile: Uuid,
    data: (Vec<u8>, Vec<u8>),
    expires_at: OffsetDateTime,
    stopping: bool,
    prewarm_started: bool,
}

#[cfg(test)]
impl MemorySession {
    pub(crate) fn is_live(&self) -> bool {
        !self.stopping && self.expires_at > OffsetDateTime::now_utc()
    }
}

pub(super) fn seal(
    id: PlaybackId,
    cipher: &SecretCipher,
    handles: &Resources,
) -> Result<(Vec<u8>, Vec<u8>), String> {
    let bytes = serde_json::to_vec(handles).map_err(|_| "session serialization failed")?;
    cipher.encrypt(&bytes, &id.aad())
}

impl DataStore {
    pub(crate) async fn active_playback_count(&self) -> Result<u64, String> {
        match self {
            Self::Postgres(pool) => sqlx::query_scalar::<_,i64>(
                "SELECT COUNT(*) FROM playback_sessions WHERE expires_at>NOW() AND stopping_until IS NULL AND NOT acquiring"
            ).fetch_one(pool).await.map(|n|n as u64).map_err(|_| "playback count failed".into()),
            #[cfg(test)]
            Self::Memory(lock) => Ok(lock.read().await.playback_sessions.values()
                .filter(|s|!s.stopping && s.expires_at>OffsetDateTime::now_utc()).count() as u64),
        }
    }

    pub(crate) async fn extend_playback_lease(
        &self,
        id: PlaybackId,
        expires: OffsetDateTime,
    ) -> Result<(), String> {
        match self {
            Self::Postgres(pool) => {
                sqlx::query(
                    "UPDATE playback_sessions s
                     SET expires_at = GREATEST(s.expires_at, $4)
                     FROM profiles p
                     WHERE s.session_id = $1
                       AND s.profile_id = $2
                       AND p.profile_id = s.profile_id
                       AND p.user_id = $3
                       AND s.stopping_until IS NULL
                       AND NOT s.acquiring
                       AND s.expires_at > NOW()",
                )
                .bind(id.id)
                .bind(id.profile)
                .bind(id.user)
                .bind(expires)
                .execute(pool)
                .await
                .map_err(|err| format!("failed extending playback lease: {err}"))?;
                Ok(())
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let mut guard = lock.write().await;
                if let Some(session) = guard.playback_sessions.get_mut(&id.id)
                    && session.profile == id.profile
                    && session.is_live()
                {
                    session.expires_at = session.expires_at.max(expires);
                }
                Ok(())
            }
        }
    }

    pub(crate) async fn register_playback(
        &self,
        id: PlaybackId,
        cipher: &SecretCipher,
        handles: &Resources,
        expires: OffsetDateTime,
    ) -> Result<(), String> {
        let (payload, nonce) = seal(id, cipher, handles)?;
        match self {
            Self::Postgres(pool) => {
                let result = sqlx::query(
                    "INSERT INTO playback_sessions (session_id, profile_id, resources_aead, nonce, expires_at)
                     SELECT $1, profile_id, $2, $3, $4 FROM profiles WHERE profile_id=$5 AND user_id=$6",
                ).bind(id.id).bind(payload).bind(nonce).bind(expires).bind(id.profile).bind(id.user)
                    .execute(pool).await.map_err(|_| "playback session registration failed")?;
                if result.rows_affected() != 1 {
                    return Err("profile no longer owned".into());
                }
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                lock.write().await.playback_sessions.insert(
                    id.id,
                    MemorySession {
                        profile: id.profile,
                        data: (payload, nonce),
                        expires_at: expires,
                        stopping: false,
                        prewarm_started: false,
                    },
                );
            }
        }
        Ok(())
    }

    pub(crate) async fn playback_resources(
        &self,
        id: PlaybackId,
        cipher: &SecretCipher,
        access: Access,
    ) -> Result<Option<Resources>, String> {
        let stop = access != Access::Read;
        let data: Option<(Vec<u8>, Vec<u8>)> = match self {
            Self::Postgres(pool) => {
                let query = if access == Access::Fail {
                    // Reporting can consume a live stream once. Stale sessions and
                    // pending acquisitions must never initiate a replacement.
                    "UPDATE playback_sessions s SET stopping_until=NOW()+INTERVAL '5 minutes'
                     FROM profiles p WHERE s.session_id=$1 AND s.profile_id=$2
                     AND p.profile_id=s.profile_id AND p.user_id=$3
                     AND NOT s.acquiring AND s.stopping_until IS NULL AND s.expires_at>NOW()
                     RETURNING s.resources_aead,s.nonce"
                } else if stop {
                    // Only one replica owns cleanup. If it exits, the next attempt can reclaim.
                    "UPDATE playback_sessions s SET stopping_until=NOW()+INTERVAL '5 minutes'
                     FROM profiles p WHERE s.session_id=$1 AND s.profile_id=$2
                     AND p.profile_id=s.profile_id AND p.user_id=$3
                     AND (s.stopping_until IS NULL OR s.stopping_until<=NOW())
                     AND (NOT $4 OR s.expires_at<=NOW())
                     RETURNING s.resources_aead,s.nonce"
                } else {
                    "SELECT s.resources_aead,s.nonce FROM playback_sessions s
                     JOIN profiles p ON p.profile_id=s.profile_id
                     WHERE s.session_id=$1 AND s.profile_id=$2 AND p.user_id=$3
                     AND s.expires_at>NOW() AND s.stopping_until IS NULL AND NOT s.acquiring"
                };
                let statement = sqlx::query_as(query)
                    .bind(id.id)
                    .bind(id.profile)
                    .bind(id.user);
                let statement = if matches!(access, Access::Stop | Access::Expire) {
                    statement.bind(access == Access::Expire)
                } else {
                    statement
                };
                if stop {
                    let mut tx = pool
                        .begin()
                        .await
                        .map_err(|_| "cannot start playback stop")?;
                    let claimed = statement
                        .fetch_optional(&mut *tx)
                        .await
                        .map_err(|_| "playback session lookup failed")?;
                    if claimed.is_some() {
                        super::presence_pg::clear(&mut tx, id.profile, Some(id.id)).await?;
                    }
                    tx.commit()
                        .await
                        .map_err(|_| "cannot commit playback stop")?;
                    claimed
                } else {
                    statement
                        .fetch_optional(pool)
                        .await
                        .map_err(|_| "playback session lookup failed")?
                }
            }
            #[cfg(test)]
            Self::Memory(lock) => lock
                .write()
                .await
                .playback_sessions
                .get_mut(&id.id)
                .filter(|s| {
                    !s.stopping
                        && s.profile == id.profile
                        && match access {
                            Access::Stop => true,
                            Access::Expire => s.expires_at <= OffsetDateTime::now_utc(),
                            _ => s.expires_at > OffsetDateTime::now_utc(),
                        }
                })
                .map(|s| {
                    s.stopping = stop;
                    s.data.clone()
                }),
        };
        let Some((payload, nonce)) = data else {
            return Ok(None);
        };
        let bytes = cipher.decrypt(&payload, &nonce, &id.aad())?;
        serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|_| "invalid session data".into())
    }

    pub(crate) async fn finish_playback(
        &self,
        id: PlaybackId,
        cipher: &SecretCipher,
        pending: Option<&Resources>,
    ) -> Result<(), String> {
        let retry = pending
            .map(|handles| seal(id, cipher, handles))
            .transpose()?;
        match self {
            Self::Postgres(pool) => {
                let result = if let Some((payload, nonce)) = retry {
                    sqlx::query(
                        "UPDATE playback_sessions s SET resources_aead=$4, nonce=$5, stopping_until=NOW(),
                           expires_at=NOW()
                         FROM profiles p WHERE s.session_id=$1 AND s.profile_id=$2
                         AND p.profile_id=s.profile_id AND p.user_id=$3",
                    ).bind(id.id).bind(id.profile).bind(id.user).bind(payload).bind(nonce)
                        .execute(pool).await
                } else {
                    sqlx::query(
                        "DELETE FROM playback_sessions s USING profiles p
                         WHERE s.session_id=$1 AND s.profile_id=$2 AND p.profile_id=s.profile_id AND p.user_id=$3",
                    ).bind(id.id).bind(id.profile).bind(id.user).execute(pool).await
                };
                result.map_err(|_| "playback session cleanup failed")?;
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let mut store = lock.write().await;
                if let Some(data) = retry {
                    if let Some(row) = store.playback_sessions.get_mut(&id.id) {
                        row.data = data;
                        row.stopping = false;
                        row.expires_at = OffsetDateTime::now_utc();
                    }
                } else {
                    store.playback_sessions.remove(&id.id);
                }
            }
        }
        Ok(())
    }
}

impl DataStore {
    pub(crate) async fn claim_prewarm(&self, id: PlaybackId) -> Result<bool, String> {
        match self {
            Self::Postgres(pool) => sqlx::query(
                "UPDATE playback_sessions s SET prewarm_started_at=NOW()
                     FROM profiles p WHERE s.session_id=$1 AND s.profile_id=$2
                     AND p.profile_id=s.profile_id AND p.user_id=$3
                     AND s.prewarm_started_at IS NULL
                     AND s.expires_at>NOW() AND s.stopping_until IS NULL AND NOT s.acquiring",
            )
            .bind(id.id)
            .bind(id.profile)
            .bind(id.user)
            .execute(pool)
            .await
            .map(|r| r.rows_affected() == 1)
            .map_err(|_| "prewarm claim failed".into()),
            #[cfg(test)]
            Self::Memory(lock) => {
                let mut store = lock.write().await;
                let Some(row) = store.playback_sessions.get_mut(&id.id).filter(|r| {
                    r.profile == id.profile
                        && !r.stopping
                        && !r.prewarm_started
                        && r.expires_at > OffsetDateTime::now_utc()
                }) else {
                    return Ok(false);
                };
                row.prewarm_started = true;
                Ok(true)
            }
        }
    }

    // A concurrent stop either takes the new handles or prevents the write.
    pub(crate) async fn attach_prewarm(
        &self,
        id: PlaybackId,
        cipher: &SecretCipher,
        resources: &Resources,
    ) -> Result<bool, String> {
        let (payload, nonce) = seal(id, cipher, resources)?;
        match self {
            Self::Postgres(pool) => sqlx::query(
                "UPDATE playback_sessions s SET resources_aead=$4, nonce=$5
                     FROM profiles p WHERE s.session_id=$1 AND s.profile_id=$2
                     AND p.profile_id=s.profile_id AND p.user_id=$3
                     AND s.prewarm_started_at IS NOT NULL
                     AND s.expires_at>NOW() AND s.stopping_until IS NULL AND NOT s.acquiring",
            )
            .bind(id.id)
            .bind(id.profile)
            .bind(id.user)
            .bind(payload)
            .bind(nonce)
            .execute(pool)
            .await
            .map(|r| r.rows_affected() == 1)
            .map_err(|_| "prewarm reservation failed".into()),
            #[cfg(test)]
            Self::Memory(lock) => {
                let mut store = lock.write().await;
                let Some(row) = store.playback_sessions.get_mut(&id.id).filter(|r| {
                    r.profile == id.profile
                        && !r.stopping
                        && r.prewarm_started
                        && r.expires_at > OffsetDateTime::now_utc()
                }) else {
                    return Ok(false);
                };
                row.data = (payload, nonce);
                Ok(true)
            }
        }
    }
}

impl DataStore {
    pub(crate) async fn owned_playbacks(
        &self,
        user: Uuid,
        profile: Uuid,
    ) -> Result<Vec<PlaybackId>, String> {
        let ids = match self {
            Self::Postgres(pool) => sqlx::query_scalar::<_,Uuid>(
                "SELECT s.session_id FROM playback_sessions s JOIN profiles p ON p.profile_id=s.profile_id
                 WHERE p.user_id=$1 AND p.profile_id=$2"
            ).bind(user).bind(profile).fetch_all(pool).await.map_err(|_|"playback lookup failed")?,
            #[cfg(test)]
            Self::Memory(lock)=>lock.read().await.playback_sessions.iter()
                .filter_map(|(&id,row)|(row.profile==profile).then_some(id)).collect(),
        };
        Ok(ids
            .into_iter()
            .map(|id| PlaybackId { id, user, profile })
            .collect())
    }

    pub(crate) async fn live_owned_playbacks(
        &self,
        user: Uuid,
        profile: Uuid,
    ) -> Result<Vec<PlaybackId>, String> {
        let ids = match self {
            Self::Postgres(pool) => sqlx::query_scalar::<_, Uuid>(
                "SELECT s.session_id FROM playback_sessions s JOIN profiles p ON p.profile_id=s.profile_id
                 WHERE p.user_id=$1 AND p.profile_id=$2 AND s.expires_at>NOW()
                   AND s.stopping_until IS NULL AND NOT s.acquiring",
            )
            .bind(user)
            .bind(profile)
            .fetch_all(pool)
            .await
            .map_err(|_| "live playback lookup failed")?,
            #[cfg(test)]
            Self::Memory(lock) => lock
                .read()
                .await
                .playback_sessions
                .iter()
                .filter_map(|(&id, row)| (row.profile == profile && row.is_live()).then_some(id))
                .collect(),
        };
        Ok(ids
            .into_iter()
            .map(|id| PlaybackId { id, user, profile })
            .collect())
    }
}
