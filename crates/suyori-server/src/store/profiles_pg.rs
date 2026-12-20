//! PostgreSQL persistence (with unit-test memory mirror) for user profiles and encrypted tracker links.

use sqlx::Row;
use uuid::Uuid;

use super::{DataStore, PlaybackPrefsJson, ProfileRecord};
use sqlx::{Postgres, Transaction};
use suyori_domain::media::MediaDomain;

impl DataStore {
    /// List strictly the profiles owned by `user_id` (multi-user isolation).
    pub async fn list_profiles_for_user(
        &self,
        user_id: Uuid,
    ) -> Result<Vec<ProfileRecord>, String> {
        match self {
            Self::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT p.profile_id, p.user_id, p.name, p.is_default, p.default_domain, p.playback_prefs_json, u.roles
                     FROM profiles p
                     JOIN users u ON u.user_id = p.user_id
                     WHERE p.user_id = $1 AND u.active
                     ORDER BY p.is_default DESC, p.created_at ASC",
                )
                .bind(user_id)
                .fetch_all(pool)
                .await
                .map_err(|e| format!("list_profiles_for_user failed: {e}"))?;
                let mut out = Vec::with_capacity(rows.len());
                for row in rows {
                    let mut rec = profile_from_row(&row)?;
                    rec.tracker_links = self.list_tracker_link_infos(rec.profile_id).await?;
                    out.push(rec);
                }
                Ok(out)
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let store = lock.read().await;
                Ok(store
                    .profiles
                    .values()
                    .filter(|p| p.user_id == user_id)
                    .cloned()
                    .collect())
            }
        }
    }

    /// Fetch a profile only within the authenticated user’s account.
    pub async fn get_owned_profile(
        &self,
        profile_id: Uuid,
        user_id: Uuid,
    ) -> Result<Option<ProfileRecord>, String> {
        match self {
            Self::Postgres(pool) => {
                let row = sqlx::query(
                    "SELECT p.profile_id, p.user_id, p.name, p.is_default, p.default_domain, p.playback_prefs_json, u.roles
                     FROM profiles p
                     JOIN users u ON u.user_id = p.user_id
                     WHERE p.profile_id = $1 AND p.user_id = $2 AND u.active",
                )
                .bind(profile_id)
                .bind(user_id)
                .fetch_optional(pool)
                .await
                .map_err(|e| format!("get_profile failed: {e}"))?;
                match row {
                    Some(r) => {
                        let mut rec = profile_from_row(&r)?;
                        rec.tracker_links = self.list_tracker_link_infos(rec.profile_id).await?;
                        Ok(Some(rec))
                    }
                    None => Ok(None),
                }
            }
            #[cfg(test)]
            Self::Memory(lock) => Ok(lock
                .read()
                .await
                .profiles
                .get(&profile_id)
                .filter(|p| p.user_id == user_id)
                .cloned()),
        }
    }
}

fn profile_from_row(row: &sqlx::postgres::PgRow) -> Result<ProfileRecord, String> {
    let prefs_val: serde_json::Value = row
        .try_get("playback_prefs_json")
        .unwrap_or_else(|_| serde_json::json!({}));
    let prefs: PlaybackPrefsJson = serde_json::from_value(prefs_val).unwrap_or_default();
    let roles_vec: Vec<String> = row.try_get("roles").unwrap_or_default();
    Ok(ProfileRecord {
        profile_id: row.try_get("profile_id").map_err(|e| e.to_string())?,
        user_id: row.try_get("user_id").map_err(|e| e.to_string())?,
        name: row.try_get("name").map_err(|e| e.to_string())?,
        is_default: row.try_get("is_default").map_err(|e| e.to_string())?,
        roles: roles_vec.into_iter().collect(),
        default_domain: row
            .try_get::<Option<String>, _>("default_domain")
            .map_err(|_| "profile domain read failed")?
            .as_deref()
            .map(MediaDomain::parse)
            .transpose()
            .map_err(|_| "invalid stored profile domain")?,
        preferred_audio_languages: prefs.preferred_audio_languages,
        preferred_subtitle_languages: prefs.preferred_subtitle_languages,
        auto_skip_intro: prefs.auto_skip_intro,
        auto_skip_outro: prefs.auto_skip_outro,
        prefer_original_audio: prefs.prefer_original_audio,
        stream_selection_mode: prefs.stream_selection_mode.unwrap_or_default(),
        presence_plugin_id: prefs.presence_plugin_id.filter(|id| !id.is_empty()),
        tracker_links: Vec::new(),
    })
}

impl ProfileRecord {
    pub(crate) fn new(
        user_id: Uuid,
        name: String,
        roles: std::collections::BTreeSet<String>,
    ) -> Self {
        Self {
            profile_id: Uuid::now_v7(),
            user_id,
            name,
            roles,
            is_default: false,
            default_domain: None,
            preferred_audio_languages: vec!["ja".into(), "en".into()],
            preferred_subtitle_languages: vec!["en".into()],
            auto_skip_intro: false,
            auto_skip_outro: false,
            prefer_original_audio: true,
            stream_selection_mode: Default::default(),
            presence_plugin_id: None,
            tracker_links: Vec::new(),
        }
    }

    pub(super) fn preferences(&self) -> PlaybackPrefsJson {
        PlaybackPrefsJson {
            preferred_audio_languages: self.preferred_audio_languages.clone(),
            preferred_subtitle_languages: self.preferred_subtitle_languages.clone(),
            auto_skip_intro: self.auto_skip_intro,
            auto_skip_outro: self.auto_skip_outro,
            prefer_original_audio: self.prefer_original_audio,
            stream_selection_mode: Some(self.stream_selection_mode),
            presence_plugin_id: self.presence_plugin_id.clone(),
        }
    }
}

#[derive(Default)]
pub(crate) struct ProfileChange {
    pub name: Option<String>,
    pub make_default: bool,
    pub preferences: Option<PlaybackPrefsJson>,
    pub expected_presence: Option<Option<String>>,
    pub default_domain: Option<Option<MediaDomain>>,
}

impl ProfileChange {
    fn apply(self, current: &mut ProfileRecord) {
        if let Some(name) = self.name {
            current.name = name;
        }
        if let Some(default_domain) = self.default_domain {
            current.default_domain = default_domain;
        }
        current.is_default |= self.make_default;
        if let Some(p) = self.preferences {
            current.preferred_audio_languages = p.preferred_audio_languages;
            current.preferred_subtitle_languages = p.preferred_subtitle_languages;
            current.auto_skip_intro = p.auto_skip_intro;
            current.auto_skip_outro = p.auto_skip_outro;
            current.prefer_original_audio = p.prefer_original_audio;
            if let Some(mode) = p.stream_selection_mode {
                current.stream_selection_mode = mode;
            }
            // Older clients omit this optional field. Only an explicit empty
            // selection turns sharing off during a preference replacement.
            if let Some(id) = p.presence_plugin_id {
                current.presence_plugin_id = (!id.is_empty()).then_some(id);
            }
        }
    }
}

pub(crate) enum Removal {
    NotOwned,
    Protected,
    ActivePlayback,
    Deleted(Vec<(Uuid, u64)>),
}

// Serialize creation limits, default switches and last-profile checks across replicas.
async fn lock_owner(pool: &sqlx::PgPool, user: Uuid) -> Result<Transaction<'_, Postgres>, String> {
    let mut tx = pool
        .begin()
        .await
        .map_err(|_| "profile transaction failed")?;
    sqlx::query("SELECT user_id FROM users WHERE user_id=$1 AND active FOR UPDATE")
        .bind(user)
        .fetch_one(&mut *tx)
        .await
        .map_err(|_| "account unavailable")?;
    Ok(tx)
}

impl DataStore {
    pub(crate) async fn create_profile(
        &self,
        mut profile: ProfileRecord,
        limit: Option<u32>,
    ) -> Result<Option<ProfileRecord>, String> {
        match self {
            Self::Postgres(pool) => {
                let mut tx = lock_owner(pool, profile.user_id).await?;
                let count =
                    sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM profiles WHERE user_id=$1")
                        .bind(profile.user_id)
                        .fetch_one(&mut *tx)
                        .await
                        .map_err(|_| "profile count failed")?;
                if limit.is_some_and(|cap| count >= i64::from(cap)) {
                    return Ok(None);
                }
                profile.is_default = count == 0;
                sqlx::query(
                    "INSERT INTO profiles(profile_id,user_id,name,is_default,playback_prefs_json)
                        VALUES($1,$2,$3,$4,$5)",
                )
                .bind(profile.profile_id)
                .bind(profile.user_id)
                .bind(&profile.name)
                .bind(profile.is_default)
                .bind(sqlx::types::Json(profile.preferences()))
                .execute(&mut *tx)
                .await
                .map_err(|_| "profile insert failed")?;
                tx.commit().await.map_err(|_| "profile commit failed")?;
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let mut data = lock.write().await;
                let count = data
                    .profiles
                    .values()
                    .filter(|p| p.user_id == profile.user_id)
                    .count();
                if limit.is_some_and(|cap| count >= cap as usize) {
                    return Ok(None);
                }
                profile.is_default = count == 0;
                data.profiles.insert(profile.profile_id, profile.clone());
            }
        }
        Ok(Some(profile))
    }

    pub(crate) async fn update_profile(
        &self,
        user: Uuid,
        id: Uuid,
        change: ProfileChange,
    ) -> Result<Option<ProfileRecord>, String> {
        match self {
            Self::Postgres(pool) => {
                let mut tx = lock_owner(pool, user).await?;
                let Some(row)=sqlx::query(
                    "SELECT p.profile_id,p.user_id,p.name,p.is_default,p.default_domain,p.playback_prefs_json,u.roles
                     FROM profiles p JOIN users u ON u.user_id=p.user_id
                     WHERE p.profile_id=$1 AND p.user_id=$2 FOR UPDATE OF p"
                ).bind(id).bind(user).fetch_optional(&mut *tx).await.map_err(|_|"profile read failed")? else {
                    return Ok(None);
                };
                let mut current = profile_from_row(&row)?;
                if change.make_default && !current.is_default {
                    sqlx::query(
                        "UPDATE profiles SET is_default=FALSE,updated_at=NOW()
                                 WHERE user_id=$1 AND is_default AND profile_id<>$2",
                    )
                    .bind(user)
                    .bind(id)
                    .execute(&mut *tx)
                    .await
                    .map_err(|_| "default switch failed")?;
                }
                let prior = current.presence_plugin_id.clone();
                if change
                    .expected_presence
                    .as_ref()
                    .is_some_and(|id| id != &prior)
                {
                    return Err("stale presence selection".into());
                }
                change.apply(&mut current);
                if prior != current.presence_plugin_id && prior.is_some() {
                    super::presence_pg::clear(&mut tx, id, None).await?;
                }
                sqlx::query("UPDATE profiles SET name=$3,is_default=$4,default_domain=$5,
                         playback_prefs_json=$6,updated_at=NOW() WHERE profile_id=$1 AND user_id=$2")
                    .bind(id).bind(user).bind(&current.name).bind(current.is_default)
                    .bind(current.default_domain.map(|d|d.as_str())).bind(sqlx::types::Json(current.preferences()))
                    .execute(&mut *tx).await.map_err(|_|"profile update failed")?;
                tx.commit().await.map_err(|_| "profile commit failed")?;
                current.tracker_links = self.list_tracker_link_infos(id).await?;
                Ok(Some(current))
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let mut data = lock.write().await;
                let Some(mut current) = data
                    .profiles
                    .get(&id)
                    .filter(|p| p.user_id == user)
                    .cloned()
                else {
                    return Ok(None);
                };
                if change.make_default {
                    for p in data.profiles.values_mut().filter(|p| p.user_id == user) {
                        p.is_default = false;
                    }
                }
                change.apply(&mut current);
                data.profiles.insert(id, current.clone());
                Ok(Some(current))
            }
        }
    }

    pub(crate) async fn delete_profile(&self, user: Uuid, id: Uuid) -> Result<Removal, String> {
        match self {
            Self::Postgres(pool) => {
                let mut tx = lock_owner(pool, user).await?;
                let protected=sqlx::query_scalar::<_,bool>(
                    "SELECT is_default OR NOT EXISTS (SELECT FROM profiles WHERE user_id=$2 AND profile_id<>$1)
                     FROM profiles WHERE profile_id=$1 AND user_id=$2 FOR UPDATE"
                ).bind(id).bind(user).fetch_optional(&mut *tx).await.map_err(|_|"profile guard failed")?;
                match protected {
                    None => return Ok(Removal::NotOwned),
                    Some(true) => return Ok(Removal::Protected),
                    Some(false) => {}
                }
                if sqlx::query_scalar::<_, bool>(
                    "SELECT EXISTS(SELECT FROM playback_sessions WHERE profile_id=$1)",
                )
                .bind(id)
                .fetch_one(&mut *tx)
                .await
                .map_err(|_| "playback check failed")?
                {
                    return Ok(Removal::ActivePlayback);
                }
                super::presence_pg::clear(&mut tx, id, None).await?;
                let rooms = super::rooms_pg::detach_profile(&mut tx, id).await?;
                sqlx::query("DELETE FROM profiles WHERE profile_id=$1 AND user_id=$2")
                    .bind(id)
                    .bind(user)
                    .execute(&mut *tx)
                    .await
                    .map_err(|_| "profile delete failed")?;
                tx.commit().await.map_err(|_| "profile commit failed")?;
                Ok(Removal::Deleted(rooms))
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let mut data = lock.write().await;
                let Some(row) = data.profiles.get(&id).filter(|p| p.user_id == user) else {
                    return Ok(Removal::NotOwned);
                };
                if row.is_default
                    || data.profiles.values().filter(|p| p.user_id == user).count() == 1
                {
                    return Ok(Removal::Protected);
                }
                data.profiles.remove(&id);
                data.tracker_links.retain(|(p, _), _| *p != id);
                Ok(Removal::Deleted(Vec::new()))
            }
        }
    }
}
