//! PostgreSQL persistence (with unit-test memory mirror) for short-lived OIDC and tracker OAuth states.

use sqlx::Row;
#[cfg(test)]
use time::OffsetDateTime;

use super::{DataStore, OidcAuthState, TrackerOAuthState};

impl DataStore {
    /// Save a single-use OIDC auth state + nonce before redirecting to the IdP.
    pub async fn save_oidc_auth_state(&self, record: OidcAuthState) -> Result<(), String> {
        match self {
            Self::Postgres(pool) => {
                sqlx::query(
                    "INSERT INTO oidc_auth_states (state, plugin_id, nonce, redirect_uri, code_challenge, expires_at)
                     VALUES ($1, $2, $3, $4, $5, $6)
                     ON CONFLICT (state) DO UPDATE
                       SET plugin_id = EXCLUDED.plugin_id,
                           nonce = EXCLUDED.nonce,
                           redirect_uri = EXCLUDED.redirect_uri,
                           code_challenge = EXCLUDED.code_challenge,
                           expires_at = EXCLUDED.expires_at",
                )
                .bind(&record.state)
                .bind(&record.plugin_id)
                .bind(&record.nonce)
                .bind(&record.redirect_uri)
                .bind(&record.code_challenge)
                .bind(record.expires_at)
                .execute(pool)
                .await
                .map_err(|e| format!("save_oidc_auth_state failed: {e}"))?;
                Ok(())
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                lock.write()
                    .await
                    .oidc_auth_states
                    .insert(record.state.clone(), record);
                Ok(())
            }
        }
    }

    /// Consume (single-use pop) a pending OIDC auth state if valid and unexpired.
    pub async fn take_oidc_auth_state(&self, state: &str) -> Result<Option<OidcAuthState>, String> {
        match self {
            Self::Postgres(pool) => {
                let row = sqlx::query(
                    "DELETE FROM oidc_auth_states
                     WHERE state = $1 AND expires_at > NOW()
                     RETURNING state, plugin_id, nonce, redirect_uri, code_challenge, expires_at",
                )
                .bind(state)
                .fetch_optional(pool)
                .await
                .map_err(|e| format!("take_oidc_auth_state failed: {e}"))?;
                match row {
                    Some(r) => Ok(Some(OidcAuthState {
                        state: r.try_get("state").map_err(|e| e.to_string())?,
                        plugin_id: r.try_get("plugin_id").map_err(|e| e.to_string())?,
                        nonce: r.try_get("nonce").map_err(|e| e.to_string())?,
                        redirect_uri: r.try_get("redirect_uri").map_err(|e| e.to_string())?,
                        code_challenge: r.try_get("code_challenge").map_err(|e| e.to_string())?,
                        expires_at: r.try_get("expires_at").map_err(|e| e.to_string())?,
                    })),
                    None => Ok(None),
                }
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let now = OffsetDateTime::now_utc();
                let popped = lock.write().await.oidc_auth_states.remove(state);
                Ok(popped.filter(|s| s.expires_at > now))
            }
        }
    }

    /// Persist a pending flow only while the active caller owns the profile.
    pub async fn save_tracker_oauth_state(&self, record: TrackerOAuthState) -> Result<(), String> {
        match self {
            Self::Postgres(pool) => {
                sqlx::query(
                    "INSERT INTO tracker_oauth_states
                       (state, profile_id, user_id, plugin_id, redirect_uri, expires_at, flow_ciphertext, flow_nonce)
                     SELECT $1, p.profile_id, p.user_id, $4, $5, $6, $7, $8
                     FROM profiles p JOIN users u USING(user_id)
                     WHERE p.profile_id=$2 AND p.user_id=$3 AND u.active
                     RETURNING state",
                )
                .bind(&record.state)
                .bind(record.profile_id)
                .bind(record.user_id)
                .bind(&record.plugin_id)
                .bind(&record.redirect_uri)
                .bind(record.expires_at)
                .bind(&record.flow_ciphertext)
                .bind(&record.flow_nonce)
                .fetch_one(pool)
                .await
                .map_err(|_| "cannot save pending tracker link")?;
                Ok(())
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let mut data = lock.write().await;
                if !data
                    .profiles
                    .get(&record.profile_id)
                    .is_some_and(|p| p.user_id == record.user_id)
                    || data.tracker_oauth_states.contains_key(&record.state)
                {
                    return Err("cannot save pending tracker link".into());
                }
                data.tracker_oauth_states
                    .insert(record.state.clone(), record);
                Ok(())
            }
        }
    }

    /// Atomically consume only an unexpired, fully matching authorization.
    pub async fn take_tracker_oauth_state(
        &self,
        state: &str,
        user: uuid::Uuid,
        profile: uuid::Uuid,
        plugin: &str,
        redirect: &str,
    ) -> Result<Option<TrackerOAuthState>, String> {
        match self {
            Self::Postgres(pool) => {
                let row = sqlx::query(
                    "DELETE FROM tracker_oauth_states s USING profiles p, users u
                     WHERE s.state=$1 AND s.expires_at > NOW()
                       AND s.user_id=$2 AND s.profile_id=$3 AND s.plugin_id=$4 AND s.redirect_uri=$5
                       AND p.profile_id=s.profile_id AND p.user_id=s.user_id AND u.user_id=p.user_id
                       AND u.active AND s.flow_nonce IS NOT NULL
                     RETURNING s.flow_ciphertext, s.flow_nonce, s.expires_at",
                )
                .bind(state)
                .bind(user)
                .bind(profile)
                .bind(plugin)
                .bind(redirect)
                .fetch_optional(pool)
                .await
                .map_err(|_| "cannot consume pending tracker link")?;
                row.map(|r| {
                    Ok(TrackerOAuthState {
                        state: state.to_owned(),
                        user_id: user,
                        profile_id: profile,
                        plugin_id: plugin.to_owned(),
                        redirect_uri: redirect.to_owned(),
                        flow_ciphertext: r.try_get("flow_ciphertext").map_err(|e| e.to_string())?,
                        flow_nonce: r.try_get("flow_nonce").map_err(|e| e.to_string())?,
                        expires_at: r.try_get("expires_at").map_err(|e| e.to_string())?,
                    })
                })
                .transpose()
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let mut data = lock.write().await;
                if data.tracker_oauth_states.get(state).is_some_and(|s| {
                    s.expires_at > OffsetDateTime::now_utc()
                        && s.user_id == user
                        && s.profile_id == profile
                        && s.plugin_id == plugin
                        && s.redirect_uri == redirect
                }) && data
                    .profiles
                    .get(&profile)
                    .is_some_and(|p| p.user_id == user)
                {
                    return Ok(data.tracker_oauth_states.remove(state));
                }
                Ok(None)
            }
        }
    }
}
