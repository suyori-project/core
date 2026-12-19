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

    /// Save a single-use tracker OAuth state bound to `(profile_id, user_id)`.
    pub async fn save_tracker_oauth_state(&self, record: TrackerOAuthState) -> Result<(), String> {
        match self {
            Self::Postgres(pool) => {
                sqlx::query(
                    "INSERT INTO tracker_oauth_states (state, profile_id, user_id, plugin_id, redirect_uri, expires_at)
                     VALUES ($1, $2, $3, $4, $5, $6)
                     ON CONFLICT (state) DO UPDATE
                       SET profile_id = EXCLUDED.profile_id,
                           user_id = EXCLUDED.user_id,
                           plugin_id = EXCLUDED.plugin_id,
                           redirect_uri = EXCLUDED.redirect_uri,
                           expires_at = EXCLUDED.expires_at",
                )
                .bind(&record.state)
                .bind(record.profile_id)
                .bind(record.user_id)
                .bind(&record.plugin_id)
                .bind(&record.redirect_uri)
                .bind(record.expires_at)
                .execute(pool)
                .await
                .map_err(|e| format!("save_tracker_oauth_state failed: {e}"))?;
                Ok(())
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                lock.write()
                    .await
                    .tracker_oauth_states
                    .insert(record.state.clone(), record);
                Ok(())
            }
        }
    }

    /// Consume a pending tracker OAuth state if valid and unexpired.
    pub async fn take_tracker_oauth_state(
        &self,
        state: &str,
    ) -> Result<Option<TrackerOAuthState>, String> {
        match self {
            Self::Postgres(pool) => {
                let row = sqlx::query(
                    "DELETE FROM tracker_oauth_states
                     WHERE state = $1 AND expires_at > NOW()
                     RETURNING state, profile_id, user_id, plugin_id, redirect_uri, expires_at",
                )
                .bind(state)
                .fetch_optional(pool)
                .await
                .map_err(|e| format!("take_tracker_oauth_state failed: {e}"))?;
                match row {
                    Some(r) => Ok(Some(TrackerOAuthState {
                        state: r.try_get("state").map_err(|e| e.to_string())?,
                        profile_id: r.try_get("profile_id").map_err(|e| e.to_string())?,
                        user_id: r.try_get("user_id").map_err(|e| e.to_string())?,
                        plugin_id: r.try_get("plugin_id").map_err(|e| e.to_string())?,
                        redirect_uri: r.try_get("redirect_uri").map_err(|e| e.to_string())?,
                        expires_at: r.try_get("expires_at").map_err(|e| e.to_string())?,
                    })),
                    None => Ok(None),
                }
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let now = OffsetDateTime::now_utc();
                let popped = lock.write().await.tracker_oauth_states.remove(state);
                Ok(popped.filter(|s| s.expires_at > now))
            }
        }
    }
}
