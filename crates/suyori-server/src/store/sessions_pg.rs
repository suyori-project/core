//! Revocable user sessions and single-use refresh token rotation.

use super::{DataStore, SessionRecord};
use sqlx::Row;
use time::OffsetDateTime;
use uuid::Uuid;

impl DataStore {
    /// Persist a newly created user session.
    pub async fn create_session(&self, session: SessionRecord) -> Result<(), String> {
        let roles_vec: Vec<String> = session.roles.iter().cloned().collect();
        match self {
            Self::Postgres(pool) => {
                sqlx::query(
                    "INSERT INTO user_sessions (
                        session_id, user_id, identity_plugin_id, access_token_hash,
                        refresh_token_hash, roles, idp_refresh_token_aead, idp_refresh_nonce, expires_at
                     ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
                )
                .bind(session.session_id)
                .bind(session.user_id)
                .bind(&session.identity_plugin_id)
                .bind(&session.access_token_hash)
                .bind(&session.refresh_token_hash)
                .bind(&roles_vec)
                .bind(&session.idp_refresh_token_aead)
                .bind(&session.idp_refresh_nonce)
                .bind(session.expires_at)
                .execute(pool)
                .await
                .map_err(|e| format!("create_session failed: {e}"))?;
                Ok(())
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                lock.write()
                    .await
                    .sessions
                    .insert(session.session_id, session);
                Ok(())
            }
        }
    }

    /// Look up an active (non-revoked, unexpired) session by SHA-256 access token hash.
    pub async fn get_active_session_by_access_hash(
        &self,
        access_hash: &[u8],
    ) -> Result<Option<SessionRecord>, String> {
        match self {
            Self::Postgres(pool) => {
                let row = sqlx::query(
                    "SELECT session_id, user_id, identity_plugin_id, access_token_hash,
                            refresh_token_hash, roles, idp_refresh_token_aead, idp_refresh_nonce,
                            expires_at, revoked_at
                     FROM user_sessions
                     WHERE access_token_hash = $1 AND revoked_at IS NULL AND expires_at > NOW()",
                )
                .bind(access_hash)
                .fetch_optional(pool)
                .await
                .map_err(|e| format!("get_active_session_by_access_hash failed: {e}"))?;
                row.as_ref().map(session_from_row).transpose()
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let now = OffsetDateTime::now_utc();
                let store = lock.read().await;
                Ok(store
                    .sessions
                    .values()
                    .find(|s| {
                        s.access_token_hash == access_hash
                            && s.revoked_at.is_none()
                            && s.expires_at > now
                    })
                    .cloned())
            }
        }
    }

    /// Look up an active session by SHA-256 refresh token hash.
    pub async fn get_active_session_by_refresh_hash(
        &self,
        refresh_hash: &[u8],
    ) -> Result<Option<SessionRecord>, String> {
        match self {
            Self::Postgres(pool) => {
                let row = sqlx::query(
                    "SELECT session_id, user_id, identity_plugin_id, access_token_hash,
                            refresh_token_hash, roles, idp_refresh_token_aead, idp_refresh_nonce,
                            expires_at, revoked_at
                     FROM user_sessions
                     WHERE refresh_token_hash = $1 AND revoked_at IS NULL AND expires_at > NOW()",
                )
                .bind(refresh_hash)
                .fetch_optional(pool)
                .await
                .map_err(|e| format!("get_active_session_by_refresh_hash failed: {e}"))?;
                row.as_ref().map(session_from_row).transpose()
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let store = lock.read().await;
                Ok(store
                    .sessions
                    .values()
                    .find(|s| {
                        s.refresh_token_hash.as_deref() == Some(refresh_hash)
                            && s.revoked_at.is_none()
                            && s.expires_at > OffsetDateTime::now_utc()
                    })
                    .cloned())
            }
        }
    }

    /// Rotate access/refresh token hashes and extend expiry on an active session.
    pub async fn rotate_session_tokens(
        &self,
        session_id: Uuid,
        previous_refresh_hash: Vec<u8>,
        new_access_hash: Vec<u8>,
        new_refresh_hash: Vec<u8>,
        new_expires_at: OffsetDateTime,
    ) -> Result<(), String> {
        match self {
            Self::Postgres(pool) => {
                let result = sqlx::query(
                    "UPDATE user_sessions
                     SET access_token_hash = $2,
                         refresh_token_hash = $3,
                         expires_at = $4,
                         last_seen_at = NOW()
                     WHERE session_id = $1 AND revoked_at IS NULL AND expires_at > NOW() AND refresh_token_hash = $5",
                )
                .bind(session_id)
                .bind(&new_access_hash)
                .bind(&new_refresh_hash)
                .bind(new_expires_at)
                .bind(&previous_refresh_hash)
                .execute(pool)
                .await
                .map_err(|_| "could not rotate session")?;
                if result.rows_affected() != 1 {
                    return Err("inactive session".into());
                }
                Ok(())
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                if let Some(sess) = lock.write().await.sessions.get_mut(&session_id)
                    && sess.refresh_token_hash.as_ref() == Some(&previous_refresh_hash)
                    && sess.revoked_at.is_none()
                    && sess.expires_at > OffsetDateTime::now_utc()
                {
                    sess.access_token_hash = new_access_hash;
                    sess.refresh_token_hash = Some(new_refresh_hash);
                    sess.expires_at = new_expires_at;
                } else {
                    return Err("inactive session".into());
                }
                Ok(())
            }
        }
    }

    /// Revoke a session cleanly on logout.
    pub async fn revoke_session(&self, session_id: Uuid) -> Result<(), String> {
        match self {
            Self::Postgres(pool) => {
                sqlx::query("UPDATE user_sessions SET revoked_at = NOW() WHERE session_id = $1")
                    .bind(session_id)
                    .execute(pool)
                    .await
                    .map_err(|e| format!("revoke_session failed: {e}"))?;
                Ok(())
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                if let Some(sess) = lock.write().await.sessions.get_mut(&session_id) {
                    sess.revoked_at = Some(OffsetDateTime::now_utc());
                }
                Ok(())
            }
        }
    }
}

fn session_from_row(row: &sqlx::postgres::PgRow) -> Result<SessionRecord, String> {
    let roles_vec: Vec<String> = row.try_get("roles").unwrap_or_default();
    Ok(SessionRecord {
        session_id: row.try_get("session_id").map_err(|e| e.to_string())?,
        user_id: row.try_get("user_id").map_err(|e| e.to_string())?,
        identity_plugin_id: row
            .try_get("identity_plugin_id")
            .map_err(|e| e.to_string())?,
        access_token_hash: row
            .try_get("access_token_hash")
            .map_err(|e| e.to_string())?,
        refresh_token_hash: row
            .try_get("refresh_token_hash")
            .map_err(|e| e.to_string())?,
        roles: roles_vec.into_iter().collect(),
        idp_refresh_token_aead: row
            .try_get("idp_refresh_token_aead")
            .map_err(|e| e.to_string())?,
        idp_refresh_nonce: row
            .try_get("idp_refresh_nonce")
            .map_err(|e| e.to_string())?,
        expires_at: row.try_get("expires_at").map_err(|e| e.to_string())?,
        revoked_at: row.try_get("revoked_at").map_err(|e| e.to_string())?,
    })
}
