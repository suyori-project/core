//! Revocable browser sessions, short-lived bearer tokens and single-use refresh.

use super::DataStore;
use std::collections::BTreeSet;
use time::OffsetDateTime;
use uuid::Uuid;

/// Credentials persisted together at sign-in and replaced in one conditional write.
#[derive(Debug, Clone)]
pub(crate) struct SessionGrants {
    pub cookie_hash: Vec<u8>,
    pub bearer_hash: Vec<u8>,
    pub refresh_hash: Vec<u8>,
    pub bearer_expires_at: OffsetDateTime,
    pub expires_at: OffsetDateTime,
}

/// Session data stored on initial sign-in.
#[derive(Debug, Clone)]
pub(crate) struct SessionRecord {
    pub session_id: Uuid,
    pub user_id: Uuid,
    pub identity_plugin_id: String,
    pub grants: SessionGrants,
    pub roles: BTreeSet<String>,
    pub idp_refresh_token_aead: Option<Vec<u8>>,
    pub idp_refresh_nonce: Option<Vec<u8>>,
    #[cfg(test)]
    pub revoked_at: Option<OffsetDateTime>,
}

/// Only the identifiers are needed to resolve the account and its current permissions.
pub(crate) struct ActiveSession {
    pub session_id: Uuid,
    pub user_id: Uuid,
}

pub(crate) enum Credential {
    Cookie,
    Bearer,
    Refresh,
}

impl DataStore {
    /// Persist a newly created user session.
    pub(crate) async fn create_session(&self, session: SessionRecord) -> Result<(), String> {
        match self {
            Self::Postgres(pool) => {
                let roles_vec: Vec<String> = session.roles.into_iter().collect();
                let grants = session.grants;
                sqlx::query(
                    "INSERT INTO user_sessions (
                        session_id, user_id, identity_plugin_id, access_token_hash,
                        refresh_token_hash, roles, idp_refresh_token_aead, idp_refresh_nonce,
                        expires_at, bearer_token_hash, bearer_expires_at
                     ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
                )
                .bind(session.session_id)
                .bind(session.user_id)
                .bind(session.identity_plugin_id)
                .bind(grants.cookie_hash)
                .bind(grants.refresh_hash)
                .bind(roles_vec)
                .bind(session.idp_refresh_token_aead)
                .bind(session.idp_refresh_nonce)
                .bind(grants.expires_at)
                .bind(grants.bearer_hash)
                .bind(grants.bearer_expires_at)
                .execute(pool)
                .await
                .map_err(|_| "create_session failed")?;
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

    /// Legacy sessions have no separate bearer until their next successful rotation.
    pub(crate) async fn active_session(
        &self,
        kind: Credential,
        hash: &[u8],
    ) -> Result<Option<ActiveSession>, String> {
        match self {
            Self::Postgres(pool) => {
                let query = match kind {
                    Credential::Cookie =>
                        "SELECT session_id, user_id FROM user_sessions
                         WHERE access_token_hash = $1 AND revoked_at IS NULL AND expires_at > NOW()",
                    Credential::Bearer =>
                        "SELECT session_id, user_id FROM user_sessions
                         WHERE revoked_at IS NULL AND expires_at > NOW() AND
                            ((bearer_token_hash = $1 AND bearer_expires_at > NOW())
                              OR (bearer_token_hash IS NULL AND access_token_hash = $1))",
                    Credential::Refresh =>
                        "SELECT session_id, user_id FROM user_sessions
                         WHERE refresh_token_hash = $1 AND revoked_at IS NULL AND expires_at > NOW()",
                };
                let row = sqlx::query_as::<_, (Uuid, Uuid)>(query)
                    .bind(hash)
                    .fetch_optional(pool)
                    .await
                    .map_err(|_| "session lookup failed")?;
                Ok(row.map(|(session_id, user_id)| ActiveSession {
                    session_id,
                    user_id,
                }))
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let now = OffsetDateTime::now_utc();
                let store = lock.read().await;
                Ok(store
                    .sessions
                    .values()
                    .find(|s| {
                        s.revoked_at.is_none()
                            && s.grants.expires_at > now
                            && match kind {
                                Credential::Cookie => s.grants.cookie_hash == hash,
                                Credential::Bearer => {
                                    s.grants.bearer_hash == hash && s.grants.bearer_expires_at > now
                                }
                                Credential::Refresh => s.grants.refresh_hash == hash,
                            }
                    })
                    .map(|s| ActiveSession {
                        session_id: s.session_id,
                        user_id: s.user_id,
                    }))
            }
        }
    }

    /// Consume the refresh token and replace every credential atomically across replicas.
    pub(crate) async fn rotate_session_tokens(
        &self,
        session_id: Uuid,
        previous_refresh_hash: &[u8],
        grants: SessionGrants,
    ) -> Result<bool, String> {
        match self {
            Self::Postgres(pool) => {
                let result = sqlx::query(
                    "UPDATE user_sessions
                     SET access_token_hash = $2, refresh_token_hash = $3, expires_at = $4,
                         bearer_token_hash = $6, bearer_expires_at = $7, last_seen_at = NOW()
                     WHERE session_id = $1 AND revoked_at IS NULL
                         AND expires_at > NOW() AND refresh_token_hash = $5
                         AND EXISTS (SELECT 1 FROM users u WHERE u.user_id = user_sessions.user_id AND u.active)",
                )
                .bind(session_id)
                .bind(grants.cookie_hash)
                .bind(grants.refresh_hash)
                .bind(grants.expires_at)
                .bind(previous_refresh_hash)
                .bind(grants.bearer_hash)
                .bind(grants.bearer_expires_at)
                .execute(pool)
                .await
                .map_err(|_| "could not rotate session")?;
                Ok(result.rows_affected() == 1)
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let mut store = lock.write().await;
                if let Some(session) = store.sessions.get_mut(&session_id)
                    && session.grants.refresh_hash == previous_refresh_hash
                    && session.revoked_at.is_none()
                    && session.grants.expires_at > OffsetDateTime::now_utc()
                {
                    session.grants = grants;
                    return Ok(true);
                }
                Ok(false)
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
