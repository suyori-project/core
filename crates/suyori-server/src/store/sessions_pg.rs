//! Revocable browser sessions, short-lived bearer tokens and single-use refresh.

use super::{DataStore, UserRecord, scim_pg, users_pg::user_from_row};
use sqlx::Row;
use time::OffsetDateTime;
use uuid::Uuid;

/// Credentials persisted together at sign-in and replaced in one conditional write.
#[cfg_attr(test, derive(Debug))]
pub(crate) struct SessionGrants {
    pub cookie_hash: Vec<u8>,
    pub bearer_hash: Vec<u8>,
    pub refresh_hash: Vec<u8>,
    pub bearer_expires_at: OffsetDateTime,
    pub expires_at: OffsetDateTime,
}

pub(crate) struct NewSession {
    pub session_id: Uuid,
    pub grants: SessionGrants,
    pub idp_refresh_token_aead: Option<Vec<u8>>,
    pub idp_refresh_nonce: Option<Vec<u8>>,
}

#[cfg(test)]
#[derive(Debug)]
pub(super) struct SessionRecord {
    pub session_id: Uuid,
    pub user_id: Uuid,
    pub grants: SessionGrants,
    pub revoked_at: Option<OffsetDateTime>,
}

pub(crate) struct ActiveSession {
    pub session_id: Uuid,
    pub user: UserRecord,
}

pub(crate) enum Credential {
    Cookie,
    Bearer,
    Refresh,
}

impl DataStore {
    /// Fetch the session and current account permissions in a single snapshot.
    /// Legacy sessions have no separate bearer until their next successful rotation.
    pub(crate) async fn active_session(
        &self,
        kind: Credential,
        hash: &[u8],
        managed_only: bool,
    ) -> Result<Option<ActiveSession>, sqlx::Error> {
        match self {
            Self::Postgres(pool) => {
                // The transaction may have waited for a directory update. Check
                // the deadline at the new statement, after any provider lock.
                let credential = match kind {
                    Credential::Cookie => "s.access_token_hash=$1",
                    Credential::Bearer => {
                        "((s.bearer_token_hash=$1 AND s.bearer_expires_at>statement_timestamp())
                          OR (s.bearer_token_hash IS NULL AND s.access_token_hash=$1))"
                    }
                    Credential::Refresh => "s.refresh_token_hash=$1",
                };
                let query = format!(
                    "SELECT s.session_id,u.user_id,u.identity_plugin_id,u.external_subject,
                            u.username,u.display_name,u.email,u.active,u.roles,
                            COALESCE(p.pending,FALSE) AS pending
                     FROM user_sessions s JOIN users u USING (user_id,identity_plugin_id)
                     LEFT JOIN scim_projections p ON p.identity_plugin_id=u.identity_plugin_id
                     WHERE {credential} AND s.revoked_at IS NULL AND s.expires_at>statement_timestamp() AND u.active
                       AND (NOT $2 OR u.scim_id IS NOT NULL)"
                );
                let Some(mut row) = sqlx::query(&query)
                    .bind(hash)
                    .bind(managed_only)
                    .fetch_optional(pool)
                    .await?
                else {
                    return Ok(None);
                };
                if row.try_get::<bool, _>("pending")? {
                    // Only an overlapping write needs to wait. Recheck both credentials
                    // and roles after the writer releases the provider lock.
                    let mut tx = pool.begin().await?;
                    if !scim_pg::ready(&mut tx, row.try_get("identity_plugin_id")?).await? {
                        return Ok(None);
                    }
                    let Some(fresh) = sqlx::query(&query)
                        .bind(hash)
                        .bind(managed_only)
                        .fetch_optional(&mut *tx)
                        .await?
                    else {
                        return Ok(None);
                    };
                    tx.commit().await?;
                    row = fresh;
                }
                Ok(Some(ActiveSession {
                    session_id: row.try_get("session_id")?,
                    user: user_from_row(&row)?,
                }))
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                if managed_only {
                    return Ok(None);
                }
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
                    .and_then(|s| {
                        let user = store.users.get(&s.user_id)?.clone();
                        user.active.then_some(ActiveSession {
                            session_id: s.session_id,
                            user,
                        })
                    }))
            }
        }
    }

    /// Consume a refresh token once and return the current account in the same transaction.
    pub(crate) async fn rotate_session_tokens(
        &self,
        active: ActiveSession,
        previous_refresh_hash: &[u8],
        grants: SessionGrants,
    ) -> Result<Option<UserRecord>, sqlx::Error> {
        match self {
            Self::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                if !scim_pg::ready(&mut tx, &active.user.identity_plugin_id).await? {
                    return Ok(None);
                }
                let row = sqlx::query(
                    "UPDATE user_sessions s
                     SET access_token_hash=$2,refresh_token_hash=$3,expires_at=$4,
                         bearer_token_hash=$6,bearer_expires_at=$7,last_seen_at=NOW(),roles=u.roles
                     FROM users u WHERE s.session_id=$1 AND s.revoked_at IS NULL
                         AND s.expires_at>statement_timestamp() AND s.refresh_token_hash=$5
                         AND u.user_id=s.user_id AND u.identity_plugin_id=s.identity_plugin_id AND u.active
                     RETURNING u.user_id,u.identity_plugin_id,u.external_subject,u.username,
                               u.display_name,u.email,u.active,u.roles",
                )
                .bind(active.session_id)
                .bind(grants.cookie_hash)
                .bind(grants.refresh_hash)
                .bind(grants.expires_at)
                .bind(previous_refresh_hash)
                .bind(grants.bearer_hash)
                .bind(grants.bearer_expires_at)
                .fetch_optional(&mut *tx)
                .await?;
                let user = row.as_ref().map(user_from_row).transpose()?;
                tx.commit().await?;
                Ok(user)
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let mut store = lock.write().await;
                if let Some(user) = store.users.get(&active.user.user_id).cloned()
                    && user.active
                    && let Some(session) = store.sessions.get_mut(&active.session_id)
                    && session.grants.refresh_hash == previous_refresh_hash
                    && session.revoked_at.is_none()
                    && session.grants.expires_at > OffsetDateTime::now_utc()
                {
                    session.grants = grants;
                    return Ok(Some(user));
                }
                Ok(None)
            }
        }
    }

    /// Revoke a session cleanly on logout.
    pub async fn revoke_session(&self, session_id: Uuid) -> Result<(), String> {
        match self {
            Self::Postgres(pool) => {
                sqlx::query("UPDATE user_sessions SET revoked_at=NOW(),refresh_token_hash=NULL,
                               idp_refresh_token_aead=NULL,idp_refresh_nonce=NULL WHERE session_id=$1")
                    .bind(session_id)
                    .execute(pool)
                    .await
                    .map_err(|_| "session revocation failed")?;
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
