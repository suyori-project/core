//! OIDC sign-in and default profile creation under the same account lock as SCIM.

use sqlx::{PgConnection, Row};
use uuid::Uuid;

use super::{DataStore, NewSession, ProfileRecord, UserRecord, scim_pg};

/// Lock the account before calling this function. Never replace a chosen name,
/// preferences or an existing default on login, reactivation or group changes.
pub(super) async fn ensure_profile(
    conn: &mut PgConnection,
    user: &UserRecord,
) -> Result<(), sqlx::Error> {
    let profile = ProfileRecord::new(user.user_id, user.display_name.clone(), user.roles.clone());
    sqlx::query(
        "INSERT INTO profiles(profile_id,user_id,name,is_default,playback_prefs_json)
         SELECT $1,$2,$3,TRUE,$4 WHERE NOT EXISTS (SELECT FROM profiles WHERE user_id=$2)",
    )
    .bind(profile.profile_id)
    .bind(user.user_id)
    .bind(&profile.name)
    .bind(sqlx::types::Json(profile.preferences()))
    .execute(conn)
    .await?;
    Ok(())
}

impl DataStore {
    /// Both browser and device sign-ins use the current account and grants.
    /// A stale IdP response cannot overwrite a SCIM binding or revive a tombstone.
    pub(crate) async fn sign_in(
        &self,
        candidate: UserRecord,
        managed_only: bool,
        session: NewSession,
    ) -> Result<Option<UserRecord>, sqlx::Error> {
        match self {
            Self::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                let provider = &candidate.identity_plugin_id;
                if !scim_pg::ready(&mut tx, provider).await? {
                    return Ok(None);
                }
                if !managed_only {
                    sqlx::query(
                        "INSERT INTO users (user_id,identity_plugin_id,external_subject,
                                           username,display_name,email,active,roles)
                         VALUES ($1,$2,$3,$4,$5,$6,TRUE,$7)
                         ON CONFLICT (identity_plugin_id,external_subject) DO UPDATE
                          SET username=EXCLUDED.username,display_name=EXCLUDED.display_name,
                              email=EXCLUDED.email,roles=EXCLUDED.roles,updated_at=NOW()
                          WHERE users.active AND users.scim_id IS NULL",
                    )
                    .bind(candidate.user_id)
                    .bind(provider)
                    .bind(&candidate.external_subject)
                    .bind(&candidate.username)
                    .bind(&candidate.display_name)
                    .bind(&candidate.email)
                    .bind(candidate.roles.iter().collect::<Vec<_>>())
                    .execute(&mut *tx)
                    .await?;
                }

                let Some(row) = sqlx::query(
                    "SELECT user_id,identity_plugin_id,external_subject,username,display_name,email,active,roles
                     FROM users WHERE identity_plugin_id=$1 AND external_subject=$2 AND active
                       AND (NOT $3 OR scim_id IS NOT NULL) FOR UPDATE",
                )
                .bind(provider)
                .bind(&candidate.external_subject)
                .bind(managed_only)
                .fetch_optional(&mut *tx)
                .await? else {
                    return Ok(None);
                };
                let user = user_from_row(&row)?;
                ensure_profile(&mut tx, &user).await?;
                let grants = session.grants;
                sqlx::query(
                    "INSERT INTO user_sessions (
                        session_id, user_id, identity_plugin_id, access_token_hash,
                        refresh_token_hash, roles, idp_refresh_token_aead, idp_refresh_nonce,
                        expires_at, bearer_token_hash, bearer_expires_at
                     ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
                )
                .bind(session.session_id)
                .bind(user.user_id)
                .bind(provider)
                .bind(grants.cookie_hash)
                .bind(grants.refresh_hash)
                .bind(user.roles.iter().collect::<Vec<_>>())
                .bind(session.idp_refresh_token_aead)
                .bind(session.idp_refresh_nonce)
                .bind(grants.expires_at)
                .bind(grants.bearer_hash)
                .bind(grants.bearer_expires_at)
                .execute(&mut *tx)
                .await?;
                tx.commit().await?;
                Ok(Some(user))
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                if managed_only {
                    return Ok(None); // The directory requires PostgreSQL.
                }
                let mut data = lock.write().await;
                let mut user = candidate;
                if let Some(previous) = data.users.values().find(|u| {
                    u.identity_plugin_id == user.identity_plugin_id
                        && u.external_subject == user.external_subject
                }) {
                    if !previous.active {
                        return Ok(None);
                    }
                    user.user_id = previous.user_id;
                }
                data.users.insert(user.user_id, user.clone());
                if !data.profiles.values().any(|p| p.user_id == user.user_id) {
                    let mut profile = ProfileRecord::new(
                        user.user_id,
                        user.display_name.clone(),
                        user.roles.clone(),
                    );
                    profile.is_default = true;
                    data.profiles.insert(profile.profile_id, profile);
                }
                data.sessions.insert(
                    session.session_id,
                    super::SessionRecord {
                        session_id: session.session_id,
                        user_id: user.user_id,
                        grants: session.grants,
                        revoked_at: None,
                    },
                );
                Ok(Some(user))
            }
        }
    }

    /// Fetch user by primary UUID.
    pub async fn get_user(&self, user_id: Uuid) -> Result<Option<UserRecord>, String> {
        match self {
            Self::Postgres(pool) => {
                let row = sqlx::query(
                    "SELECT user_id, identity_plugin_id, external_subject, username, display_name, email, active, roles
                     FROM users WHERE user_id = $1",
                )
                .bind(user_id)
                .fetch_optional(pool)
                .await
                .map_err(|_| "account lookup failed")?;
                row.as_ref()
                    .map(user_from_row)
                    .transpose()
                    .map_err(|_| "account read failed".into())
            }
            #[cfg(test)]
            Self::Memory(lock) => Ok(lock.read().await.users.get(&user_id).cloned()),
        }
    }
}

pub(super) fn user_from_row(row: &sqlx::postgres::PgRow) -> Result<UserRecord, sqlx::Error> {
    let roles: Vec<String> = row.try_get("roles")?;
    Ok(UserRecord {
        user_id: row.try_get("user_id")?,
        identity_plugin_id: row.try_get("identity_plugin_id")?,
        external_subject: row.try_get("external_subject")?,
        username: row.try_get("username")?,
        display_name: row.try_get("display_name")?,
        email: row.try_get("email")?,
        active: row.try_get("active")?,
        roles: roles.into_iter().collect(),
    })
}
