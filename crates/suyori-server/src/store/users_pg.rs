//! PostgreSQL persistence (with unit-test memory mirror) for user identity records.

use std::collections::BTreeSet;

use sqlx::Row;
#[cfg(test)]
use time::OffsetDateTime;
use uuid::Uuid;

use super::{DataStore, UserRecord};

impl DataStore {
    /// Upsert a user by `(identity_plugin_id, external_subject)` returning the stable `UserRecord`.
    #[allow(clippy::too_many_arguments)]
    pub async fn upsert_user(
        &self,
        identity_plugin_id: &str,
        external_subject: &str,
        username: &str,
        display_name: &str,
        email: &str,
        active: bool,
        roles: &BTreeSet<String>,
    ) -> Result<UserRecord, String> {
        let roles_vec: Vec<String> = roles.iter().cloned().collect();
        match self {
            Self::Postgres(pool) => {
                let candidate_id = Uuid::now_v7();
                let row = sqlx::query(
                    "INSERT INTO users (user_id, identity_plugin_id, external_subject, username, display_name, email, active, roles)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                     ON CONFLICT (identity_plugin_id, external_subject) DO UPDATE
                       SET username = EXCLUDED.username,
                           display_name = EXCLUDED.display_name,
                           email = EXCLUDED.email,
                           active = EXCLUDED.active,
                           roles = EXCLUDED.roles,
                           updated_at = NOW()
                     RETURNING user_id, identity_plugin_id, external_subject, username, display_name, email, active, roles",
                )
                .bind(candidate_id)
                .bind(identity_plugin_id)
                .bind(external_subject)
                .bind(username)
                .bind(display_name)
                .bind(email)
                .bind(active)
                .bind(&roles_vec)
                .fetch_one(pool)
                .await
                .map_err(|e| format!("upsert_user failed: {e}"))?;
                Ok(user_from_row(&row)?)
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let mut store = lock.write().await;
                if let Some(existing) = store.users.values_mut().find(|u| {
                    u.identity_plugin_id == identity_plugin_id
                        && u.external_subject == external_subject
                }) {
                    existing.username = username.to_owned();
                    existing.display_name = display_name.to_owned();
                    existing.email = email.to_owned();
                    existing.active = active;
                    existing.roles = roles.clone();
                    return Ok(existing.clone());
                }
                let rec = UserRecord {
                    user_id: Uuid::now_v7(),
                    identity_plugin_id: identity_plugin_id.to_owned(),
                    external_subject: external_subject.to_owned(),
                    username: username.to_owned(),
                    display_name: display_name.to_owned(),
                    email: email.to_owned(),
                    active,
                    roles: roles.clone(),
                };
                store.users.insert(rec.user_id, rec.clone());
                Ok(rec)
            }
        }
    }

    /// Look up a user by `(identity_plugin_id, external_subject)` (used by `scim_only` mode).
    pub async fn get_user_by_subject(
        &self,
        identity_plugin_id: &str,
        external_subject: &str,
    ) -> Result<Option<UserRecord>, String> {
        match self {
            Self::Postgres(pool) => {
                let row = sqlx::query(
                    "SELECT user_id, identity_plugin_id, external_subject, username, display_name, email, active, roles
                     FROM users WHERE identity_plugin_id = $1 AND external_subject = $2",
                )
                .bind(identity_plugin_id)
                .bind(external_subject)
                .fetch_optional(pool)
                .await
                .map_err(|e| format!("get_user_by_subject failed: {e}"))?;
                row.as_ref().map(user_from_row).transpose()
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let store = lock.read().await;
                Ok(store
                    .users
                    .values()
                    .find(|u| {
                        u.identity_plugin_id == identity_plugin_id
                            && u.external_subject == external_subject
                    })
                    .cloned())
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
                .map_err(|e| format!("get_user failed: {e}"))?;
                row.as_ref().map(user_from_row).transpose()
            }
            #[cfg(test)]
            Self::Memory(lock) => Ok(lock.read().await.users.get(&user_id).cloned()),
        }
    }

    /// Deactivate a user and immediately revoke all active sessions (used by inbound SCIM).
    pub async fn set_user_active_by_subject(
        &self,
        identity_plugin_id: &str,
        external_subject: &str,
        active: bool,
    ) -> Result<(), String> {
        match self {
            Self::Postgres(pool) => {
                let row = sqlx::query(
                    "UPDATE users SET active = $3, updated_at = NOW()
                     WHERE identity_plugin_id = $1 AND external_subject = $2
                     RETURNING user_id",
                )
                .bind(identity_plugin_id)
                .bind(external_subject)
                .bind(active)
                .fetch_optional(pool)
                .await
                .map_err(|e| format!("set_user_active failed: {e}"))?;
                if !active && let Some(r) = row {
                    let uid: Uuid = r.try_get("user_id").map_err(|e| e.to_string())?;
                    sqlx::query(
                        "UPDATE user_sessions SET revoked_at = NOW() WHERE user_id = $1 AND revoked_at IS NULL",
                    )
                    .bind(uid)
                    .execute(pool)
                    .await
                    .map_err(|e| format!("revoke sessions on deactivate failed: {e}"))?;
                }
                Ok(())
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let mut store = lock.write().await;
                let uid = store
                    .users
                    .values_mut()
                    .find(|u| {
                        u.identity_plugin_id == identity_plugin_id
                            && u.external_subject == external_subject
                    })
                    .map(|u| {
                        u.active = active;
                        u.user_id
                    });
                if !active && let Some(uid) = uid {
                    let now = OffsetDateTime::now_utc();
                    for sess in store.sessions.values_mut() {
                        if sess.user_id == uid && sess.revoked_at.is_none() {
                            sess.revoked_at = Some(now);
                        }
                    }
                }
                Ok(())
            }
        }
    }
}

fn user_from_row(row: &sqlx::postgres::PgRow) -> Result<UserRecord, String> {
    let roles_vec: Vec<String> = row.try_get("roles").unwrap_or_default();
    Ok(UserRecord {
        user_id: row.try_get("user_id").map_err(|e| e.to_string())?,
        identity_plugin_id: row
            .try_get("identity_plugin_id")
            .map_err(|e| e.to_string())?,
        external_subject: row.try_get("external_subject").map_err(|e| e.to_string())?,
        username: row.try_get("username").map_err(|e| e.to_string())?,
        display_name: row.try_get("display_name").map_err(|e| e.to_string())?,
        email: row.try_get("email").unwrap_or_default(),
        active: row.try_get("active").map_err(|e| e.to_string())?,
        roles: roles_vec.into_iter().collect(),
    })
}
