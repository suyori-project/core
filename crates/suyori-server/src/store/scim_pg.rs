//! Serialize directory mutations across replicas and project account changes atomically.

use sqlx::{Connection, PgConnection, PgPool, Postgres, Transaction, pool::PoolConnection};
use uuid::Uuid;

use super::{
    UserRecord,
    users_pg::{ensure_profile, user_from_row},
};

/// A principal from the selected provider, with roles resolved by Core.
pub(crate) struct Account {
    pub resource_id: String,
    pub user: UserRecord,
}

/// Keep the same connection from the durable intent through remote dispatch and
/// projection. Closing on drop releases the session lock even on cancellation.
pub(crate) async fn lock(
    pool: &PgPool,
    provider: &str,
) -> Result<PoolConnection<Postgres>, sqlx::Error> {
    let mut conn = pool.acquire().await?;
    conn.close_on_drop();
    sqlx::query("SET lock_timeout='5s'")
        .execute(&mut *conn)
        .await?;
    sqlx::query("SELECT pg_advisory_lock(hashtextextended('suyori/scim/' || $1, 0))")
        .bind(provider)
        .execute(&mut *conn)
        .await?;
    Ok(conn)
}

/// Sign-in, rotation and overlapping session reads wait for any in-flight write.
/// An intent that outlives its writer blocks access until reconciliation succeeds.
pub(super) async fn ready(
    tx: &mut Transaction<'_, Postgres>,
    provider: &str,
) -> Result<bool, sqlx::Error> {
    sqlx::query("SET LOCAL lock_timeout='5s'")
        .execute(&mut **tx)
        .await?;
    sqlx::query("SELECT pg_advisory_xact_lock_shared(hashtextextended('suyori/scim/' || $1, 0))")
        .bind(provider)
        .execute(&mut **tx)
        .await?;
    Ok(pending(tx, provider).await? != Some(true))
}

pub(crate) async fn pending(
    conn: &mut PgConnection,
    provider: &str,
) -> Result<Option<bool>, sqlx::Error> {
    sqlx::query_scalar("SELECT pending FROM scim_projections WHERE identity_plugin_id=$1")
        .bind(provider)
        .fetch_optional(conn)
        .await
}

pub(crate) async fn mark_pending(
    conn: &mut PgConnection,
    provider: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO scim_projections (identity_plugin_id,pending) VALUES ($1,TRUE)
         ON CONFLICT (identity_plugin_id) DO UPDATE SET pending=TRUE",
    )
    .bind(provider)
    .execute(conn)
    .await?;
    Ok(())
}

/// A second live resource with the same subject would alias an existing account.
pub(crate) async fn bound(
    conn: &mut PgConnection,
    provider: &str,
    subject: &str,
) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT EXISTS(SELECT FROM users WHERE identity_plugin_id=$1 AND external_subject=$2
                                             AND scim_id IS NOT NULL)",
    )
    .bind(provider)
    .bind(subject)
    .fetch_one(conn)
    .await
}

async fn project(conn: &mut PgConnection, account: &Account) -> Result<Uuid, sqlx::Error> {
    let user = &account.user;
    let row = sqlx::query(
        "INSERT INTO users (user_id,identity_plugin_id,external_subject,username,display_name,
                            email,active,roles,scim_id)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
         ON CONFLICT (identity_plugin_id,external_subject) DO UPDATE
            SET username=EXCLUDED.username,display_name=EXCLUDED.display_name,
                email=EXCLUDED.email,active=EXCLUDED.active,roles=EXCLUDED.roles,
                scim_id=EXCLUDED.scim_id,updated_at=NOW()
            WHERE users.scim_id IS NULL OR users.scim_id=EXCLUDED.scim_id
         RETURNING user_id,identity_plugin_id,external_subject,username,display_name,email,active,roles",
    )
    .bind(user.user_id)
    .bind(&user.identity_plugin_id)
    .bind(&user.external_subject)
    .bind(&user.username)
    .bind(&user.display_name)
    .bind(&user.email)
    .bind(user.active)
    .bind(user.roles.iter().collect::<Vec<_>>())
    .bind(&account.resource_id)
    .fetch_one(&mut *conn)
    .await?;
    let stored = user_from_row(&row)?;
    ensure_profile(conn, &stored).await?;
    Ok(stored.user_id)
}

pub(crate) enum Projection<'a> {
    Changes { deleted: &'a [String] },
    Directory,
}

/// Apply the entire batch or leave the intent for the next authenticated request.
/// Only live SCIM bindings in this provider can disappear during a directory scan.
pub(crate) async fn apply(
    conn: &mut PgConnection,
    provider: &str,
    accounts: &[Account],
    projection: Projection<'_>,
) -> Result<(), sqlx::Error> {
    let mut tx = conn.begin().await?;
    let mut changed = Vec::with_capacity(accounts.len());
    for account in accounts {
        changed.push(project(&mut tx, account).await?);
    }
    let removed: Vec<Uuid> = match projection {
        Projection::Changes { deleted } => {
            sqlx::query_scalar(
                "UPDATE users SET active=FALSE,scim_id=NULL,roles='{}',updated_at=NOW()
                 WHERE identity_plugin_id=$1 AND external_subject=ANY($2) RETURNING user_id",
            )
            .bind(provider)
            .bind(deleted)
            .fetch_all(&mut *tx)
            .await?
        }
        Projection::Directory => {
            sqlx::query_scalar(
                "UPDATE users SET active=FALSE,scim_id=NULL,roles='{}',updated_at=NOW()
                 WHERE identity_plugin_id=$1 AND scim_id IS NOT NULL AND user_id<>ALL($2)
                 RETURNING user_id",
            )
            .bind(provider)
            .bind(&changed)
            .fetch_all(&mut *tx)
            .await?
        }
    };
    changed.extend(removed);
    sqlx::query(
        "UPDATE user_sessions s SET roles=u.roles
         FROM users u WHERE s.user_id=u.user_id AND u.user_id=ANY($1) AND u.active
           AND s.revoked_at IS NULL AND s.roles IS DISTINCT FROM u.roles",
    )
    .bind(&changed)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "UPDATE user_sessions s
            SET revoked_at=COALESCE(s.revoked_at,NOW()),refresh_token_hash=NULL,roles='{}',
                idp_refresh_token_aead=NULL,idp_refresh_nonce=NULL
         FROM users u WHERE s.user_id=u.user_id AND u.user_id=ANY($1) AND NOT u.active",
    )
    .bind(&changed)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "INSERT INTO scim_projections (identity_plugin_id,pending) VALUES ($1,FALSE)
         ON CONFLICT (identity_plugin_id) DO UPDATE SET pending=FALSE",
    )
    .bind(provider)
    .execute(&mut *tx)
    .await?;
    tx.commit().await
}
