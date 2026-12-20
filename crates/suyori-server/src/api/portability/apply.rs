//! Bulk writes within the transaction that owns the validated plan.
//! Neither a restore nor its replay enqueues tracker, webhook or presence work.
use super::merge::Plan;
use super::{Error, conflict, db};
use serde::Serialize;
use sqlx::{PgConnection, types::Json};
use uuid::Uuid;

const PROFILES:&str="INSERT INTO profiles(profile_id,user_id,name,is_default,default_domain,created_at,updated_at)
    SELECT i.profile_id,u.user_id,i.name,i.is_default,i.default_domain,i.created_at,i.updated_at
    FROM jsonb_to_recordset($1) AS i(profile_id uuid,name text,is_default bool,default_domain text,
      created_at timestamptz,updated_at timestamptz) JOIN users u ON u.user_id=$2 AND u.active
    ON CONFLICT(profile_id) DO UPDATE SET name=EXCLUDED.name,is_default=EXCLUDED.is_default,
       default_domain=EXCLUDED.default_domain,created_at=EXCLUDED.created_at,updated_at=EXCLUDED.updated_at
    WHERE profiles.user_id=$2";

// Existing consent, including a currently unavailable destination, stays
// under the receiving owner's control. New profiles always start private.
const PREFERENCES: &str = "UPDATE profiles p
    SET playback_prefs_json=p.playback_prefs_json || (v-'profile_id')
    FROM jsonb_array_elements($1) AS items(v)
    WHERE p.profile_id=(v->>'profile_id')::uuid AND p.user_id=$2";

const ENTRIES:&str="INSERT INTO library_entries(profile_id,canonical_media_id,status,progress_count,
      rewatch_count,score_normalized,started_at,completed_at,last_watched_at,notes,is_private,updated_at)
    SELECT i.* FROM jsonb_to_recordset($1) AS i(profile_id uuid,canonical_media_id uuid,
      status text,progress_count int,rewatch_count int,score_normalized int,started_at timestamptz,
      completed_at timestamptz,last_watched_at timestamptz,notes text,is_private bool,updated_at timestamptz)
    JOIN profiles p ON p.profile_id=i.profile_id AND p.user_id=$2
    ON CONFLICT(profile_id,canonical_media_id) DO UPDATE SET
      status=EXCLUDED.status,progress_count=EXCLUDED.progress_count,rewatch_count=EXCLUDED.rewatch_count,
      score_normalized=EXCLUDED.score_normalized,started_at=EXCLUDED.started_at,completed_at=EXCLUDED.completed_at,
      last_watched_at=EXCLUDED.last_watched_at,notes=EXCLUDED.notes,is_private=EXCLUDED.is_private,updated_at=EXCLUDED.updated_at";

const LISTS: &str = "UPDATE library_entries l SET custom_lists=i.custom_lists
    FROM jsonb_to_recordset($1) AS i(profile_id uuid,canonical_media_id uuid,custom_lists text[])
    JOIN profiles p ON p.profile_id=i.profile_id AND p.user_id=$2
    WHERE l.profile_id=i.profile_id AND l.canonical_media_id=i.canonical_media_id";

const WATCHED:&str="INSERT INTO watched_episodes(profile_id,canonical_media_id,canonical_episode_id,completed,watched_at)
    SELECT i.* FROM jsonb_to_recordset($1) AS i(profile_id uuid,canonical_media_id uuid,canonical_episode_id uuid,
      completed bool,watched_at timestamptz)
    JOIN profiles p ON p.profile_id=i.profile_id AND p.user_id=$2
    JOIN canonical_episodes e ON i.canonical_episode_id=e.canonical_episode_id AND e.canonical_media_id=i.canonical_media_id
    ON CONFLICT(profile_id,canonical_episode_id) DO UPDATE SET
      completed=EXCLUDED.completed,watched_at=EXCLUDED.watched_at
    WHERE watched_episodes.canonical_media_id=EXCLUDED.canonical_media_id";

const EPISODE_PROGRESS:&str="UPDATE watched_episodes w SET position_seconds=i.position_seconds,
      duration_seconds=i.duration_seconds,watched_at=i.recorded_at
    FROM jsonb_to_recordset($1) AS i(profile_id uuid,canonical_media_id uuid,canonical_episode_id uuid,
      position_seconds float8,duration_seconds float8,recorded_at timestamptz)
    JOIN profiles p ON p.profile_id=i.profile_id AND p.user_id=$2
    WHERE w.profile_id=i.profile_id AND w.canonical_media_id=i.canonical_media_id
      AND w.canonical_episode_id=i.canonical_episode_id";

const TITLE_PROGRESS:&str="INSERT INTO playback_progress(profile_id,canonical_media_id,position_seconds,duration_seconds,recorded_at)
    SELECT i.* FROM jsonb_to_recordset($1) AS i(profile_id uuid,canonical_media_id uuid,
      position_seconds float8,duration_seconds float8,recorded_at timestamptz)
    JOIN profiles p ON p.profile_id=i.profile_id AND p.user_id=$2
    ON CONFLICT(profile_id,canonical_media_id) DO UPDATE SET
      position_seconds=EXCLUDED.position_seconds,duration_seconds=EXCLUDED.duration_seconds,recorded_at=EXCLUDED.recorded_at";

async fn batch<T: Serialize + Sync>(
    conn: &mut PgConnection,
    user: Uuid,
    stmt: &str,
    values: &[T],
) -> Result<(), Error> {
    for rows in values.chunks(512) {
        let applied = sqlx::query(stmt)
            .bind(Json(rows))
            .bind(user)
            .execute(&mut *conn)
            .await
            .map_err(db)?;
        if applied.rows_affected() != rows.len() as u64 {
            return Err(conflict());
        }
    }
    Ok(())
}

impl Plan {
    pub(super) async fn apply(&self, conn: &mut PgConnection) -> Result<(), Error> {
        let user = self.user;
        if let Some(prior) = self.unset_default {
            sqlx::query("UPDATE profiles SET is_default=false WHERE profile_id=$1 AND user_id=$2")
                .bind(prior)
                .bind(user)
                .execute(&mut *conn)
                .await
                .map_err(db)?;
        }
        let data = &self.writes;
        batch(conn, user, PROFILES, &data.profiles).await?;
        batch(conn, user, PREFERENCES, &data.preferences).await?;
        self.catalog.apply(conn).await?;
        batch(conn, user, ENTRIES, &data.entries).await?;
        batch(conn, user, LISTS, &data.lists).await?;
        batch(conn, user, WATCHED, &data.watched).await?;
        let (episodes, titles): (Vec<_>, Vec<_>) = data
            .progress
            .iter()
            .partition(|p| p.canonical_episode_id.is_some());
        batch(conn, user, EPISODE_PROGRESS, &episodes).await?;
        batch(conn, user, TITLE_PROGRESS, &titles).await?;
        Ok(())
    }
}
