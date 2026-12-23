//! Export an allowlist of owned durable data at a single PostgreSQL snapshot.
//! Never serialize raw preferences, user rows, serving URLs or linked accounts.
use super::{Error, db, denied, limit};
use sqlx::PgConnection;
use suyori_domain::export::{MAX_LINE, Records};
use time::OffsetDateTime;
use tokio_stream::StreamExt;
use uuid::Uuid;

pub(super) struct Snapshot {
    pub rows: Records,
    pub as_of: OffsetDateTime,
}

const OWNED:&str = "WITH owned AS (
    SELECT p.profile_id,p.name,p.is_default,p.default_domain,p.created_at,p.updated_at,p.playback_prefs_json
    FROM profiles p JOIN users u ON u.user_id=p.user_id
    WHERE p.user_id=$1 AND u.active AND ($2::uuid[] IS NULL OR p.profile_id=ANY($2))
)";

const PROFILES: &str = "SELECT profile_id,name,is_default,default_domain,created_at,updated_at
    FROM owned";

const PREFS:&str = "SELECT profile_id,
    COALESCE(playback_prefs_json->'preferred_audio_languages','[]'::jsonb) preferred_audio_languages,
    COALESCE(playback_prefs_json->'preferred_subtitle_languages','[]'::jsonb) preferred_subtitle_languages,
    COALESCE(playback_prefs_json->'auto_skip_intro','false'::jsonb) auto_skip_intro,
    COALESCE(playback_prefs_json->'auto_skip_outro','false'::jsonb) auto_skip_outro,
    COALESCE(playback_prefs_json->'prefer_original_audio','false'::jsonb) prefer_original_audio,
    CASE WHEN playback_prefs_json->>'stream_selection_mode' IN ('auto_best','always_choose')
         THEN playback_prefs_json->>'stream_selection_mode'
         ELSE 'auto_best' END stream_selection_mode
    FROM owned";

const MEDIA:&str = "WITH used AS (
    SELECT l.canonical_media_id FROM library_entries l JOIN owned USING(profile_id)
    UNION SELECT w.canonical_media_id FROM watched_episodes w JOIN owned USING(profile_id)
    UNION SELECT p.canonical_media_id FROM playback_progress p JOIN owned USING(profile_id)
), episode_refs AS (
    SELECT DISTINCT w.canonical_episode_id FROM watched_episodes w JOIN owned USING(profile_id)
)
SELECT m.canonical_id AS canonical_media_id, m.domain, m.primary_title, m.anime_format,
    m.release_year, m.total_episodes, m.runtime_seconds,
    COALESCE((SELECT jsonb_agg(jsonb_build_object('provider',a.provider,'value',a.external_value)
               ORDER BY a.provider COLLATE \"C\",a.external_value COLLATE \"C\")
              FROM media_external_ids a WHERE a.canonical_id=m.canonical_id AND a.domain=m.domain),'[]') external_ids,
    COALESCE((SELECT jsonb_agg(jsonb_build_object(
             'canonical_episode_id',e.canonical_episode_id,'kind',e.kind,
             'season_number',e.season_number,'episode_number',e.episode_number,
             'absolute_number',e.absolute_number,'runtime_seconds',e.runtime_seconds)
             ORDER BY e.canonical_episode_id)
          FROM canonical_episodes e JOIN episode_refs USING(canonical_episode_id)
          WHERE e.canonical_media_id=m.canonical_id),'[]') episodes
    FROM canonical_media m JOIN used r ON m.canonical_id=r.canonical_media_id";

const ENTRIES: &str = "SELECT l.profile_id,l.canonical_media_id,l.status,l.progress_count,
    l.rewatch_count,l.score_normalized,l.started_at,l.completed_at,l.last_watched_at,l.notes,
    l.is_private,l.updated_at FROM library_entries l JOIN owned USING(profile_id)";

const WATCHED: &str = "SELECT w.profile_id,w.canonical_media_id,w.canonical_episode_id,
    w.completed,w.watched_at FROM watched_episodes w JOIN owned USING(profile_id)";

const PROGRESS: &str = "SELECT w.profile_id,w.canonical_media_id,w.canonical_episode_id,
    w.position_seconds,w.duration_seconds,w.watched_at recorded_at
    FROM watched_episodes w JOIN owned USING(profile_id)
    UNION ALL
    SELECT p.profile_id,p.canonical_media_id,NULL::uuid,p.position_seconds,p.duration_seconds,
    p.recorded_at FROM playback_progress p JOIN owned USING(profile_id)";

const LISTS: &str = "SELECT l.profile_id,l.canonical_media_id,l.custom_lists
    FROM library_entries l JOIN owned USING(profile_id)";

/// The same projection supplies existing records for import comparisons.
/// Limit the row before sending it to Rust, then bound the complete snapshot.
pub(super) async fn capture(
    conn: &mut PgConnection,
    user: Uuid,
    profiles: Option<&[Uuid]>,
) -> Result<Snapshot, Error> {
    sqlx::query("SET LOCAL TIME ZONE 'UTC'")
        .execute(&mut *conn)
        .await
        .map_err(db)?;
    let owner = sqlx::query_scalar::<_, bool>("SELECT active FROM users WHERE user_id=$1")
        .bind(user)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db)?;
    if owner != Some(true) {
        return Err(denied());
    }
    let mut as_of = OffsetDateTime::UNIX_EPOCH;
    let mut rows = Records::default();
    for (name, projection, order, stamp) in [
        ("profiles", PROFILES, "profile_id", "updated_at"),
        (
            "playback_preferences",
            PREFS,
            "profile_id",
            "NULL::timestamptz",
        ),
        (
            "canonical_media_refs",
            MEDIA,
            "canonical_media_id",
            "NULL::timestamptz",
        ),
        (
            "library_entries",
            ENTRIES,
            "profile_id,canonical_media_id",
            "updated_at",
        ),
        (
            "watched_episodes",
            WATCHED,
            "profile_id,canonical_episode_id",
            "watched_at",
        ),
        (
            "playback_progress",
            PROGRESS,
            "profile_id,canonical_media_id,canonical_episode_id",
            "recorded_at",
        ),
        (
            "custom_lists",
            LISTS,
            "profile_id,canonical_media_id",
            "NULL::timestamptz",
        ),
    ] {
        // Only fixed query fragments above are assembled. No caller-supplied SQL.
        let sql=format!("{OWNED} SELECT CASE WHEN octet_length(to_jsonb(row_data)::text)<=$3 THEN to_jsonb(row_data)::text END,
            {stamp} FROM ({projection}) row_data ORDER BY {order}");
        let mut stream = sqlx::query_as::<_, (Option<String>, Option<OffsetDateTime>)>(&sql)
            .bind(user)
            .bind(profiles)
            .bind(MAX_LINE as i32)
            .fetch(&mut *conn);
        while let Some(result) = stream.next().await {
            let (line, revision) = result.map_err(db)?;
            let line = line.ok_or_else(limit)?;
            rows.push(name, line.as_bytes()).map_err(|_| limit())?;
            if let Some(stamp) = revision {
                as_of = as_of.max(stamp);
            }
        }
    }
    Ok(Snapshot { rows, as_of })
}
