//! Playback consent and delivery are separate from Watch Together presence.
//! Store only the latest state for one profile and endpoint. Mutations retain
//! an outstanding delivery lease, so a clear cannot race an in-flight update.
use super::SecretCipher;
use super::playback_pg::{PlaybackId, Resources};
use sqlx::{PgConnection, PgPool, Row};
use suyori_contracts::suyori::api::v1::ReportPlaybackProgressRequest;
use time::OffsetDateTime;
use uuid::Uuid;

fn fresh(report: &ReportPlaybackProgressRequest, now: OffsetDateTime) -> Option<OffsetDateTime> {
    let Some(stamp) = report.recorded_at.as_option() else {
        return Some(now);
    };
    let recorded = OffsetDateTime::from_unix_timestamp(stamp.seconds)
        .ok()?
        .replace_nanosecond(u32::try_from(stamp.nanos).ok()?)
        .ok()?;
    let age = now - recorded;
    (age >= time::Duration::seconds(-5) && age <= time::Duration::seconds(30)).then_some(recorded)
}

pub(super) async fn record(
    conn: &mut PgConnection,
    cipher: &SecretCipher,
    id: PlaybackId,
    plugin: &str,
    media: Uuid,
    episode: Option<Uuid>,
    report: &ReportPlaybackProgressRequest,
) -> Result<(), String> {
    let Some(stamp) = fresh(report, OffsetDateTime::now_utc()) else {
        return Ok(());
    };
    // The enclosing library transaction already owns the profile row. Locking
    // its live session serializes this edit with a stop on another replica.
    let row = sqlx::query_as::<_, (Vec<u8>, Vec<u8>)>(
        "SELECT s.resources_aead,s.nonce FROM playback_sessions s
         JOIN profiles p ON s.profile_id=p.profile_id JOIN users u ON u.user_id=p.user_id
         WHERE p.user_id=$1 AND u.active AND p.profile_id=$2 AND s.session_id=$3
           AND p.playback_prefs_json->>'presence_plugin_id'=$4 AND s.expires_at>NOW()
           AND s.stopping_until IS NULL AND NOT s.acquiring FOR UPDATE OF s",
    )
    .bind(id.user)
    .bind(id.profile)
    .bind(id.id)
    .bind(plugin)
    .fetch_optional(&mut *conn)
    .await
    .map_err(|_| "cannot authorize playback activity")?;
    let Some((sealed, nonce)) = row else {
        return Ok(());
    };
    let context = cipher
        .decrypt(&sealed, &nonce, &id.aad())
        .ok()
        .and_then(|bytes| serde_json::from_slice::<Resources>(&bytes).ok())
        .and_then(|handles| handles.context);
    if !context.is_some_and(|c| c.media == media && c.episode == episode) {
        return Ok(());
    }
    sqlx::query(
        "INSERT INTO playback_presence AS a
            (profile_id,plugin_id,owner_user_id,session_id,media_id,episode_id,recorded_at,
             position_seconds,duration_seconds,paused,revision)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
         ON CONFLICT(profile_id,plugin_id) DO UPDATE SET
            owner_user_id=EXCLUDED.owner_user_id,session_id=EXCLUDED.session_id,
            media_id=EXCLUDED.media_id,episode_id=EXCLUDED.episode_id,
            recorded_at=EXCLUDED.recorded_at,position_seconds=EXCLUDED.position_seconds,
            duration_seconds=EXCLUDED.duration_seconds,paused=EXCLUDED.paused,
            revision=EXCLUDED.revision,attempts=0,delivered_at=NULL,available_at=NOW()
         WHERE a.recorded_at < EXCLUDED.recorded_at",
    )
    .bind(id.profile)
    .bind(plugin)
    .bind(id.user)
    .bind(id.id)
    .bind(media)
    .bind(episode)
    .bind(stamp)
    .bind(report.position_seconds)
    .bind(report.duration_seconds)
    .bind(report.paused)
    .bind(Uuid::now_v7())
    .execute(conn)
    .await
    .map_err(|_| "cannot queue playback activity")?;
    Ok(())
}

const CLEAR: &str = "UPDATE playback_presence a SET owner_user_id=NULL,
    session_id=NULL,media_id=NULL,episode_id=NULL,position_seconds=NULL,duration_seconds=NULL,
    paused=NULL,recorded_at=NOW(),revision=gen_random_uuid(),attempts=0,delivered_at=NULL,
    available_at=NOW() WHERE a.session_id IS NOT NULL";

pub(super) async fn clear(
    conn: &mut PgConnection,
    profile: Uuid,
    session: Option<Uuid>,
) -> Result<(), String> {
    sqlx::query(&format!(
        "{CLEAR} AND profile_id=$1 AND ($2::uuid IS NULL OR session_id=$2)"
    ))
    .bind(profile)
    .bind(session)
    .execute(conn)
    .await
    .map_err(|_| "cannot clear playback activity")?;
    Ok(())
}

const LIVE: &str = "EXISTS (
    SELECT 1 FROM profiles p JOIN users u ON u.user_id=p.user_id
    JOIN playback_sessions s ON s.profile_id=p.profile_id
    WHERE p.profile_id=a.profile_id AND p.user_id=a.owner_user_id AND u.active
      AND p.playback_prefs_json->>'presence_plugin_id'=a.plugin_id AND s.session_id=a.session_id
      AND s.stopping_until IS NULL AND s.expires_at>NOW())";

pub(crate) async fn expire(pool: &PgPool) -> Result<(), &'static str> {
    // A client can disappear without reporting stop. A queued update must
    // still be fresh when a remote outage ends.
    sqlx::query(&format!(
        "{CLEAR} AND (NOT {LIVE} OR a.recorded_at<NOW()-INTERVAL '90 seconds'
         OR (a.delivered_at IS NULL AND a.recorded_at<NOW()-INTERVAL '30 seconds'))"
    ))
    .execute(pool)
    .await
    .map_err(|_| "could not expire stale activity")?;
    Ok(())
}

pub(crate) struct Claim {
    pub profile: Uuid,
    pub revision: Uuid,
    pub id: Uuid,
    pub clear: bool,
    pub attempts: i32,
}

pub(crate) async fn claim(
    pool: &PgPool,
    plugin: &str,
    lease: f64,
) -> Result<Option<Claim>, sqlx::Error> {
    let id = Uuid::now_v7();
    sqlx::query(
        "WITH due AS (SELECT profile_id FROM playback_presence WHERE plugin_id=$1
           AND delivered_at IS NULL AND available_at<=NOW() AND (locked_until IS NULL OR locked_until<=NOW())
           ORDER BY available_at,profile_id LIMIT 1 FOR UPDATE SKIP LOCKED)
         UPDATE playback_presence a SET claim_id=$2,locked_until=NOW()+make_interval(secs=>$3),
            attempts=a.attempts+1 FROM due
         WHERE a.plugin_id=$1 AND a.profile_id=due.profile_id
         RETURNING a.profile_id,a.revision,a.session_id IS NULL AS clear,a.attempts"
    )
    .bind(plugin)
    .bind(id)
    .bind(lease)
    .fetch_optional(pool)
    .await?
    .map(|row| {
        Ok(Claim {
            profile: row.try_get("profile_id")?,
            revision: row.try_get("revision")?,
            id,
            clear: row.try_get("clear")?,
            attempts: row.try_get("attempts")?,
        })
    })
    .transpose()
}

pub(crate) async fn settle(
    pool: &PgPool,
    claim: &Claim,
    delivered: bool,
) -> Result<(), sqlx::Error> {
    if delivered && claim.clear {
        let removed = sqlx::query(
            "DELETE FROM playback_presence WHERE claim_id=$1 AND revision=$2 AND session_id IS NULL"
        )
        .bind(claim.id)
        .bind(claim.revision)
        .execute(pool)
        .await?;
        if removed.rows_affected() == 1 {
            return Ok(());
        }
    }
    // A newer state arrived during delivery. Release its lease immediately
    // without acknowledging it or delaying it behind the previous request.
    sqlx::query(
        "UPDATE playback_presence SET locked_until=NULL,claim_id=NULL,
        delivered_at=CASE WHEN revision=$2 AND $3 THEN NOW() END,
        available_at=CASE WHEN revision=$2 AND NOT $3 THEN NOW()+make_interval(secs=>$4) ELSE NOW() END
        WHERE claim_id=$1"
    )
    .bind(claim.id)
    .bind(claim.revision)
    .bind(delivered)
    .bind(f64::from(1_i32 << claim.attempts.clamp(1,6)))
    .execute(pool)
    .await?;
    Ok(())
}

pub(crate) struct Activity {
    pub media_id: Uuid,
    pub domain: suyori_domain::media::MediaDomain,
    pub title: String,
    pub episode: Option<suyori_domain::media::CanonicalEpisode>,
    pub recorded: OffsetDateTime,
    pub position: f64,
    pub duration: f64,
    pub paused: bool,
}

impl Claim {
    /// After the endpoint confirms its binding, revalidate this revision,
    /// owner, consent, session and freshness before handing over a title.
    pub(crate) async fn activity(&self, pool: &PgPool) -> Result<Option<Activity>, String> {
        let row = sqlx::query(&format!(
            "SELECT a.media_id,a.episode_id,a.recorded_at,a.position_seconds,a.duration_seconds,a.paused,
                    m.domain,m.primary_title,e.*
               FROM playback_presence a JOIN canonical_media m ON m.canonical_id=a.media_id
               LEFT JOIN canonical_episodes e ON e.canonical_episode_id=a.episode_id AND e.canonical_media_id=a.media_id
              WHERE a.claim_id=$1 AND a.revision=$2 AND a.locked_until>NOW() AND {LIVE}
                AND a.recorded_at>=NOW()-INTERVAL '30 seconds'
                AND (a.episode_id IS NULL OR e.canonical_episode_id IS NOT NULL)"
        ))
        .bind(self.id)
        .bind(self.revision)
        .fetch_optional(pool)
        .await
        .map_err(|_|"activity read failed")?;
        let Some(row) = row else { return Ok(None) };
        let domain: String = row
            .try_get("domain")
            .map_err(|_| "invalid activity domain")?;
        let episode = row
            .try_get::<Option<Uuid>, _>("episode_id")
            .map_err(|_| "invalid episode")?
            .map(|_| super::media_pg::episode_from_row(&row))
            .transpose()?;
        Ok(Some(Activity {
            media_id: row.try_get("media_id").map_err(|_| "invalid media")?,
            domain: suyori_domain::media::MediaDomain::parse(&domain)
                .map_err(|_| "invalid domain")?,
            title: row.try_get("primary_title").map_err(|_| "invalid title")?,
            episode,
            recorded: row.try_get("recorded_at").map_err(|_| "invalid time")?,
            position: row
                .try_get("position_seconds")
                .map_err(|_| "invalid position")?,
            duration: row
                .try_get("duration_seconds")
                .map_err(|_| "invalid duration")?,
            paused: row.try_get("paused").map_err(|_| "invalid pause state")?,
        }))
    }

    pub(crate) async fn should_clear(&self, pool: &PgPool) -> Result<bool, String> {
        sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM playback_presence
            WHERE claim_id=$1 AND revision=$2 AND locked_until>NOW() AND session_id IS NULL)",
        )
        .bind(self.id)
        .bind(self.revision)
        .fetch_one(pool)
        .await
        .map_err(|_| "activity clear read failed".into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use suyori_contracts::buffa_types::google::protobuf::Timestamp;

    #[test]
    fn keep_precise_order_and_reject_stale_future_or_invalid_progress() {
        let now = OffsetDateTime::UNIX_EPOCH;
        let report = |seconds, nanos| ReportPlaybackProgressRequest {
            recorded_at: Some(Timestamp {
                seconds,
                nanos,
                ..Default::default()
            })
            .into(),
            ..Default::default()
        };
        assert_eq!(
            fresh(&ReportPlaybackProgressRequest::default(), now),
            Some(now)
        );
        assert_eq!(
            fresh(&report(0, 123), now),
            Some(now + time::Duration::nanoseconds(123))
        );
        assert!(fresh(&report(-30, 0), now).is_some());
        assert!(fresh(&report(-31, 999_999_999), now).is_none());
        assert!(fresh(&report(5, 0), now).is_some());
        assert!(fresh(&report(5, 1), now).is_none());
        assert!(fresh(&report(0, -1), now).is_none());
        assert!(fresh(&report(0, 1_000_000_000), now).is_none());
    }
}
