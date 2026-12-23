//! Profile-scoped progress and watched episode updates.

use std::sync::Arc;

use suyori_contracts::connectrpc::{ConnectError, RequestContext, Response, ServiceResult};
use suyori_contracts::suyori::api::v1::{
    ReportPlaybackProgressRequest, ReportPlaybackProgressResponse,
};
use suyori_domain::sync::{LibraryEntryState, WatchStatus};
use time::OffsetDateTime;

use crate::auth_ctx::{require_caller, require_owned_profile};
use crate::state::CoreState;
use crate::store::WatchedEpisodeRecord;

use super::super::conversions::proto_ts_to_offset;
use super::helpers::parse_uuid;
use crate::store::library_write::{Clears, LibraryEdit};

const AUTO_WATCH_COMPLETION_RATIO: f64 = 0.85;

pub(super) async fn report_playback_progress_impl(
    state: &Arc<CoreState>,
    ctx: RequestContext,
    req: ReportPlaybackProgressRequest,
) -> ServiceResult<ReportPlaybackProgressResponse> {
    let caller = require_caller(state, &ctx).await?;
    let profile = require_owned_profile(state, &caller, &req.profile_id).await?;
    let media_id = parse_uuid(&req.canonical_media_id, "canonical_media_id")?;

    if !req.position_seconds.is_finite()
        || req.position_seconds < 0.0
        || !req.duration_seconds.is_finite()
        || req.duration_seconds < 0.0
    {
        return Err(ConnectError::invalid_argument(
            "invalid position or duration",
        ));
    }
    let media = state
        .store
        .get_media(media_id)
        .await
        .map_err(|e| ConnectError::internal(format!("get_media failed: {e}")))?
        .ok_or_else(|| ConnectError::not_found("canonical media not found"))?;

    let now = req
        .recorded_at
        .as_option()
        .and_then(proto_ts_to_offset)
        .unwrap_or_else(OffsetDateTime::now_utc);

    let completed = req.duration_seconds > 0.0
        && (req.position_seconds / req.duration_seconds) >= AUTO_WATCH_COMPLETION_RATIO;

    let mut episode_number_watched: Option<u32> = None;
    let mut event = None;
    if let Some(raw_ep) = req
        .canonical_episode_id
        .as_deref()
        .filter(|v| !v.trim().is_empty())
    {
        let ep_id = parse_uuid(raw_ep, "canonical_episode_id")?;
        let episodes = state
            .store
            .list_episodes(media_id)
            .await
            .map_err(|_| ConnectError::internal("episode lookup failed"))?;
        let ep = episodes
            .iter()
            .find(|e| e.canonical_episode_id == ep_id)
            .ok_or_else(|| {
                ConnectError::invalid_argument("episode does not belong to this media")
            })?;
        episode_number_watched = Some(ep.episode_number);
        event = Some(WatchedEpisodeRecord {
            profile_id: profile.profile_id,
            canonical_media_id: media_id,
            canonical_episode_id: ep_id,
            position_seconds: req.position_seconds,
            duration_seconds: req.duration_seconds,
            completed,
            watched_at: now,
        });
    }

    let mut edit = LibraryEdit::begin(
        state,
        caller.user_id,
        profile.profile_id,
        &media,
        "playback",
        &req.idempotency_key,
    )
    .await
    .map_err(|_| ConnectError::internal("progress edit failed"))?;
    if edit.replayed {
        return Ok(Response::new(ReportPlaybackProgressResponse {
            auto_marked_watched: false,
            ..Default::default()
        }));
    }
    if let Some(plugin) = profile.presence_plugin_id.as_deref()
        && let Ok(session) = uuid::Uuid::parse_str(req.playback_session_id.trim())
        && state
            .plugins
            .by_category("presence")
            .iter()
            .any(|p| p.config.id == plugin)
    {
        let id = crate::store::playback_pg::PlaybackId {
            user: caller.user_id,
            profile: profile.profile_id,
            id: session,
        };
        edit.activity(
            id,
            plugin,
            event.as_ref().map(|e| e.canonical_episode_id),
            &req,
        )
        .await
        .map_err(|_| ConnectError::internal("cannot store playback activity"))?;
    }
    if let Some(rec) = event {
        edit.watched(rec)
            .await
            .map_err(|_| ConnectError::internal("episode progress write failed"))?;
    } else {
        edit.title_progress(req.position_seconds, req.duration_seconds, now)
            .await
            .map_err(|_| ConnectError::internal("title progress write failed"))?;
    }
    let mut entry = edit.current.clone().unwrap_or(LibraryEntryState {
        status: WatchStatus::Watching,
        progress_count: 0,
        rewatch_count: 0,
        score_normalized: None,
        started_at: Some(now),
        completed_at: None,
        notes: String::new(),
        is_private: false,
        custom_lists: Vec::new(),
        updated_at: now,
    });

    if completed {
        let completed_count = edit
            .completed_count()
            .await
            .map_err(|_| ConnectError::internal("watch count failed"))?;
        let next_progress = episode_number_watched
            .unwrap_or(completed_count.max(1))
            .max(completed_count);
        entry.progress_count = entry.progress_count.max(next_progress);
        if media
            .total_episodes
            .is_some_and(|total| total > 0 && entry.progress_count >= total)
        {
            entry.status = WatchStatus::Completed;
            entry.completed_at.get_or_insert(now);
        } else if entry.status == WatchStatus::PlanToWatch {
            entry.status = WatchStatus::Watching;
        }
    } else if entry.status == WatchStatus::PlanToWatch {
        entry.status = WatchStatus::Watching;
        entry.started_at.get_or_insert(now);
    }
    entry.updated_at = entry.updated_at.max(now);
    edit.save(Some(&entry), Some(now), completed.then(Clears::default))
        .await
        .map_err(|_| ConnectError::internal("progress write failed"))?;
    super::prewarm::on_progress(state, caller.user_id, profile.profile_id, media_id, &req);
    if let Ok(session_id) = uuid::Uuid::parse_str(req.playback_session_id.trim()) {
        let extended = OffsetDateTime::now_utc()
            + time::Duration::seconds(crate::relay::DEFAULT_PLAYBACK_SESSION_LEASE_SECS);
        if let Err(err) = state
            .store
            .extend_playback_lease(
                crate::store::playback_pg::PlaybackId {
                    user: caller.user_id,
                    profile: profile.profile_id,
                    id: session_id,
                },
                extended,
            )
            .await
        {
            tracing::warn!(
                error = %err,
                session_id = %session_id,
                "failed extending active playback session lease"
            );
        }
    }

    Ok(Response::new(ReportPlaybackProgressResponse {
        auto_marked_watched: completed,
        ..Default::default()
    }))
}
