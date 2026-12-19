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
use super::super::sync_runtime::push_single_entry_best_effort;
use super::helpers::parse_uuid;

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
    let key = req.idempotency_key.trim();
    if !key.is_empty()
        && !state
            .store
            .claim_idempotency_key(&format!(
                "playback:{}:{}",
                profile.profile_id,
                hex::encode(crate::store::hash_token(key))
            ))
            .await
            .map_err(|e| ConnectError::internal(format!("idempotency check failed: {e}")))?
    {
        return Ok(Response::new(ReportPlaybackProgressResponse {
            auto_marked_watched: false,
            ..Default::default()
        }));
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
        state
            .store
            .upsert_watched_episode(WatchedEpisodeRecord {
                profile_id: profile.profile_id,
                canonical_media_id: media_id,
                canonical_episode_id: ep_id,
                position_seconds: req.position_seconds,
                duration_seconds: req.duration_seconds,
                completed,
                watched_at: now,
            })
            .await
            .map_err(|_| ConnectError::internal("episode progress write failed"))?;
    }

    let mut entry = state
        .store
        .get_library_entry(profile.profile_id, media_id)
        .await
        .map_err(|e| ConnectError::internal(format!("get_library_entry failed: {e}")))?
        .unwrap_or(LibraryEntryState {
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
        let completed_count = state
            .store
            .count_completed_episodes(profile.profile_id, media_id)
            .await
            .unwrap_or(1);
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
    entry.updated_at = now;

    state
        .store
        .upsert_library_entry(profile.profile_id, media_id, entry.clone(), Some(now))
        .await
        .map_err(|e| ConnectError::internal(format!("upsert_library_entry failed: {e}")))?;

    super::prewarm::on_progress(state, caller.user_id, profile.profile_id, media_id, &req);
    if completed {
        push_single_entry_best_effort(
            state,
            profile.profile_id,
            &media,
            &entry,
            false,
            false,
            false,
        )
        .await;
    }

    Ok(Response::new(ReportPlaybackProgressResponse {
        auto_marked_watched: completed,
        ..Default::default()
    }))
}
