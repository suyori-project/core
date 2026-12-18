//! Active playback progress reporting, subtitle fetching, and clean session termination.

use std::sync::Arc;

use suyori_contracts::connectrpc::{ConnectError, RequestContext, Response, ServiceResult};
use suyori_contracts::suyori::api::v1::{
    FetchSubtitleRequest, FetchSubtitleResponse, ReportPlaybackProgressRequest,
    ReportPlaybackProgressResponse, StopPlaybackSessionRequest, StopPlaybackSessionResponse,
};
use suyori_contracts::suyori::plugin::v1::{
    FetchSubtitleRequest as PluginFetchSubtitleRequest, ReleaseSourceSessionRequest,
    SourcePluginServiceClient, SubtitlesPluginServiceClient,
};
use suyori_domain::sync::{LibraryEntryState, WatchStatus};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::auth_ctx::{require_caller, require_owned_profile};
use crate::registry::PluginRegistry;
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

    if !state
        .store
        .claim_idempotency_key(&req.idempotency_key)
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
    if let Some(raw_ep) = req.canonical_episode_id.as_deref()
        && let Ok(ep_id) = Uuid::parse_str(raw_ep.trim())
    {
        let _ = state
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
            .await;
        if let Ok(eps) = state.store.list_episodes(media_id).await {
            episode_number_watched = eps
                .into_iter()
                .find(|e| e.canonical_episode_id == ep_id)
                .map(|e| e.episode_number);
        }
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

pub(super) async fn fetch_subtitle_impl(
    state: &Arc<CoreState>,
    ctx: RequestContext,
    req: FetchSubtitleRequest,
) -> ServiceResult<FetchSubtitleResponse> {
    let caller = require_caller(state, &ctx).await?;
    let profile = require_owned_profile(state, &caller, &req.profile_id).await?;
    let track_id = req.track_id.trim();
    if track_id.is_empty() {
        return Err(ConnectError::invalid_argument("track_id must not be empty"));
    }

    let sub_ref = state
        .subtitle_refs
        .read()
        .await
        .get(&(profile.profile_id, track_id.to_owned()))
        .cloned();

    if let Some(r) = sub_ref {
        if let Some(url) = r.direct_url {
            let resp =
                state.http_client.get(&url).send().await.map_err(|e| {
                    ConnectError::unavailable(format!("subtitle fetch failed: {e}"))
                })?;
            if !resp.status().is_success() {
                return Err(ConnectError::unavailable(format!(
                    "subtitle upstream returned HTTP {}",
                    resp.status().as_u16()
                )));
            }
            let bytes = resp
                .bytes()
                .await
                .map_err(|e| ConnectError::unavailable(format!("subtitle read failed: {e}")))?;
            let content_type = match r.format.as_str() {
                "vtt" | "webvtt" => "text/vtt; charset=utf-8",
                _ => "text/plain; charset=utf-8",
            };
            return Ok(Response::new(FetchSubtitleResponse {
                format: r.format,
                content_type: content_type.into(),
                payload: bytes.to_vec(),
                ..Default::default()
            }));
        }
        if let (Some(pid), Some(prov_id)) = (r.plugin_id, r.provider_subtitle_id) {
            let fetched = state
                .plugins
                .execute_guarded(&pid, |cfg| async move {
                    let http = PluginRegistry::http_client_for(&cfg)?;
                    let client = SubtitlesPluginServiceClient::new(http, cfg);
                    let resp = client
                        .fetch_subtitle(PluginFetchSubtitleRequest {
                            track_id: prov_id,
                            ..Default::default()
                        })
                        .await
                        .map_err(|e| e.to_string())?;
                    Ok(resp.into_view().to_owned_message())
                })
                .await
                .map_err(|e| ConnectError::unavailable(format!("subtitle plugin failed: {e}")))?;
            return Ok(Response::new(FetchSubtitleResponse {
                format: fetched.format,
                content_type: fetched.content_type,
                payload: fetched.payload,
                ..Default::default()
            }));
        }
    }

    // Direct fallback to explicitly named subtitle plugin.
    if !req.source_plugin_id.trim().is_empty() {
        let pid = req.source_plugin_id.trim().to_owned();
        let tid = track_id.to_owned();
        let fetched = state
            .plugins
            .execute_guarded(&pid, |cfg| async move {
                let http = PluginRegistry::http_client_for(&cfg)?;
                let client = SubtitlesPluginServiceClient::new(http, cfg);
                let resp = client
                    .fetch_subtitle(PluginFetchSubtitleRequest {
                        track_id: tid,
                        ..Default::default()
                    })
                    .await
                    .map_err(|e| e.to_string())?;
                Ok(resp.into_view().to_owned_message())
            })
            .await
            .map_err(|e| ConnectError::unavailable(format!("subtitle fetch failed: {e}")))?;
        return Ok(Response::new(FetchSubtitleResponse {
            format: fetched.format,
            content_type: fetched.content_type,
            payload: fetched.payload,
            ..Default::default()
        }));
    }

    Err(ConnectError::not_found("subtitle track not found"))
}

pub(super) async fn stop_playback_session_impl(
    state: &Arc<CoreState>,
    ctx: RequestContext,
    req: StopPlaybackSessionRequest,
) -> ServiceResult<StopPlaybackSessionResponse> {
    let caller = require_caller(state, &ctx).await?;
    let profile = require_owned_profile(state, &caller, &req.profile_id).await?;
    let sess_id = req.playback_session_id.trim();

    let removed = {
        let mut map = state.active_playback_sessions.write().await;
        if map
            .get(sess_id)
            .is_some_and(|s| s.profile_id == profile.profile_id)
        {
            map.remove(sess_id)
        } else {
            None
        }
    };

    let Some(active) = removed else {
        return Ok(Response::new(StopPlaybackSessionResponse {
            released: false,
            ..Default::default()
        }));
    };

    if let (Some(pid), Some(src_sess)) = (active.source_plugin_id, active.source_session_id) {
        release_source_session_best_effort(state, &pid, src_sess).await;
    }

    Ok(Response::new(StopPlaybackSessionResponse {
        released: true,
        ..Default::default()
    }))
}

/// Best-effort source session cleanup so upstream source slots are never leaked.
pub(super) async fn release_source_session_best_effort(
    state: &CoreState,
    plugin_id: &str,
    source_session_id: String,
) {
    if source_session_id.trim().is_empty() {
        return;
    }
    if let Err(err) = state
        .plugins
        .execute_guarded(plugin_id, |cfg| async move {
            let http = PluginRegistry::http_client_for(&cfg)?;
            let client = SourcePluginServiceClient::new(http, cfg);
            client
                .release_source_session(ReleaseSourceSessionRequest {
                    session_id: source_session_id,
                    ..Default::default()
                })
                .await
                .map_err(|e| e.to_string())?;
            Ok(())
        })
        .await
    {
        tracing::warn!(
            plugin_id = %plugin_id,
            error = %err,
            "best-effort ReleaseSourceSession failed"
        );
    }
}
