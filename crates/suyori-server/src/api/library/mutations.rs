//! Apply profile-scoped updates and enqueue their tracker changes atomically.

use std::collections::HashSet;

use super::*;
use crate::api::conversions::{attach_entry_progress, proto_ts_to_offset};
use crate::store::{
    WatchedEpisodeRecord,
    library_write::{Clears, LibraryEdit},
};

const VALID_UPDATE_MASK_PATHS: &[&str] = &[
    "status",
    "progress_count",
    "rewatch_count",
    "score_normalized",
    "notes",
    "is_private",
    "custom_lists",
    "started_at",
    "completed_at",
];

impl LibraryServiceImpl {
    pub(super) async fn update_library_entry_impl<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, UpdateLibraryEntryRequest>,
    ) -> ServiceResult<impl Encodable<UpdateLibraryEntryResponse> + Send + use<'a>> {
        let caller = require_caller(&self.state, &ctx).await?;
        let req = request.to_owned_message();
        let profile = require_owned_profile(&self.state, &caller, &req.profile_id).await?;
        let media_id = parse_uuid(&req.canonical_media_id, "canonical_media_id")?;

        let media = self
            .state
            .store
            .get_media(media_id)
            .await
            .map_err(|e| ConnectError::internal(format!("get_media failed: {e}")))?
            .ok_or_else(|| ConnectError::not_found("canonical media not found"))?;

        let edit = LibraryEdit::begin(
            &self.state,
            caller.user_id,
            profile.profile_id,
            &media,
            "library",
            &req.idempotency_key,
        )
        .await
        .map_err(|_| ConnectError::internal("library edit failed"))?;
        if edit.replayed {
            let current = edit
                .current
                .as_ref()
                .ok_or_else(|| ConnectError::not_found("library entry was removed"))?;
            let progress = self
                .state
                .store
                .load_entry_progress(profile.profile_id, media_id)
                .await
                .map_err(|_| ConnectError::internal("progress lookup failed"))?;
            let mut proto = library_entry_to_proto(profile.profile_id, &media, current);
            attach_entry_progress(&mut proto, Some(&progress));
            return Ok(Response::new(UpdateLibraryEntryResponse {
                entry: MessageField::some(proto),
                ..Default::default()
            }));
        }

        let now = OffsetDateTime::now_utc();
        let mut entry = edit.current.clone().unwrap_or(LibraryEntryState {
            status: WatchStatus::PlanToWatch,
            progress_count: 0,
            rewatch_count: 0,
            score_normalized: None,
            started_at: None,
            completed_at: None,
            notes: String::new(),
            is_private: false,
            custom_lists: Vec::new(),
            updated_at: now,
        });

        let mask_paths: HashSet<String> = req
            .update_mask
            .as_option()
            .map(|m| m.paths.iter().cloned().collect())
            .unwrap_or_default();
        for path in &mask_paths {
            if !VALID_UPDATE_MASK_PATHS.contains(&path.as_str()) {
                return Err(ConnectError::invalid_argument(format!(
                    "unknown update_mask path: {path}"
                )));
            }
        }
        let use_mask = !mask_paths.is_empty();

        let mut clear_score = false;
        let mut clear_notes = false;
        let mut clear_custom_lists = false;
        let mut clear_started_at = false;
        let mut clear_completed_at = false;

        if (!use_mask || mask_paths.contains("status"))
            && let Some(raw_st) = req.status
            && let Some(st) = proto_watch_status_to_domain(raw_st)
        {
            entry.status = st;
        }
        if !use_mask || mask_paths.contains("progress_count") {
            if let Some(p) = req.progress_count {
                entry.progress_count = p;
            } else if use_mask {
                entry.progress_count = 0;
            }
        }
        if !use_mask || mask_paths.contains("rewatch_count") {
            if let Some(r) = req.rewatch_count {
                entry.rewatch_count = r;
            } else if use_mask {
                entry.rewatch_count = 0;
            }
        }
        if !use_mask || mask_paths.contains("score_normalized") {
            if let Some(score) = req.score_normalized {
                if score > 100 {
                    return Err(ConnectError::invalid_argument(
                        "score_normalized must be between 0 and 100",
                    ));
                }
                entry.score_normalized = Some(score as u8);
            } else if use_mask {
                entry.score_normalized = None;
                clear_score = true;
            }
        }
        if !use_mask || mask_paths.contains("notes") {
            if let Some(notes) = req.notes {
                if notes.is_empty() {
                    clear_notes = true;
                }
                entry.notes = notes;
            } else if use_mask {
                entry.notes.clear();
                clear_notes = true;
            }
        }
        if (!use_mask || mask_paths.contains("is_private"))
            && let Some(priv_flag) = req.is_private
        {
            entry.is_private = priv_flag;
        }
        if use_mask && mask_paths.contains("custom_lists") {
            clear_custom_lists = req.custom_lists.is_empty();
            entry.custom_lists = req.custom_lists;
        } else if !use_mask && !req.custom_lists.is_empty() {
            entry.custom_lists = req.custom_lists;
        }
        if !use_mask || mask_paths.contains("started_at") {
            if let Some(ts) = req.started_at.as_option() {
                entry.started_at = proto_ts_to_offset(ts);
            } else if use_mask {
                entry.started_at = None;
                clear_started_at = true;
            }
        }
        if !use_mask || mask_paths.contains("completed_at") {
            if let Some(ts) = req.completed_at.as_option() {
                entry.completed_at = proto_ts_to_offset(ts);
            } else if use_mask {
                entry.completed_at = None;
                clear_completed_at = true;
            }
        }

        entry.updated_at = now;
        edit.save(
            Some(&entry),
            None,
            Some(Clears {
                score: clear_score,
                notes: clear_notes,
                custom_lists: clear_custom_lists,
                started_at: clear_started_at,
                completed_at: clear_completed_at,
            }),
        )
        .await
        .map_err(|_| ConnectError::internal("library update failed"))?;

        let progress = self
            .state
            .store
            .load_entry_progress(profile.profile_id, media_id)
            .await
            .map_err(|_| ConnectError::internal("progress lookup failed"))?;
        let mut proto = library_entry_to_proto(profile.profile_id, &media, &entry);
        attach_entry_progress(&mut proto, Some(&progress));

        Ok(Response::new(UpdateLibraryEntryResponse {
            entry: MessageField::some(proto),
            ..Default::default()
        }))
    }

    pub(super) async fn delete_library_entry_impl<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, DeleteLibraryEntryRequest>,
    ) -> ServiceResult<impl Encodable<DeleteLibraryEntryResponse> + Send + use<'a>> {
        let caller = require_caller(&self.state, &ctx).await?;
        let req = request.to_owned_message();
        let profile = require_owned_profile(&self.state, &caller, &req.profile_id).await?;
        let media_id = parse_uuid(&req.canonical_media_id, "canonical_media_id")?;

        let media = self
            .state
            .store
            .get_media(media_id)
            .await
            .map_err(|_| ConnectError::internal("media lookup failed"))?;
        let mut deleted = false;
        if let Some(media) = media {
            let edit = LibraryEdit::begin(
                &self.state,
                caller.user_id,
                profile.profile_id,
                &media,
                "delete",
                "",
            )
            .await
            .map_err(|_| ConnectError::internal("library edit failed"))?;
            if edit.current.is_some() {
                edit.save(None, None, Some(Clears::default()))
                    .await
                    .map_err(|_| ConnectError::internal("library delete failed"))?;
                deleted = true;
            }
        }

        Ok(Response::new(DeleteLibraryEntryResponse {
            deleted,
            ..Default::default()
        }))
    }

    pub(super) async fn mark_episode_watched_impl<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, MarkEpisodeWatchedRequest>,
    ) -> ServiceResult<impl Encodable<MarkEpisodeWatchedResponse> + Send + use<'a>> {
        let caller = require_caller(&self.state, &ctx).await?;
        let req = request.to_owned_message();
        let profile = require_owned_profile(&self.state, &caller, &req.profile_id).await?;
        let media_id = parse_uuid(&req.canonical_media_id, "canonical_media_id")?;
        let ep_id = parse_uuid(&req.canonical_episode_id, "canonical_episode_id")?;

        let media = self
            .state
            .store
            .get_media(media_id)
            .await
            .map_err(|e| ConnectError::internal(format!("get_media failed: {e}")))?
            .ok_or_else(|| ConnectError::not_found("canonical media not found"))?;

        let now = req
            .watched_at
            .as_option()
            .and_then(proto_ts_to_offset)
            .unwrap_or_else(OffsetDateTime::now_utc);

        if !self
            .state
            .store
            .list_episodes(media_id)
            .await
            .map_err(|_| ConnectError::internal("episode lookup failed"))?
            .iter()
            .any(|ep| ep.canonical_episode_id == ep_id)
        {
            return Err(ConnectError::invalid_argument(
                "episode does not belong to this media",
            ));
        }
        if [req.position_seconds, req.duration_seconds]
            .into_iter()
            .flatten()
            .any(|n| !n.is_finite() || n < 0.0)
        {
            return Err(ConnectError::invalid_argument(
                "invalid position or duration",
            ));
        }
        let mut edit = LibraryEdit::begin(
            &self.state,
            caller.user_id,
            profile.profile_id,
            &media,
            "watched",
            &req.idempotency_key,
        )
        .await
        .map_err(|_| ConnectError::internal("library edit failed"))?;
        if edit.replayed {
            let current = edit
                .current
                .as_ref()
                .ok_or_else(|| ConnectError::not_found("library entry was removed"))?;
            let progress = self
                .state
                .store
                .load_entry_progress(profile.profile_id, media_id)
                .await
                .map_err(|_| ConnectError::internal("progress lookup failed"))?;
            let mut proto = library_entry_to_proto(profile.profile_id, &media, current);
            attach_entry_progress(&mut proto, Some(&progress));
            return Ok(Response::new(MarkEpisodeWatchedResponse {
                entry: MessageField::some(proto),
                ..Default::default()
            }));
        }
        edit.watched(WatchedEpisodeRecord {
            profile_id: profile.profile_id,
            canonical_media_id: media_id,
            canonical_episode_id: ep_id,
            position_seconds: req.position_seconds.unwrap_or(0.0),
            duration_seconds: req.duration_seconds.unwrap_or(0.0),
            completed: req.watched,
            watched_at: now,
        })
        .await
        .map_err(|_| ConnectError::internal("watch update failed"))?;

        let completed_count = edit
            .completed_count()
            .await
            .map_err(|_| ConnectError::internal("watch count failed"))?;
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

        if req.watched {
            entry.progress_count = entry.progress_count.max(completed_count);
            if media
                .total_episodes
                .is_some_and(|total| total > 0 && entry.progress_count >= total)
            {
                entry.status = WatchStatus::Completed;
                entry.completed_at.get_or_insert(now);
            } else if entry.status == WatchStatus::PlanToWatch {
                entry.status = WatchStatus::Watching;
            }
        }
        entry.updated_at = now;

        edit.save(Some(&entry), Some(now), Some(Clears::default()))
            .await
            .map_err(|_| ConnectError::internal("library update failed"))?;

        let progress = self
            .state
            .store
            .load_entry_progress(profile.profile_id, media_id)
            .await
            .map_err(|_| ConnectError::internal("progress lookup failed"))?;
        let mut proto = library_entry_to_proto(profile.profile_id, &media, &entry);
        attach_entry_progress(&mut proto, Some(&progress));

        Ok(Response::new(MarkEpisodeWatchedResponse {
            entry: MessageField::some(proto),
            ..Default::default()
        }))
    }
}
