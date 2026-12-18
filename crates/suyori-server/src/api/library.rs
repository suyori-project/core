//! `suyori.api.v1.LibraryService` — PostgreSQL-backed per-profile canonical library,
//! `FieldMask` clear semantics, conflict resolution, and live tracker synchronization.

use std::collections::HashSet;
use std::sync::Arc;

use suyori_contracts::buffa::MessageField;
use suyori_contracts::connectrpc::{
    ConnectError, Encodable, RequestContext, Response, ServiceRequest, ServiceResult,
};
use suyori_contracts::suyori::api::v1::{
    DeleteLibraryEntryRequest, DeleteLibraryEntryResponse, GetLibraryEntryRequest,
    GetLibraryEntryResponse, LibraryService, ListLibraryEntriesRequest, ListLibraryEntriesResponse,
    ListSyncConflictsRequest, ListSyncConflictsResponse, MarkEpisodeWatchedRequest,
    MarkEpisodeWatchedResponse, ResolveSyncConflictRequest, ResolveSyncConflictResponse,
    TriggerLibrarySyncRequest, TriggerLibrarySyncResponse, UpdateLibraryEntryRequest,
    UpdateLibraryEntryResponse,
};
use suyori_contracts::suyori::common::v1::{ConflictPolicy as ProtoConflictPolicy, PageResponse};
use suyori_domain::media::MediaDomain;
use suyori_domain::sync::{LibraryEntryState, WatchStatus};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::auth_ctx::{require_caller, require_owned_profile};
use crate::registry::chrono_to_proto_ts;
use crate::state::CoreState;
use crate::store::WatchedEpisodeRecord;

use super::conversions::{
    conflict_to_proto, library_entry_to_proto, proto_domain_to_domain, proto_ts_to_offset,
    proto_watch_status_to_domain,
};
use super::sync_runtime::{
    delete_single_entry_best_effort, push_single_entry_best_effort, sync_profile_trackers,
};

/// ConnectRPC `LibraryService` handler.
pub struct LibraryServiceImpl {
    pub(crate) state: Arc<CoreState>,
}

impl LibraryServiceImpl {
    pub(crate) fn new(state: Arc<CoreState>) -> Self {
        Self { state }
    }
}

impl LibraryService for LibraryServiceImpl {
    async fn get_library_entry<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, GetLibraryEntryRequest>,
    ) -> ServiceResult<impl Encodable<GetLibraryEntryResponse> + Send + use<'a>> {
        let caller = require_caller(&self.state, &ctx).await?;
        let req = request.to_owned_message();
        let profile = require_owned_profile(&self.state, &caller, &req.profile_id).await?;
        let media_id = parse_uuid(&req.canonical_media_id, "canonical_media_id")?;

        let entry = self
            .state
            .store
            .get_library_entry(profile.profile_id, media_id)
            .await
            .map_err(|e| ConnectError::internal(format!("get_library_entry failed: {e}")))?;

        let proto = match entry {
            Some(e) => {
                let media = self
                    .state
                    .store
                    .get_media(media_id)
                    .await
                    .map_err(|err| ConnectError::internal(format!("get_media failed: {err}")))?
                    .ok_or_else(|| ConnectError::not_found("canonical media not found"))?;
                MessageField::some(library_entry_to_proto(profile.profile_id, &media, &e))
            }
            None => MessageField::none(),
        };

        Ok(Response::new(GetLibraryEntryResponse {
            entry: proto,
            ..Default::default()
        }))
    }

    async fn list_library_entries<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, ListLibraryEntriesRequest>,
    ) -> ServiceResult<impl Encodable<ListLibraryEntriesResponse> + Send + use<'a>> {
        let caller = require_caller(&self.state, &ctx).await?;
        let req = request.to_owned_message();
        let profile = require_owned_profile(&self.state, &caller, &req.profile_id).await?;
        let domain = req.domain.and_then(proto_domain_to_domain);
        let statuses: Vec<WatchStatus> = req
            .statuses
            .iter()
            .filter_map(|s| proto_watch_status_to_domain(*s))
            .collect();

        let page_size = req
            .page
            .as_option()
            .map(|p| p.page_size)
            .filter(|&n| n > 0)
            .unwrap_or(50) as usize;
        let offset: usize = req
            .page
            .as_option()
            .and_then(|p| p.page_token.parse::<usize>().ok())
            .unwrap_or(0);

        let all = self
            .state
            .store
            .list_library_entries(profile.profile_id, domain, &statuses)
            .await
            .map_err(|e| ConnectError::internal(format!("list_library_entries failed: {e}")))?;
        let total = all.len() as u64;
        let next_token = if offset + page_size < all.len() {
            (offset + page_size).to_string()
        } else {
            String::new()
        };

        let entries = all
            .into_iter()
            .skip(offset)
            .take(page_size)
            .map(|(media, entry)| library_entry_to_proto(profile.profile_id, &media, &entry))
            .collect();

        Ok(Response::new(ListLibraryEntriesResponse {
            entries,
            page: MessageField::some(PageResponse {
                next_page_token: next_token,
                total_size: Some(total),
                ..Default::default()
            }),
            ..Default::default()
        }))
    }

    async fn update_library_entry<'a>(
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

        let existing = self
            .state
            .store
            .get_library_entry(profile.profile_id, media_id)
            .await
            .map_err(|e| ConnectError::internal(format!("get_library_entry failed: {e}")))?;

        if !self
            .state
            .store
            .claim_idempotency_key(&req.idempotency_key)
            .await
            .map_err(|e| ConnectError::internal(format!("idempotency check failed: {e}")))?
            && let Some(e) = existing
        {
            return Ok(Response::new(UpdateLibraryEntryResponse {
                entry: MessageField::some(library_entry_to_proto(profile.profile_id, &media, &e)),
                ..Default::default()
            }));
        }

        let now = OffsetDateTime::now_utc();
        let mut entry = existing.unwrap_or(LibraryEntryState {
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
        let use_mask = !mask_paths.is_empty();

        let mut clear_score = false;
        let mut clear_notes = false;
        let mut clear_custom_lists = false;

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
            }
        }
        if !use_mask || mask_paths.contains("completed_at") {
            if let Some(ts) = req.completed_at.as_option() {
                entry.completed_at = proto_ts_to_offset(ts);
            } else if use_mask {
                entry.completed_at = None;
            }
        }

        entry.updated_at = now;
        self.state
            .store
            .upsert_library_entry(profile.profile_id, media_id, entry.clone(), None)
            .await
            .map_err(|e| ConnectError::internal(format!("upsert_library_entry failed: {e}")))?;

        push_single_entry_best_effort(
            &self.state,
            profile.profile_id,
            &media,
            &entry,
            clear_score,
            clear_notes,
            clear_custom_lists,
        )
        .await;

        Ok(Response::new(UpdateLibraryEntryResponse {
            entry: MessageField::some(library_entry_to_proto(profile.profile_id, &media, &entry)),
            ..Default::default()
        }))
    }

    async fn delete_library_entry<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, DeleteLibraryEntryRequest>,
    ) -> ServiceResult<impl Encodable<DeleteLibraryEntryResponse> + Send + use<'a>> {
        let caller = require_caller(&self.state, &ctx).await?;
        let req = request.to_owned_message();
        let profile = require_owned_profile(&self.state, &caller, &req.profile_id).await?;
        let media_id = parse_uuid(&req.canonical_media_id, "canonical_media_id")?;

        let media = self.state.store.get_media(media_id).await.ok().flatten();
        let deleted = self
            .state
            .store
            .delete_library_entry(profile.profile_id, media_id)
            .await
            .map_err(|e| ConnectError::internal(format!("delete_library_entry failed: {e}")))?;

        if deleted && let Some(m) = media {
            delete_single_entry_best_effort(&self.state, profile.profile_id, &m).await;
        }

        Ok(Response::new(DeleteLibraryEntryResponse {
            deleted,
            ..Default::default()
        }))
    }

    async fn mark_episode_watched<'a>(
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

        let _ = self
            .state
            .store
            .claim_idempotency_key(&req.idempotency_key)
            .await;

        self.state
            .store
            .upsert_watched_episode(WatchedEpisodeRecord {
                profile_id: profile.profile_id,
                canonical_media_id: media_id,
                canonical_episode_id: ep_id,
                position_seconds: req.position_seconds.unwrap_or(0.0),
                duration_seconds: req.duration_seconds.unwrap_or(0.0),
                completed: req.watched,
                watched_at: now,
            })
            .await
            .map_err(|e| ConnectError::internal(format!("upsert_watched_episode failed: {e}")))?;

        let completed_count = self
            .state
            .store
            .count_completed_episodes(profile.profile_id, media_id)
            .await
            .unwrap_or(1);

        let mut entry = self
            .state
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

        self.state
            .store
            .upsert_library_entry(profile.profile_id, media_id, entry.clone(), Some(now))
            .await
            .map_err(|e| ConnectError::internal(format!("upsert_library_entry failed: {e}")))?;

        push_single_entry_best_effort(
            &self.state,
            profile.profile_id,
            &media,
            &entry,
            false,
            false,
            false,
        )
        .await;

        Ok(Response::new(MarkEpisodeWatchedResponse {
            entry: MessageField::some(library_entry_to_proto(profile.profile_id, &media, &entry)),
            ..Default::default()
        }))
    }

    async fn list_sync_conflicts<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, ListSyncConflictsRequest>,
    ) -> ServiceResult<impl Encodable<ListSyncConflictsResponse> + Send + use<'a>> {
        let caller = require_caller(&self.state, &ctx).await?;
        let req = request.to_owned_message();
        let profile = require_owned_profile(&self.state, &caller, &req.profile_id).await?;
        let limit = req
            .page
            .as_option()
            .map(|p| p.page_size)
            .filter(|&n| n > 0)
            .unwrap_or(50) as usize;

        let raw = self
            .state
            .store
            .list_open_conflicts(Some(profile.profile_id), limit)
            .await
            .map_err(|e| ConnectError::internal(format!("list_open_conflicts failed: {e}")))?;

        let mut conflicts = Vec::with_capacity(raw.len());
        for c in raw {
            let domain = self
                .state
                .store
                .get_media(c.canonical_media_id)
                .await
                .ok()
                .flatten()
                .map(|m| m.domain)
                .unwrap_or(MediaDomain::Anime);
            conflicts.push(conflict_to_proto(&c, domain));
        }
        let total = conflicts.len() as u64;

        Ok(Response::new(ListSyncConflictsResponse {
            conflicts,
            page: MessageField::some(PageResponse {
                next_page_token: String::new(),
                total_size: Some(total),
                ..Default::default()
            }),
            ..Default::default()
        }))
    }

    async fn resolve_sync_conflict<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, ResolveSyncConflictRequest>,
    ) -> ServiceResult<impl Encodable<ResolveSyncConflictResponse> + Send + use<'a>> {
        let caller = require_caller(&self.state, &ctx).await?;
        let req = request.to_owned_message();
        let profile = require_owned_profile(&self.state, &caller, &req.profile_id).await?;
        let conflict_id = parse_uuid(&req.conflict_id, "conflict_id")?;

        let conflict = self
            .state
            .store
            .resolve_sync_conflict(conflict_id, profile.profile_id)
            .await
            .map_err(|e| ConnectError::internal(format!("resolve_sync_conflict failed: {e}")))?
            .ok_or_else(|| ConnectError::not_found("open sync conflict not found"))?;

        let media = self
            .state
            .store
            .get_media(conflict.canonical_media_id)
            .await
            .map_err(|e| ConnectError::internal(format!("get_media failed: {e}")))?
            .ok_or_else(|| ConnectError::not_found("canonical media not found"))?;

        let mut entry = self
            .state
            .store
            .get_library_entry(profile.profile_id, conflict.canonical_media_id)
            .await
            .map_err(|e| ConnectError::internal(format!("get_library_entry failed: {e}")))?
            .unwrap_or(LibraryEntryState {
                status: WatchStatus::PlanToWatch,
                progress_count: 0,
                rewatch_count: 0,
                score_normalized: None,
                started_at: None,
                completed_at: None,
                notes: String::new(),
                is_private: false,
                custom_lists: Vec::new(),
                updated_at: OffsetDateTime::now_utc(),
            });

        if req.resolution.as_known() == Some(ProtoConflictPolicy::CONFLICT_POLICY_PREFER_REMOTE) {
            match conflict.field_name.as_str() {
                "status" => {
                    if let Some(st) = WatchStatus::parse(&conflict.remote_value) {
                        entry.status = st;
                    }
                }
                "progress_count" => {
                    if let Ok(p) = conflict.remote_value.parse::<u32>() {
                        entry.progress_count = p;
                    }
                }
                "score_normalized" => {
                    entry.score_normalized = conflict.remote_value.parse::<u8>().ok();
                }
                _ => {}
            }
            entry.updated_at = OffsetDateTime::now_utc();
            self.state
                .store
                .upsert_library_entry(
                    profile.profile_id,
                    conflict.canonical_media_id,
                    entry.clone(),
                    None,
                )
                .await
                .map_err(|e| ConnectError::internal(format!("upsert_library_entry failed: {e}")))?;
        }

        Ok(Response::new(ResolveSyncConflictResponse {
            entry: MessageField::some(library_entry_to_proto(profile.profile_id, &media, &entry)),
            ..Default::default()
        }))
    }

    async fn trigger_library_sync<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, TriggerLibrarySyncRequest>,
    ) -> ServiceResult<impl Encodable<TriggerLibrarySyncResponse> + Send + use<'a>> {
        let caller = require_caller(&self.state, &ctx).await?;
        let req = request.to_owned_message();
        let profile = require_owned_profile(&self.state, &caller, &req.profile_id).await?;
        let pull = req.pull_remote || (!req.pull_remote && !req.push_local);
        let push = req.push_local || (!req.pull_remote && !req.push_local);

        let summary = sync_profile_trackers(
            &self.state,
            profile.profile_id,
            req.plugin_id.as_deref(),
            pull,
            push,
        )
        .await
        .map_err(|e| ConnectError::unavailable(format!("library sync failed: {e}")))?;

        Ok(Response::new(TriggerLibrarySyncResponse {
            imported_entries: summary.imported,
            updated_entries: summary.updated,
            deleted_entries: summary.deleted,
            pushed_entries: summary.pushed,
            open_conflicts: summary.conflicts,
            synced_at: MessageField::some(chrono_to_proto_ts(OffsetDateTime::now_utc())),
            ..Default::default()
        }))
    }
}

fn parse_uuid(raw: &str, field: &str) -> Result<Uuid, ConnectError> {
    Uuid::parse_str(raw.trim())
        .map_err(|_| ConnectError::invalid_argument(format!("{field} must be a valid UUID")))
}
