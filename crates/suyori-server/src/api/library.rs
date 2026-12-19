//! `suyori.api.v1.LibraryService` — PostgreSQL-backed per-profile canonical library,
//! `FieldMask` clear semantics, conflict resolution, and live tracker synchronization.

mod mutations;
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

use super::conversions::{
    conflict_to_proto, library_entry_to_proto, proto_domain_to_domain, proto_watch_status_to_domain,
};
use super::sync_runtime::sync_profile_trackers;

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
        self.update_library_entry_impl(ctx, request).await
    }

    async fn delete_library_entry<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, DeleteLibraryEntryRequest>,
    ) -> ServiceResult<impl Encodable<DeleteLibraryEntryResponse> + Send + use<'a>> {
        self.delete_library_entry_impl(ctx, request).await
    }

    async fn mark_episode_watched<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, MarkEpisodeWatchedRequest>,
    ) -> ServiceResult<impl Encodable<MarkEpisodeWatchedResponse> + Send + use<'a>> {
        self.mark_episode_watched_impl(ctx, request).await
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
        .map_err(|reason| {
            if reason == crate::runtime::BUSY {
                ConnectError::unavailable("tracker is still busy, retry synchronization")
            } else {
                ConnectError::unavailable("library sync failed")
            }
        })?;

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
