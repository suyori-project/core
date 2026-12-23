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
use suyori_domain::sync::{ConflictPolicy, LibraryEntryState, WatchStatus};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::auth_ctx::{require_caller, require_owned_profile};
use crate::registry::chrono_to_proto_ts;
use crate::state::CoreState;

use super::conversions::{
    attach_entry_progress, conflict_to_proto, library_entry_to_proto, media_to_proto,
    proto_domain_to_domain, proto_watch_status_to_domain,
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
                let progress = self
                    .state
                    .store
                    .load_entry_progress(profile.profile_id, media_id)
                    .await
                    .map_err(|_| ConnectError::internal("progress lookup failed"))?;
                let mut item = library_entry_to_proto(profile.profile_id, &media, &e);
                attach_entry_progress(&mut item, Some(&progress));
                MessageField::some(item)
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
        let domain = req
            .domain
            .map(|d| {
                proto_domain_to_domain(d)
                    .ok_or_else(|| ConnectError::invalid_argument("invalid library domain"))
            })
            .transpose()?;
        let statuses: Vec<WatchStatus> = req
            .statuses
            .iter()
            .map(|s| {
                proto_watch_status_to_domain(*s)
                    .ok_or_else(|| ConnectError::invalid_argument("invalid watch status"))
            })
            .collect::<Result<_, _>>()?;
        let size = match req.page.page_size {
            0 => 50,
            n => n.min(200),
        };
        let offset = match req.page.page_token.as_str() {
            "" => 0,
            token => token
                .parse::<u32>()
                .ok()
                .filter(|v| *v <= u32::MAX - size)
                .ok_or_else(|| ConnectError::invalid_argument("invalid library page"))?,
        };
        let (rows, total) = self
            .state
            .store
            .owned_library_page(&profile, domain, &statuses, offset, size)
            .await
            .map_err(|_| ConnectError::internal("cannot list library entries"))?;
        let next_token = if u64::from(offset + size) < total {
            (offset + size).to_string()
        } else {
            String::new()
        };
        let media_ids: Vec<Uuid> = rows.iter().map(|(m, _)| m.canonical_id).collect();
        let progress_map = self
            .state
            .store
            .load_entry_progress_batch(profile.profile_id, &media_ids)
            .await
            .map_err(|_| ConnectError::internal("cannot load playback progress"))?;
        let mut entries = Vec::with_capacity(rows.len());
        let mut media = Vec::new();
        for (title, entry) in rows {
            let mut item = library_entry_to_proto(profile.profile_id, &title, &entry);
            attach_entry_progress(&mut item, progress_map.get(&title.canonical_id));
            if req.include_media {
                let mut details = media_to_proto(&title, profile.profile_id, None);
                details.profile_entry = MessageField::some(item.clone());
                media.push(details);
            }
            entries.push(item);
        }

        Ok(Response::new(ListLibraryEntriesResponse {
            entries,
            media,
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
        let size = match req.page.page_size {
            0 => 50,
            n => n.min(200),
        };
        let offset = match req.page.page_token.as_str() {
            "" => 0,
            token => token
                .parse::<u32>()
                .ok()
                .filter(|v| *v <= u32::MAX - size)
                .ok_or_else(|| ConnectError::invalid_argument("invalid conflict page"))?,
        };
        let rows = self
            .state
            .store
            .owned_conflicts(&profile, offset, size + 1)
            .await
            .map_err(|_| ConnectError::internal("cannot list conflicts"))?;
        let more = rows.len() > size as usize;
        let total = (!more).then_some(u64::from(offset) + rows.len() as u64);
        let mut conflicts = Vec::with_capacity(rows.len().min(size as usize));
        for (record, domain) in rows.into_iter().take(size as usize) {
            let display_name = self.state.plugins.display_name(&record.plugin_id).await;
            conflicts.push(conflict_to_proto(&record, domain, display_name));
        }
        Ok(Response::new(ListSyncConflictsResponse {
            conflicts,
            page: MessageField::some(PageResponse {
                next_page_token: if more {
                    (offset + size).to_string()
                } else {
                    String::new()
                },
                total_size: total,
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

        let choice = match req.resolution.as_known() {
            Some(ProtoConflictPolicy::CONFLICT_POLICY_PREFER_LOCAL) => ConflictPolicy::PreferLocal,
            Some(ProtoConflictPolicy::CONFLICT_POLICY_PREFER_REMOTE) => {
                ConflictPolicy::PreferRemote
            }
            Some(ProtoConflictPolicy::CONFLICT_POLICY_NON_REGRESSIVE_MERGE) => {
                ConflictPolicy::NonRegressiveMerge
            }
            _ => {
                return Err(ConnectError::invalid_argument(
                    "choose local, remote or non-regressive merge",
                ));
            }
        };
        let (media, resolved) = self
            .state
            .resolve_conflict(&profile, conflict_id, choice)
            .await
            .map_err(|_| ConnectError::internal("could not resolve conflict"))?
            .ok_or_else(|| ConnectError::not_found("open sync conflict not found"))?;
        let entry = match resolved {
            Some(e) => {
                let progress = self
                    .state
                    .store
                    .load_entry_progress(profile.profile_id, media.canonical_id)
                    .await
                    .map_err(|_| ConnectError::internal("progress lookup failed"))?;
                let mut item = library_entry_to_proto(profile.profile_id, &media, &e);
                attach_entry_progress(&mut item, Some(&progress));
                MessageField::some(item)
            }
            None => MessageField::none(),
        };
        Ok(Response::new(ResolveSyncConflictResponse {
            entry,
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
