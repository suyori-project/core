//! `suyori.api.v1.WatchTogetherService` — PostgreSQL-persisted Watch Together rooms
//! synchronized across replicas via `ActiveEventBus`.

use std::sync::Arc;

use suyori_contracts::buffa::MessageField;
use suyori_contracts::connectrpc::{
    ConnectError, Encodable, RequestContext, Response, ServiceRequest, ServiceResult,
};
use suyori_contracts::suyori::api::v1::{
    CreateWatchTogetherRoomRequest, CreateWatchTogetherRoomResponse, JoinWatchTogetherRoomRequest,
    JoinWatchTogetherRoomResponse, LeaveWatchTogetherRoomRequest, LeaveWatchTogetherRoomResponse,
    SyncWatchTogetherStateRequest, SyncWatchTogetherStateResponse, WatchTogetherService,
};
use suyori_domain::media::MediaDomain;
use suyori_domain::watch_together::{LeaveOutcome, WatchTogetherRoomState};
use suyori_infra::EventEnvelope;
use time::OffsetDateTime;
use uuid::Uuid;

use crate::auth_ctx::{require_caller, require_owned_profile};
use crate::state::CoreState;

use super::conversions::room_to_proto;

/// ConnectRPC `WatchTogetherService` handler.
pub struct WatchTogetherServiceImpl {
    pub(crate) state: Arc<CoreState>,
}

impl WatchTogetherServiceImpl {
    pub(crate) fn new(state: Arc<CoreState>) -> Self {
        Self { state }
    }
}

impl WatchTogetherService for WatchTogetherServiceImpl {
    async fn create_watch_together_room<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, CreateWatchTogetherRoomRequest>,
    ) -> ServiceResult<impl Encodable<CreateWatchTogetherRoomResponse> + Send + use<'a>> {
        let caller = require_caller(&self.state, &ctx).await?;
        let req = request.to_owned_message();
        let profile = require_owned_profile(&self.state, &caller, &req.profile_id).await?;
        let media_id = parse_uuid(&req.canonical_media_id, "canonical_media_id")?;
        let ep_id = req
            .canonical_episode_id
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .map(|s| parse_uuid(s, "canonical_episode_id"))
            .transpose()?;

        let media = self
            .state
            .store
            .get_media(media_id)
            .await
            .map_err(|e| ConnectError::internal(format!("get_media failed: {e}")))?
            .ok_or_else(|| ConnectError::not_found("canonical media not found"))?;

        let room = WatchTogetherRoomState::create(
            profile.profile_id,
            media_id,
            ep_id,
            OffsetDateTime::now_utc(),
        );
        self.state
            .store
            .upsert_watch_together_room(room.clone())
            .await
            .map_err(|e| ConnectError::internal(format!("create room failed: {e}")))?;
        self.state.metrics.active_watch_together_rooms.inc();

        self.state
            .event_bus
            .publish(EventEnvelope {
                id: Uuid::now_v7(),
                topic: format!("watch_together.{}", room.room_id),
                payload: serde_json::to_value(&room).unwrap_or_default(),
                emitted_at: OffsetDateTime::now_utc(),
            })
            .await;

        Ok(Response::new(CreateWatchTogetherRoomResponse {
            room: MessageField::some(room_to_proto(&room, media.domain)),
            ..Default::default()
        }))
    }

    async fn join_watch_together_room<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, JoinWatchTogetherRoomRequest>,
    ) -> ServiceResult<impl Encodable<JoinWatchTogetherRoomResponse> + Send + use<'a>> {
        let caller = require_caller(&self.state, &ctx).await?;
        let req = request.to_owned_message();
        let profile = require_owned_profile(&self.state, &caller, &req.profile_id).await?;
        let room_id = parse_uuid(&req.room_id, "room_id")?;

        let mut room = self
            .state
            .store
            .get_watch_together_room(room_id)
            .await
            .map_err(|e| ConnectError::internal(format!("get room failed: {e}")))?
            .ok_or_else(|| ConnectError::not_found("Watch Together room not found"))?;

        room.join(profile.profile_id, OffsetDateTime::now_utc());
        self.state
            .store
            .upsert_watch_together_room(room.clone())
            .await
            .map_err(|e| ConnectError::internal(format!("join room failed: {e}")))?;

        let domain = self
            .state
            .store
            .get_media(room.canonical_media_id)
            .await
            .ok()
            .flatten()
            .map(|m| m.domain)
            .unwrap_or(MediaDomain::Anime);

        Ok(Response::new(JoinWatchTogetherRoomResponse {
            room: MessageField::some(room_to_proto(&room, domain)),
            ..Default::default()
        }))
    }

    async fn sync_watch_together_state<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, SyncWatchTogetherStateRequest>,
    ) -> ServiceResult<impl Encodable<SyncWatchTogetherStateResponse> + Send + use<'a>> {
        let caller = require_caller(&self.state, &ctx).await?;
        let req = request.to_owned_message();
        let profile = require_owned_profile(&self.state, &caller, &req.profile_id).await?;
        let room_id = parse_uuid(&req.room_id, "room_id")?;

        let mut room = self
            .state
            .store
            .get_watch_together_room(room_id)
            .await
            .map_err(|e| ConnectError::internal(format!("get room failed: {e}")))?
            .ok_or_else(|| ConnectError::not_found("Watch Together room not found"))?;

        if !room.participants.contains(&profile.profile_id) {
            return Err(ConnectError::permission_denied(
                "profile is not a participant in this Watch Together room",
            ));
        }

        room.apply_sync(
            profile.profile_id,
            req.playing,
            req.position_seconds,
            req.playback_rate,
            req.expected_revision,
            OffsetDateTime::now_utc(),
        )
        .map_err(|e| ConnectError::failed_precondition(e.to_string()))?;

        self.state
            .store
            .upsert_watch_together_room(room.clone())
            .await
            .map_err(|e| ConnectError::internal(format!("sync room failed: {e}")))?;

        self.state
            .event_bus
            .publish(EventEnvelope {
                id: Uuid::now_v7(),
                topic: format!("watch_together.{}", room.room_id),
                payload: serde_json::to_value(&room).unwrap_or_default(),
                emitted_at: OffsetDateTime::now_utc(),
            })
            .await;

        let domain = self
            .state
            .store
            .get_media(room.canonical_media_id)
            .await
            .ok()
            .flatten()
            .map(|m| m.domain)
            .unwrap_or(MediaDomain::Anime);

        Ok(Response::new(SyncWatchTogetherStateResponse {
            room: MessageField::some(room_to_proto(&room, domain)),
            ..Default::default()
        }))
    }

    async fn leave_watch_together_room<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, LeaveWatchTogetherRoomRequest>,
    ) -> ServiceResult<impl Encodable<LeaveWatchTogetherRoomResponse> + Send + use<'a>> {
        let caller = require_caller(&self.state, &ctx).await?;
        let req = request.to_owned_message();
        let profile = require_owned_profile(&self.state, &caller, &req.profile_id).await?;
        let room_id = parse_uuid(&req.room_id, "room_id")?;

        if let Some(mut room) = self
            .state
            .store
            .get_watch_together_room(room_id)
            .await
            .map_err(|e| ConnectError::internal(format!("get room failed: {e}")))?
        {
            if matches!(
                room.leave(profile.profile_id, OffsetDateTime::now_utc()),
                LeaveOutcome::ClosedEmpty
            ) {
                let _ = self.state.store.delete_watch_together_room(room_id).await;
                self.state.metrics.active_watch_together_rooms.dec();
            } else {
                let _ = self.state.store.upsert_watch_together_room(room).await;
            }
        }

        Ok(Response::new(LeaveWatchTogetherRoomResponse::default()))
    }
}

fn parse_uuid(raw: &str, field: &str) -> Result<Uuid, ConnectError> {
    Uuid::parse_str(raw.trim())
        .map_err(|_| ConnectError::invalid_argument(format!("{field} must be a valid UUID")))
}
