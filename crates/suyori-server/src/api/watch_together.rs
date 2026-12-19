//! Authenticated Watch Together RPCs and shared room transitions.

mod socket;
pub(crate) use socket::upgrade;

use std::sync::Arc;

use suyori_contracts::buffa::MessageField;
use suyori_contracts::connectrpc::{
    ConnectError, Encodable, RequestContext, Response, ServiceRequest, ServiceResult,
};
use suyori_contracts::suyori::api::v1::{
    CreateWatchTogetherRoomRequest, CreateWatchTogetherRoomResponse, GetServerTimeRequest,
    GetServerTimeResponse, JoinWatchTogetherRoomRequest, JoinWatchTogetherRoomResponse,
    LeaveWatchTogetherRoomRequest, LeaveWatchTogetherRoomResponse, SyncWatchTogetherStateRequest,
    SyncWatchTogetherStateResponse, WatchTogetherRoom, WatchTogetherService,
};
use suyori_domain::DomainError;
use suyori_domain::watch_together::WatchTogetherRoomState as Room;
use suyori_infra::{ClientTransport, EventEnvelope};
use time::OffsetDateTime;
use uuid::Uuid;

use super::conversions::{episode_to_proto, room_to_proto};
use crate::auth_ctx::{require_caller, require_owned_profile};
use crate::registry::chrono_to_proto_ts;
use crate::state::CoreState;
use crate::store::ProfileRecord;

/// ConnectRPC Watch Together service on the public listener.
pub struct WatchTogetherServiceImpl {
    state: Arc<CoreState>,
}

impl WatchTogetherServiceImpl {
    pub(crate) fn new(state: Arc<CoreState>) -> Self {
        Self { state }
    }
}

impl WatchTogetherService for WatchTogetherServiceImpl {
    async fn get_server_time<'a>(
        &'a self,
        ctx: RequestContext,
        _request: ServiceRequest<'_, GetServerTimeRequest>,
    ) -> ServiceResult<impl Encodable<GetServerTimeResponse> + Send + use<'a>> {
        require_caller(&self.state, &ctx).await?;
        Ok(Response::new(GetServerTimeResponse {
            server_time: MessageField::some(chrono_to_proto_ts(OffsetDateTime::now_utc())),
            ..Default::default()
        }))
    }

    async fn create_watch_together_room<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, CreateWatchTogetherRoomRequest>,
    ) -> ServiceResult<impl Encodable<CreateWatchTogetherRoomResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let profile = authenticate(&self.state, &ctx, &req.profile_id).await?;
        let roles = &self.state.effective_config.config.identity.rbac.roles;
        if !roles.is_empty()
            && !profile
                .roles
                .iter()
                .any(|role| roles.get(role).is_some_and(|r| r.watch_together_host))
        {
            return Err(ConnectError::permission_denied(
                "room hosting is disabled for this role",
            ));
        }
        let media = parse_uuid(&req.canonical_media_id, "canonical_media_id")?;
        let episode = req
            .canonical_episode_id
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .map(|s| parse_uuid(s, "canonical_episode_id"))
            .transpose()?;
        let room = Room::create(
            profile.profile_id,
            media,
            episode,
            OffsetDateTime::now_utc(),
        );
        let snapshot = snapshot(&self.state, &room).await?;
        save(&self.state, &room, None, &profile).await?;
        self.state.metrics.active_watch_together_rooms.inc();
        Ok(Response::new(CreateWatchTogetherRoomResponse {
            room: MessageField::some(snapshot),
            ..Default::default()
        }))
    }

    async fn join_watch_together_room<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, JoinWatchTogetherRoomRequest>,
    ) -> ServiceResult<impl Encodable<JoinWatchTogetherRoomResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let profile = authenticate(&self.state, &ctx, &req.profile_id).await?;
        let id = parse_uuid(&req.room_id, "room_id")?;
        let mut room = load(&self.state, id).await?;
        let previous = room.revision;
        room.join(profile.profile_id, OffsetDateTime::now_utc());
        if previous != room.revision {
            save(&self.state, &room, Some(previous), &profile).await?;
        }
        Ok(Response::new(JoinWatchTogetherRoomResponse {
            room: MessageField::some(snapshot(&self.state, &room).await?),
            ..Default::default()
        }))
    }

    async fn sync_watch_together_state<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, SyncWatchTogetherStateRequest>,
    ) -> ServiceResult<impl Encodable<SyncWatchTogetherStateResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let profile = authenticate(&self.state, &ctx, &req.profile_id).await?;
        let room = sync(&self.state, &profile, &req).await?;
        Ok(Response::new(SyncWatchTogetherStateResponse {
            room: MessageField::some(snapshot(&self.state, &room).await?),
            ..Default::default()
        }))
    }

    async fn leave_watch_together_room<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, LeaveWatchTogetherRoomRequest>,
    ) -> ServiceResult<impl Encodable<LeaveWatchTogetherRoomResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let profile = authenticate(&self.state, &ctx, &req.profile_id).await?;
        let id = parse_uuid(&req.room_id, "room_id")?;
        if let Some(mut room) = self
            .state
            .store
            .room(id)
            .await
            .map_err(ConnectError::internal)?
            && room.participants.contains(&profile.profile_id)
        {
            let previous = room.revision;
            room.leave(profile.profile_id, OffsetDateTime::now_utc());
            save(&self.state, &room, Some(previous), &profile).await?;
            if room.participants.is_empty() {
                self.state.metrics.active_watch_together_rooms.dec();
            }
        }
        Ok(Response::new(LeaveWatchTogetherRoomResponse::default()))
    }
}

async fn authenticate(
    state: &CoreState,
    ctx: &RequestContext,
    profile_id: &str,
) -> Result<ProfileRecord, ConnectError> {
    let caller = require_caller(state, ctx).await?;
    require_owned_profile(state, &caller, profile_id).await
}

async fn load(state: &CoreState, id: Uuid) -> Result<Room, ConnectError> {
    state
        .store
        .room(id)
        .await
        .map_err(ConnectError::internal)?
        .ok_or_else(|| ConnectError::not_found("room not found"))
}

async fn snapshot(state: &CoreState, room: &Room) -> Result<WatchTogetherRoom, ConnectError> {
    let id = room.canonical_media_id;
    let media = state
        .store
        .get_media(id)
        .await
        .map_err(|_| ConnectError::internal("media lookup failed"))?
        .ok_or_else(|| ConnectError::not_found("canonical media not found"))?;
    let mut proto = room_to_proto(room, media.domain);
    if let Some(ep_id) = room.canonical_episode_id {
        let episode = state
            .store
            .list_episodes(id)
            .await
            .map_err(|_| ConnectError::internal("episode lookup failed"))?
            .into_iter()
            .find(|ep| ep.canonical_episode_id == ep_id)
            .ok_or_else(|| {
                ConnectError::invalid_argument("episode does not belong to the room media")
            })?;
        proto.episode = episode_to_proto(&episode).episode_ref;
    }
    Ok(proto)
}

async fn sync(
    state: &CoreState,
    profile: &ProfileRecord,
    req: &SyncWatchTogetherStateRequest,
) -> Result<Room, ConnectError> {
    let id = parse_uuid(&req.room_id, "room_id")?;
    let mut room = load(state, id).await?;
    if !room.participants.contains(&profile.profile_id) {
        return Err(ConnectError::permission_denied("room membership required"));
    }
    room.apply_sync(
        profile.profile_id,
        req.playing,
        req.position_seconds,
        req.playback_rate,
        req.expected_revision,
        OffsetDateTime::now_utc(),
    )
    .map_err(|e| match e {
        DomainError::Forbidden(_) => ConnectError::permission_denied(e.to_string()),
        DomainError::RevisionMismatch { .. } => ConnectError::failed_precondition(e.to_string()),
        _ => ConnectError::invalid_argument(e.to_string()),
    })?;
    save(state, &room, Some(req.expected_revision), profile).await?;
    Ok(room)
}

async fn save(
    state: &CoreState,
    room: &Room,
    previous: Option<u64>,
    actor: &ProfileRecord,
) -> Result<(), ConnectError> {
    if !state
        .store
        .save_room(room, previous, actor.profile_id, actor.user_id)
        .await
        .map_err(ConnectError::internal)?
    {
        return Err(ConnectError::failed_precondition("room revision changed"));
    }
    // Keep NOTIFY under its payload limit. Receivers authenticate and read current state.
    if state
        .event_bus
        .dispatch(EventEnvelope {
            id: Uuid::now_v7(),
            topic: format!("watch_together.{}", room.room_id),
            payload: serde_json::json!({"revision":room.revision}),
            emitted_at: OffsetDateTime::now_utc(),
        })
        .await
        .is_err()
    {
        tracing::warn!("room notification unavailable, sockets will reconcile on heartbeat");
    }
    Ok(())
}

fn parse_uuid(raw: &str, field: &str) -> Result<Uuid, ConnectError> {
    Uuid::parse_str(raw.trim())
        .map_err(|_| ConnectError::invalid_argument(format!("{field} must be a valid UUID")))
}
