//! One contract-defined ProtoJSON envelope per WebSocket text frame.

use std::sync::Arc;
use std::time::Duration;

use axum::extract::{
    Path, Query, State, WebSocketUpgrade,
    ws::{Message, WebSocket},
};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use suyori_contracts::connectrpc::{ErrorCode, RequestContext};
use suyori_contracts::suyori::api::v1::{
    WatchTogetherEnvelope, WatchTogetherEventKind as Kind, WatchTogetherSyncEvent,
    watch_together_envelope::Payload,
};
use suyori_infra::{PresenceRecord, PresenceStore};
use time::OffsetDateTime;
use tokio::sync::broadcast::error::RecvError;
use tokio::time::{MissedTickBehavior, interval, timeout};
use uuid::Uuid;

use super::{CoreState, Room, authenticate, load, snapshot, sync};

#[derive(Deserialize)]
pub(crate) struct JoinQuery {
    profile_id: Uuid,
}

pub(crate) async fn upgrade(
    State(state): State<Arc<CoreState>>,
    Path(id): Path<Uuid>,
    Query(query): Query<JoinQuery>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Result<Response, StatusCode> {
    let config = &state.effective_config.config;
    if config.infrastructure.client_transport.backend == "sse" {
        return Err(StatusCode::NOT_FOUND);
    }
    // WebSockets are outside CORS. Reject untrusted browser origins before upgrade.
    if let Some(origin) = headers.get(header::ORIGIN) {
        if !config
            .server
            .cors_allowed_origins
            .iter()
            .any(|o| o.trim() == origin)
            || origin == "null"
        {
            return Err(StatusCode::FORBIDDEN);
        }
    } else if headers.contains_key(header::COOKIE) {
        return Err(StatusCode::FORBIDDEN);
    }
    let ctx = RequestContext::new(headers);
    let profile = query.profile_id.to_string();
    authenticate(&state, &ctx, &profile)
        .await
        .map_err(|e| match e.code {
            ErrorCode::Unauthenticated => StatusCode::UNAUTHORIZED,
            ErrorCode::PermissionDenied => StatusCode::FORBIDDEN,
            _ => StatusCode::SERVICE_UNAVAILABLE,
        })?;
    let room = load(&state, id).await.map_err(|_| StatusCode::NOT_FOUND)?;
    if !room.participants.contains(&query.profile_id) {
        return Err(StatusCode::FORBIDDEN);
    }
    Ok(ws
        .max_frame_size(8192)
        .max_message_size(8192)
        .on_upgrade(move |socket| async move {
            let connection = Connection {
                id: Uuid::now_v7(),
                profile,
                profile_id: query.profile_id,
                room_id: id,
                ctx,
                state,
            };
            let _ = connection.run(socket).await;
            if connection
                .state
                .presence
                .disconnect(connection.profile_id, connection.id)
                .await
                .is_err()
            {
                tracing::warn!("failed to clear room presence, awaiting expiry");
            }
        })
        .into_response())
}

struct Connection {
    id: Uuid,
    profile: String,
    profile_id: Uuid,
    room_id: Uuid,
    ctx: RequestContext,
    state: Arc<CoreState>,
}

impl Connection {
    async fn run(&self, mut socket: WebSocket) -> Result<(), ()> {
        let state = &self.state;
        let topic = format!("watch_together.{}", self.room_id);
        let seconds = state
            .effective_config
            .config
            .infrastructure
            .client_transport
            .heartbeat_seconds;
        let mut heartbeat = interval(Duration::from_secs(u64::from(seconds)));
        heartbeat.set_missed_tick_behavior(MissedTickBehavior::Skip);
        heartbeat.tick().await;
        let mut missed = 0;
        // Subscribe before reading the initial snapshot to close the join/update race.
        let mut events = state.event_bus.subscribe();
        let mut current = load(state, self.room_id).await.map_err(|_| ())?;
        if !current.participants.contains(&self.profile_id) {
            return Err(());
        }
        self.refresh_presence(seconds).await?;
        self.send(
            &mut socket,
            Kind::WATCH_TOGETHER_EVENT_KIND_SNAPSHOT,
            Some(&current),
        )
        .await?;
        loop {
            let mut force_snapshot = false;
            let incoming = tokio::select! {
                message = socket.recv() => match message {
                    Some(Ok(Message::Text(text))) => {
                        let envelope: WatchTogetherEnvelope = serde_json::from_str(&text).map_err(|_| ())?;
                        let Some(Payload::Sync(req)) = envelope.payload else { return Err(()) };
                        if req.profile_id != self.profile || req.room_id != self.room_id.to_string() {
                            return Err(());
                        }
                        Some(req)
                    }
                    Some(Ok(Message::Pong(_))) => { missed = 0; continue; }
                    Some(Ok(Message::Ping(_))) => continue,
                    _ => return Ok(()),
                },
                event = events.recv() => {
                    match event {
                        Ok(e) if e.topic != topic => continue,
                        Ok(_) => {},
                        Err(RecvError::Lagged(_)) => force_snapshot = true,
                        Err(RecvError::Closed) => return Ok(()),
                    }
                    None
                }
                _ = heartbeat.tick() => {
                    if missed >= 2 { return Ok(()) }
                    missed += 1;
                    write(&mut socket, Message::Ping(Default::default())).await?;
                    self.refresh_presence(seconds).await?;
                    None
                }
            };

            // The initial HTTP session can expire or be revoked during a long-lived socket.
            let actor = authenticate(state, &self.ctx, &self.profile)
                .await
                .map_err(|_| ())?;
            if let Some(req) = incoming {
                match sync(state, &actor, &req).await {
                    Ok(_) => {}
                    Err(e) if e.code == ErrorCode::FailedPrecondition => force_snapshot = true,
                    Err(_) => return Err(()),
                }
            }
            let next = state.store.room(self.room_id).await.map_err(|_| ())?;
            let Some(next) = next.filter(|r| r.participants.contains(&self.profile_id)) else {
                self.send(
                    &mut socket,
                    Kind::WATCH_TOGETHER_EVENT_KIND_ROOM_CLOSED,
                    None,
                )
                .await?;
                return Ok(());
            };
            if !force_snapshot && next.revision <= current.revision {
                continue;
            }
            let kind = if force_snapshot || next.revision != current.revision + 1 {
                Kind::WATCH_TOGETHER_EVENT_KIND_SNAPSHOT
            } else {
                transition(&current, &next)
            };
            self.send(&mut socket, kind, Some(&next)).await?;
            current = next;
        }
    }

    async fn refresh_presence(&self, seconds: u32) -> Result<(), ()> {
        self.state
            .presence
            .upsert(PresenceRecord {
                profile_id: self.profile_id,
                payload: serde_json::json!({"room_id":self.room_id,"connection":self.id}),
                expires_at: OffsetDateTime::now_utc()
                    + time::Duration::seconds(i64::from(seconds) * 3),
            })
            .await
            .map_err(|_| ())
    }

    async fn send(
        &self,
        socket: &mut WebSocket,
        kind: Kind,
        room: Option<&Room>,
    ) -> Result<(), ()> {
        let room = match room {
            Some(r) => Some(snapshot(&self.state, r).await.map_err(|_| ())?),
            None => None,
        };
        let event = WatchTogetherSyncEvent {
            kind: kind.into(),
            room: room.into(),
            ..Default::default()
        };
        let frame = WatchTogetherEnvelope {
            payload: Some(event.into()),
            ..Default::default()
        };
        let text = serde_json::to_string(&frame).map_err(|_| ())?;
        write(socket, Message::Text(text.into())).await
    }
}

async fn write(socket: &mut WebSocket, message: Message) -> Result<(), ()> {
    timeout(Duration::from_secs(5), socket.send(message))
        .await
        .map_err(|_| ())?
        .map_err(|_| ())
}

fn transition(previous: &Room, current: &Room) -> Kind {
    if previous.participants != current.participants {
        Kind::WATCH_TOGETHER_EVENT_KIND_PARTICIPANTS_CHANGED
    } else if previous.playing != current.playing {
        if current.playing {
            Kind::WATCH_TOGETHER_EVENT_KIND_PLAY
        } else {
            Kind::WATCH_TOGETHER_EVENT_KIND_PAUSE
        }
    } else if previous.playback_rate != current.playback_rate {
        Kind::WATCH_TOGETHER_EVENT_KIND_RATE_CHANGE
    } else {
        Kind::WATCH_TOGETHER_EVENT_KIND_SEEK
    }
}
