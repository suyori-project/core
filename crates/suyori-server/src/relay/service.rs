//! Authenticated internal `suyori.relay.v1.RelayControlService` ConnectRPC handler.

use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use subtle::ConstantTimeEq;
use suyori_contracts::buffa::{EnumValue, MessageField};
use suyori_contracts::connectrpc::{
    ConnectError, Encodable, RequestContext, Response, Router, ServiceRequest, ServiceResult,
    ServiceStream,
};
use suyori_contracts::suyori::common::v1::EpisodeRef;
use suyori_contracts::suyori::plugin::v1::{
    GetStorageDirectUrlRequest, ReleaseCandidate, ReleaseSourceSessionRequest,
    ResolveStreamRequest, SourcePluginServiceClient, StoragePluginServiceClient,
};
use suyori_contracts::suyori::relay::v1::{
    RelayControlService, RelayControlServiceExt, RelayDestinationPolicy, RelayGrant,
    RelayGrantKind, RelayGrantLimits, RenewRelayGrantRequest, RenewRelayGrantResponse,
    ResolveRelayGrantRequest, ResolveRelayGrantResponse, RevocationEvent, RevocationEventKind,
    WatchRevocationsRequest, WatchRevocationsResponse,
};
use time::OffsetDateTime;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

use crate::api::conversions::proto_ts_to_offset;
use crate::api::playback::helpers::valid_url;
use crate::registry::{PluginRegistry, chrono_to_proto_ts};
use crate::state::CoreState;

use super::store::{
    RelayGrantMeta, RenewalRecipe, ReplayOutcome, RevocationRecord, SourceSessionHandle,
    StoredRelayGrant,
};
use super::ticket::{TicketError, TicketKind};
use super::{RELAY_REVOCATION_TOPIC, build_proto_grant};

/// Internal `suyori.relay.v1.RelayControlService` handler backed by [`CoreState`].
pub struct RelayControlServiceImpl {
    state: Arc<CoreState>,
}

impl RelayControlServiceImpl {
    /// Construct a new `RelayControlService` handler.
    pub fn new(state: Arc<CoreState>) -> Self {
        Self { state }
    }

    fn require_relay_auth(&self, ctx: &RequestContext) -> Result<(), ConnectError> {
        let Some(expected) = self.state.secrets.relay_control_auth_token.as_deref() else {
            return Ok(());
        };
        let provided = ctx
            .header(http::header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|raw| raw.strip_prefix("Bearer "))
            .map(str::trim)
            .filter(|t| !t.is_empty())
            .ok_or_else(|| ConnectError::unauthenticated("missing relay control bearer token"))?;
        if provided.as_bytes().ct_eq(expected.as_bytes()).unwrap_u8() != 1 {
            return Err(ConnectError::unauthenticated(
                "invalid relay control bearer token",
            ));
        }
        Ok(())
    }

    fn require_signer(&self) -> Result<&super::ticket::TicketSigner, ConnectError> {
        self.state
            .relay_signer
            .as_ref()
            .ok_or_else(|| ConnectError::failed_precondition("media_relay is not configured"))
    }
}

/// Assemble a ConnectRPC router serving ONLY `suyori.relay.v1.RelayControlService`.
pub fn build_relay_control_router(state: Arc<CoreState>) -> Router {
    Arc::new(RelayControlServiceImpl::new(state)).register(Router::new())
}

/// Assemble an isolated Axum router serving `RelayControlService` and `/healthz`.
pub fn build_relay_control_axum_router(state: Arc<CoreState>) -> axum::Router {
    let service = build_relay_control_router(state).into_axum_service();
    axum::Router::new()
        .route(
            "/healthz",
            axum::routing::get(|| async {
                (
                    axum::http::StatusCode::OK,
                    axum::Json(serde_json::json!({ "status": "ok" })),
                )
            }),
        )
        .fallback_service(service)
}

impl RelayControlService for RelayControlServiceImpl {
    async fn resolve_relay_grant<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, ResolveRelayGrantRequest>,
    ) -> ServiceResult<impl Encodable<ResolveRelayGrantResponse> + Send + use<'a>> {
        self.require_relay_auth(&ctx)?;
        let signer = self.require_signer()?;
        let req = request.to_owned_message();
        let expected_kind = req
            .expected_kind
            .as_known()
            .and_then(TicketKind::from_proto);
        if req.expected_kind.as_known().is_none() {
            return Err(ConnectError::invalid_argument("unknown expected_kind"));
        }
        let claims = signer
            .verify(&req.ticket, expected_kind, false)
            .map_err(map_ticket_err)?;

        let Some((mut meta, mut payload)) = self
            .state
            .store
            .get_relay_grant(&claims.gid, &self.state.secrets.cipher)
            .await
            .map_err(|_| ConnectError::internal("relay grant lookup failed"))?
        else {
            return Err(ConnectError::not_found("relay grant not found"));
        };
        if meta.session_id.to_string() != claims.sid || meta.kind != claims.k {
            return Err(ConnectError::permission_denied(
                "ticket claims do not match relay grant",
            ));
        }
        if meta.revoked_at.is_some() {
            return Err(ConnectError::failed_precondition("relay grant revoked"));
        }
        if meta.expires_at <= OffsetDateTime::now_utc() {
            if !payload.renewable {
                return Err(ConnectError::failed_precondition("relay grant expired"));
            }
            let (renewed_meta, renewed_payload) =
                perform_grant_renewal(&self.state, meta, payload, &claims.gid).await?;
            meta = renewed_meta;
            payload = renewed_payload;
        }
        Ok(Response::new(ResolveRelayGrantResponse {
            grant: MessageField::some(build_proto_grant(&meta, &payload)),
            ..Default::default()
        }))
    }

    async fn renew_relay_grant<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, RenewRelayGrantRequest>,
    ) -> ServiceResult<impl Encodable<RenewRelayGrantResponse> + Send + use<'a>> {
        self.require_relay_auth(&ctx)?;
        let signer = self.require_signer()?;
        let req = request.to_owned_message();
        // Signature and shape must be valid; allow renewing a ticket whose short TTL
        // just elapsed while the owning playback session is still active.
        let claims = signer
            .verify(&req.ticket, None, true)
            .map_err(map_ticket_err)?;
        if !req.grant_id.is_empty() && req.grant_id != claims.gid {
            return Err(ConnectError::permission_denied(
                "grant_id does not match ticket",
            ));
        }
        let Some((meta, payload)) = self
            .state
            .store
            .get_relay_grant(&claims.gid, &self.state.secrets.cipher)
            .await
            .map_err(|_| ConnectError::internal("relay grant lookup failed"))?
        else {
            return Err(ConnectError::not_found("relay grant not found"));
        };
        if meta.session_id.to_string() != claims.sid || meta.kind != claims.k {
            return Err(ConnectError::permission_denied(
                "ticket claims do not match relay grant",
            ));
        }
        if meta.revoked_at.is_some() {
            return Err(ConnectError::failed_precondition("relay grant revoked"));
        }
        let now = OffsetDateTime::now_utc();
        // Concurrent renewal guard: return already-refreshed revision without hitting upstream again.
        if meta.revision > req.current_revision && meta.expires_at > now {
            return Ok(Response::new(RenewRelayGrantResponse {
                grant: MessageField::some(build_proto_grant(&meta, &payload)),
                ..Default::default()
            }));
        }
        let (updated_meta, updated_payload) =
            perform_grant_renewal(&self.state, meta, payload, &claims.gid).await?;
        Ok(Response::new(RenewRelayGrantResponse {
            grant: MessageField::some(build_proto_grant(&updated_meta, &updated_payload)),
            ..Default::default()
        }))
    }

    async fn watch_revocations(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, WatchRevocationsRequest>,
    ) -> ServiceResult<ServiceStream<impl Encodable<WatchRevocationsResponse> + Send + use<>>> {
        self.require_relay_auth(&ctx)?;
        let req = request.to_owned_message();
        let after_sequence = req.after_sequence;
        let revocation_cfg = self
            .state
            .effective_config
            .config
            .media_relay
            .as_ref()
            .map(|c| c.revocation.clone())
            .unwrap_or_default();
        let heartbeat_every = Duration::from_secs(revocation_cfg.heartbeat_seconds.max(1));
        let replay_buffer_size = revocation_cfg.replay_buffer_size;

        // Subscribe before reading the replay window so no event is lost in the handoff.
        let mut bus_rx = self.state.event_bus.subscribe();
        let initial = self
            .state
            .store
            .relay_revocations_since(after_sequence, replay_buffer_size)
            .await
            .map_err(|_| ConnectError::unavailable("revocation log unavailable"))?;

        let (tx, rx) = mpsc::channel::<Result<WatchRevocationsResponse, ConnectError>>(64);
        let state = Arc::clone(&self.state);
        let mut shutdown_rx = self.state.subscribe_shutdown();
        tokio::spawn(async move {
            let mut last_seq = after_sequence;
            match initial {
                ReplayOutcome::Events {
                    events,
                    head_sequence,
                } => {
                    for record in events {
                        last_seq = last_seq.max(record.sequence);
                        if tx
                            .send(Ok(wrap_event(record_to_proto(&record))))
                            .await
                            .is_err()
                        {
                            return;
                        }
                    }
                    last_seq = last_seq.max(head_sequence);
                }
                ReplayOutcome::FullClear { head_sequence } => {
                    last_seq = last_seq.max(head_sequence);
                    let clear = RevocationEvent {
                        sequence: last_seq,
                        kind: EnumValue::from(
                            RevocationEventKind::REVOCATION_EVENT_KIND_FULL_CLEAR,
                        ),
                        reason: "replay_window_exceeded".into(),
                        emitted_at: MessageField::some(chrono_to_proto_ts(
                            OffsetDateTime::now_utc(),
                        )),
                        ..Default::default()
                    };
                    if tx.send(Ok(wrap_event(clear))).await.is_err() {
                        return;
                    }
                }
            }

            // Emit an immediate initial heartbeat so newly connected `media-relay`
            // replicas become ready without waiting a full `heartbeat_seconds` interval.
            if tx
                .send(Ok(wrap_event(heartbeat_event(last_seq))))
                .await
                .is_err()
            {
                return;
            }

            if *shutdown_rx.borrow() {
                return;
            }

            let mut ticker = tokio::time::interval(heartbeat_every);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            ticker.tick().await; // consume immediate tick

            loop {
                tokio::select! {
                    changed = shutdown_rx.changed() => {
                        if changed.is_err() || *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    _ = ticker.tick() => {
                        if let Ok(head) = state.store.relay_revocation_head().await
                            && head > last_seq
                            && catch_up_revocations(
                                &state,
                                &tx,
                                &mut last_seq,
                                replay_buffer_size,
                                "heartbeat_catchup",
                            )
                            .await
                            .is_err()
                        {
                            break;
                        }
                        if tx.send(Ok(wrap_event(heartbeat_event(last_seq)))).await.is_err() {
                            break;
                        }
                    }
                    recv = bus_rx.recv() => {
                        match recv {
                            Ok(envelope) if envelope.topic == RELAY_REVOCATION_TOPIC => {
                                if let Ok(record) = serde_json::from_value::<RevocationRecord>(envelope.payload)
                                    && record.sequence > last_seq
                                {
                                    last_seq = record.sequence;
                                    if tx.send(Ok(wrap_event(record_to_proto(&record)))).await.is_err() {
                                        break;
                                    }
                                }
                            }
                            Ok(_) => {}
                            Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                                if catch_up_revocations(
                                    &state,
                                    &tx,
                                    &mut last_seq,
                                    replay_buffer_size,
                                    "stream_lagged",
                                )
                                .await
                                .is_err()
                                {
                                    break;
                                }
                            }
                            Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                        }
                    }
                }
            }
        });

        Response::stream_ok(ReceiverStream::new(rx))
    }
}

async fn perform_grant_renewal(
    state: &CoreState,
    meta: RelayGrantMeta,
    mut payload: StoredRelayGrant,
    grant_id: &str,
) -> Result<(RelayGrantMeta, StoredRelayGrant), ConnectError> {
    let live = state
        .store
        .is_playback_session_live(meta.session_id)
        .await
        .map_err(|_| ConnectError::internal("session liveness check failed"))?;
    if !live {
        super::revoke_session(state, meta.session_id, "expired").await;
        return Err(ConnectError::failed_precondition(
            "playback session is no longer active",
        ));
    }
    if !payload.renewable {
        return Err(ConnectError::failed_precondition(
            "relay grant is not renewable",
        ));
    }
    let Some(recipe) = payload.renewal.clone() else {
        return Err(ConnectError::failed_precondition(
            "relay grant has no renewal recipe",
        ));
    };

    let (fresh_url, fresh_headers, upstream_expiry, new_source_session) =
        refresh_upstream(state, &recipe).await?;
    let ttl_secs = state
        .effective_config
        .config
        .media_relay
        .as_ref()
        .map(|cfg| cfg.ticket_ttl_seconds)
        .unwrap_or(900);
    let max_exp = OffsetDateTime::now_utc() + time::Duration::seconds(ttl_secs as i64);
    let new_expires = upstream_expiry.map_or(max_exp, |exp| exp.min(max_exp));
    if new_expires <= OffsetDateTime::now_utc() {
        if let Some(orphan) = &new_source_session {
            release_source_session(state, orphan).await;
        }
        return Err(ConnectError::unavailable(
            "upstream returned an already-expired stream URL",
        ));
    }

    let previous_session = payload.active_source_session.clone();
    payload.upstream_url = fresh_url;
    payload.upstream_headers = fresh_headers;
    payload.active_source_session = new_source_session.clone();

    let cas_result = state
        .store
        .update_renewed_relay_grant(
            &meta,
            meta.revision,
            &payload,
            new_expires,
            &state.secrets.cipher,
        )
        .await;
    match cas_result {
        Ok(Some(new_rev)) => {
            // Release any previously renewed upstream source session superseded by this turnover.
            if let Some(prev) = previous_session
                && Some(&prev) != new_source_session.as_ref()
            {
                release_source_session(state, &prev).await;
            }
            let mut updated_meta = meta;
            updated_meta.revision = new_rev;
            updated_meta.expires_at = new_expires;
            Ok((updated_meta, payload))
        }
        Ok(None) => {
            // Another replica won the CAS race or revoked the grant; release our newly
            // opened upstream session so no source slot leaks.
            if let Some(orphan) = &new_source_session {
                release_source_session(state, orphan).await;
            }
            let Some((latest_meta, latest_payload)) = state
                .store
                .get_relay_grant(grant_id, &state.secrets.cipher)
                .await
                .map_err(|_| ConnectError::internal("relay grant lookup failed"))?
            else {
                return Err(ConnectError::not_found("relay grant not found"));
            };
            if latest_meta.revoked_at.is_some() {
                return Err(ConnectError::failed_precondition("relay grant revoked"));
            }
            Ok((latest_meta, latest_payload))
        }
        Err(_) => {
            if let Some(orphan) = &new_source_session {
                release_source_session(state, orphan).await;
            }
            Err(ConnectError::internal(
                "failed persisting renewed relay grant",
            ))
        }
    }
}

pub(super) async fn release_source_session(state: &CoreState, handle: &SourceSessionHandle) {
    let session_id = handle.session_id.clone();
    let result = state
        .plugins
        .execute_teardown(&handle.plugin, |cfg| async move {
            let client =
                SourcePluginServiceClient::new(PluginRegistry::http_client_for(&cfg)?, cfg);
            match client
                .release_source_session(ReleaseSourceSessionRequest {
                    session_id,
                    ..Default::default()
                })
                .await
            {
                Ok(_) => Ok(()),
                Err(err) if err.code == suyori_contracts::connectrpc::ErrorCode::NotFound => Ok(()),
                Err(_) => Err("upstream source release failed".to_owned()),
            }
        })
        .await;
    if result.is_err() {
        tracing::warn!(
            plugin_id = %handle.plugin,
            "failed releasing renewed upstream source session"
        );
    }
}

async fn refresh_upstream(
    state: &CoreState,
    recipe: &RenewalRecipe,
) -> Result<
    (
        String,
        std::collections::BTreeMap<String, String>,
        Option<OffsetDateTime>,
        Option<SourceSessionHandle>,
    ),
    ConnectError,
> {
    match recipe {
        RenewalRecipe::Storage { plugin, item_id } => {
            let id = item_id.clone();
            let direct = state
                .plugins
                .execute_guarded(plugin, |cfg| async move {
                    let client = StoragePluginServiceClient::new(
                        PluginRegistry::http_client_for(&cfg)?,
                        cfg,
                    );
                    let resp = client
                        .get_storage_direct_url(GetStorageDirectUrlRequest {
                            item_id: id,
                            ttl_seconds: 3600,
                            ..Default::default()
                        })
                        .await
                        .map_err(|_| "storage renewal failed".to_owned())?;
                    Ok(resp.into_view().to_owned_message())
                })
                .await
                .map_err(|_| ConnectError::unavailable("storage plugin renewal unavailable"))?;
            if !valid_url(&direct.url) {
                return Err(ConnectError::unavailable(
                    "storage plugin returned invalid renewal URL",
                ));
            }
            let expires = direct.expires_at.as_option().and_then(proto_ts_to_offset);
            let headers = direct.headers.into_iter().collect();
            Ok((direct.url, headers, expires, None))
        }
        RenewalRecipe::Source {
            plugin,
            indexer_plugin_id,
            candidate_json,
            raw_payload_b64,
            episode_json,
            allow_uncached,
        } => {
            let mut candidate: ReleaseCandidate = serde_json::from_str(candidate_json)
                .map_err(|_| ConnectError::internal("corrupted renewal candidate"))?;
            let mut raw_payload = BASE64_STANDARD
                .decode(raw_payload_b64)
                .map_err(|_| ConnectError::internal("corrupted renewal payload"))?;
            // Re-materialize payload bytes via the originating indexer when omitted
            // (e.g., after async acquisition where initial payload bytes were not cached inline).
            // Fail closed so an un-scrubbed private indexer HTTP `payload_uri` NEVER crosses
            // into a source plugin.
            let protocol = candidate.protocol.as_known();
            let needs_payload_materialization = matches!(
                protocol,
                Some(
                    suyori_contracts::suyori::plugin::v1::ReleaseProtocol::RELEASE_PROTOCOL_BITTORRENT
                        | suyori_contracts::suyori::plugin::v1::ReleaseProtocol::RELEASE_PROTOCOL_USENET_NZB
                )
            ) && !candidate.payload_uri.trim().is_empty()
                && !candidate.payload_uri.starts_with("magnet:");
            if needs_payload_materialization {
                if raw_payload.is_empty() {
                    let indexer = indexer_plugin_id
                        .as_deref()
                        .filter(|s| !s.is_empty())
                        .ok_or_else(|| {
                            ConnectError::unavailable("release payload indexer unavailable")
                        })?;
                    let route = crate::api::playback::discovery::ReleaseRoute {
                        source: plugin.clone(),
                        indexer: indexer.to_owned(),
                        candidate: candidate.clone(),
                        matched_file: None,
                    };
                    let (materialized, bytes) =
                        crate::api::playback::payload::materialize(state, &route)
                            .await
                            .map_err(|()| {
                                ConnectError::unavailable("release payload unavailable")
                            })?;
                    candidate = materialized;
                    raw_payload = bytes;
                } else {
                    // Payload bytes are already present; defensively strip any indexer URL.
                    candidate.payload_uri.clear();
                }
            }
            let episode: Option<EpisodeRef> = episode_json
                .as_deref()
                .map(serde_json::from_str)
                .transpose()
                .map_err(|_| ConnectError::internal("corrupted renewal episode"))?;
            let allow_uncached = *allow_uncached;
            let response = state
                .plugins
                .execute_guarded(plugin, |cfg| async move {
                    let client =
                        SourcePluginServiceClient::new(PluginRegistry::http_client_for(&cfg)?, cfg);
                    let resp = client
                        .resolve_stream(ResolveStreamRequest {
                            candidate: Some(candidate).into(),
                            raw_payload,
                            episode: episode.into(),
                            allow_uncached,
                            ..Default::default()
                        })
                        .await
                        .map_err(|_| "source renewal failed".to_owned())?;
                    Ok(resp.into_view().to_owned_message())
                })
                .await
                .map_err(|_| ConnectError::unavailable("source plugin renewal unavailable"))?;
            let stream = response
                .stream
                .into_option()
                .ok_or_else(|| ConnectError::unavailable("source renewal returned no stream"))?;
            let session_handle =
                (!stream.session_id.trim().is_empty()).then(|| SourceSessionHandle {
                    plugin: plugin.clone(),
                    session_id: stream.session_id.clone(),
                });
            if !valid_url(&stream.stream_url) {
                if let Some(orphan) = &session_handle {
                    release_source_session(state, orphan).await;
                }
                return Err(ConnectError::unavailable(
                    "source plugin returned invalid renewal URL",
                ));
            }
            let expires = stream.expires_at.as_option().and_then(proto_ts_to_offset);
            let headers = stream.required_headers.into_iter().collect();
            Ok((stream.stream_url, headers, expires, session_handle))
        }
    }
}

async fn catch_up_revocations(
    state: &CoreState,
    tx: &mpsc::Sender<Result<WatchRevocationsResponse, ConnectError>>,
    last_seq: &mut u64,
    replay_buffer_size: usize,
    reason: &str,
) -> Result<(), ()> {
    match state
        .store
        .relay_revocations_since(*last_seq, replay_buffer_size)
        .await
    {
        Ok(ReplayOutcome::Events {
            events,
            head_sequence,
        }) => {
            for record in events {
                if record.sequence > *last_seq {
                    *last_seq = record.sequence;
                    if tx
                        .send(Ok(wrap_event(record_to_proto(&record))))
                        .await
                        .is_err()
                    {
                        return Err(());
                    }
                }
            }
            *last_seq = (*last_seq).max(head_sequence);
            Ok(())
        }
        Ok(ReplayOutcome::FullClear { head_sequence }) => {
            *last_seq = (*last_seq).max(head_sequence);
            let clear = RevocationEvent {
                sequence: *last_seq,
                kind: EnumValue::from(RevocationEventKind::REVOCATION_EVENT_KIND_FULL_CLEAR),
                reason: reason.to_owned(),
                emitted_at: MessageField::some(chrono_to_proto_ts(OffsetDateTime::now_utc())),
                ..Default::default()
            };
            if tx.send(Ok(wrap_event(clear))).await.is_err() {
                return Err(());
            }
            Ok(())
        }
        Err(_) => {
            let _ = tx
                .send(Err(ConnectError::unavailable("revocation catch-up failed")))
                .await;
            Err(())
        }
    }
}

fn map_ticket_err(err: TicketError) -> ConnectError {
    match err {
        TicketError::InvalidKey => ConnectError::failed_precondition("relay signing key invalid"),
        TicketError::Malformed | TicketError::InvalidSignature => {
            ConnectError::unauthenticated("invalid relay ticket")
        }
        TicketError::KindMismatch => ConnectError::permission_denied("relay ticket kind mismatch"),
        TicketError::Expired => ConnectError::failed_precondition("relay ticket expired"),
    }
}

fn wrap_event(event: RevocationEvent) -> WatchRevocationsResponse {
    WatchRevocationsResponse {
        event: MessageField::some(event),
        ..Default::default()
    }
}

fn heartbeat_event(sequence: u64) -> RevocationEvent {
    RevocationEvent {
        sequence,
        kind: EnumValue::from(RevocationEventKind::REVOCATION_EVENT_KIND_HEARTBEAT),
        emitted_at: MessageField::some(chrono_to_proto_ts(OffsetDateTime::now_utc())),
        ..Default::default()
    }
}

fn record_to_proto(rec: &RevocationRecord) -> RevocationEvent {
    let kind = match rec.kind.as_str() {
        "session_revoked" => RevocationEventKind::REVOCATION_EVENT_KIND_SESSION_REVOKED,
        "grant_revoked" => RevocationEventKind::REVOCATION_EVENT_KIND_GRANT_REVOKED,
        _ => RevocationEventKind::REVOCATION_EVENT_KIND_UNSPECIFIED,
    };
    RevocationEvent {
        sequence: rec.sequence,
        kind: EnumValue::from(kind),
        session_id: rec.session_id.clone(),
        grant_id: rec.grant_id.clone(),
        reason: rec.reason.clone(),
        emitted_at: MessageField::some(chrono_to_proto_ts(rec.emitted_at)),
        ..Default::default()
    }
}

pub(super) fn to_proto_grant(meta: &RelayGrantMeta, payload: &StoredRelayGrant) -> RelayGrant {
    RelayGrant {
        grant_id: meta.grant_id.clone(),
        session_id: meta.session_id.to_string(),
        kind: EnumValue::from(meta.kind.to_proto()),
        revision: meta.revision,
        upstream_url: payload.upstream_url.clone(),
        upstream_headers: payload
            .upstream_headers
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect(),
        content_type: payload.content_type.clone(),
        content_length: payload.content_length,
        supports_byte_range: payload.supports_byte_range,
        expires_at: MessageField::some(chrono_to_proto_ts(meta.expires_at)),
        renewable: payload.renewable,
        limits: MessageField::some(RelayGrantLimits {
            max_concurrent_streams: payload.limits.max_concurrent_streams,
            max_response_bytes: payload.limits.max_response_bytes,
            max_bytes_per_second: payload.limits.max_bytes_per_second,
            ..Default::default()
        }),
        destination_policy: MessageField::some(RelayDestinationPolicy {
            allow_private_networks: payload.destination_policy.allow_private_networks,
            max_redirects: payload.destination_policy.max_redirects,
            allow_cross_host_redirects: payload.destination_policy.allow_cross_host_redirects,
            require_tls: payload.destination_policy.require_tls,
            upstream_timeout_ms: payload.destination_policy.upstream_timeout_ms,
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[allow(dead_code)]
fn _kind_type_check(_: RelayGrantKind) {}
