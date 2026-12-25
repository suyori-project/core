//! Track provider handles from the moment a stream opens through teardown.

use std::sync::Arc;
use std::time::Duration;

use suyori_contracts::connectrpc::{ConnectError, RequestContext, Response, ServiceResult};
use suyori_contracts::suyori::api::v1::{StopPlaybackSessionRequest, StopPlaybackSessionResponse};
use suyori_contracts::suyori::plugin::v1::{
    PlaybackTransformPluginServiceClient, ReleaseSourceSessionRequest, SourcePluginServiceClient,
    StartTransformSessionRequest, StartTransformSessionResponse, StopTransformSessionRequest,
};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::auth_ctx::{require_caller, require_owned_profile};
use crate::registry::PluginRegistry;
use crate::state::CoreState;
use crate::store::playback_pg::{Access, Handle, PlaybackId, Resources};

use super::transform::TransformRejection;

pub(super) struct PendingPlayback {
    state: Arc<CoreState>,
    pub id: PlaybackId,
    pub resources: Resources,
    pub has_relay_grants: bool,
}

impl PendingPlayback {
    pub fn new(state: &Arc<CoreState>, user: Uuid, profile: Uuid) -> Self {
        Self {
            state: state.clone(),
            id: PlaybackId {
                id: Uuid::now_v7(),
                profile,
                user,
            },
            resources: Resources::default(),
            has_relay_grants: false,
        }
    }

    /// A worker can allocate a session after the client has disconnected.
    /// Let the bounded RPC finish in a task that owns its own cleanup guard.
    /// If nobody collects the reply, dropping that guard releases the lease.
    pub async fn start_transform(
        &mut self,
        plugin: &str,
        request: StartTransformSessionRequest,
    ) -> Result<StartTransformSessionResponse, TransformRejection> {
        if self.resources.transform.is_some() {
            return Err(TransformRejection::new(
                "already_exists",
                "transform session already open for this playback",
            ));
        }
        let mut lease = Self::new(&self.state, self.id.user, self.id.profile);
        let plugin = plugin.to_owned();
        let (mut lease, response) = tokio::spawn(async move {
            let result = lease
                .state
                .plugins
                .execute_connect_guarded(&plugin, |cfg| async move {
                    let http = PluginRegistry::http_client_for(&cfg).map_err(|_| {
                        ConnectError::internal("transform HTTP client initialization failed")
                    })?;
                    let client = PlaybackTransformPluginServiceClient::new(http, cfg);
                    client
                        .start_transform_session(request)
                        .await
                        .map(|response| response.into_view().to_owned_message())
                })
                .await;
            let response = match result {
                Ok(Ok(response)) => response,
                Ok(Err(connect_err)) => {
                    return Err(TransformRejection::from_connect_error(&connect_err));
                }
                Err(plugin_err) => {
                    return Err(TransformRejection::from_plugin_error(&plugin_err));
                }
            };
            if !response.transform_session_id.trim().is_empty() {
                lease.resources.transform = Some(Handle {
                    plugin,
                    id: response.transform_session_id.clone(),
                });
            }
            Ok((lease, response))
        })
        .await
        .map_err(|_| TransformRejection::new("internal", "transform startup task aborted"))??;
        self.resources.transform = lease.resources.transform.take();
        Ok(response)
    }

    pub async fn register(&mut self, expires: OffsetDateTime) -> Result<(), ConnectError> {
        self.state
            .store
            .register_playback(
                self.id,
                &self.state.secrets.cipher,
                &self.resources,
                expires,
            )
            .await
            .map_err(|_| ConnectError::internal("failed to store playback session"))?;
        self.resources = Resources::default();
        self.has_relay_grants = false;
        Ok(())
    }

    pub async fn rollback(&mut self) -> bool {
        if self.has_relay_grants {
            crate::relay::revoke_session(&self.state, self.id.id, "resolution_cancelled").await;
            self.has_relay_grants = false;
        }
        let released = self
            .state
            .release_uncommitted(self.id, &mut self.resources)
            .await;
        self.resources = Resources::default();
        released
    }
}

impl Drop for PendingPlayback {
    fn drop(&mut self) {
        if self.resources.source.is_none()
            && self.resources.transform.is_none()
            && self.resources.prewarm.is_none()
            && !self.has_relay_grants
        {
            return;
        }
        // The Connect request can be cancelled after opening a provider session or relay grant.
        let state = self.state.clone();
        let id = self.id;
        let revoke = self.has_relay_grants;
        self.has_relay_grants = false;
        let mut handles = std::mem::take(&mut self.resources);
        tokio::spawn(async move {
            if revoke {
                crate::relay::revoke_session(&state, id.id, "resolution_cancelled").await;
            }
            state.release_uncommitted(id, &mut handles).await;
        });
    }
}

impl CoreState {
    async fn release_uncommitted(&self, mut id: PlaybackId, handles: &mut Resources) -> bool {
        if release(self, handles).await {
            return true;
        }
        // An uncommitted stream may be replacing an existing reservation.
        // Persist orphaned handles independently of the still-owned row.
        id.id = Uuid::now_v7();
        if self
            .store
            .register_playback(id, &self.secrets.cipher, handles, OffsetDateTime::now_utc())
            .await
            .is_err()
        {
            tracing::warn!("could not persist unreleased playback handles");
        }
        false
    }
}

pub(super) async fn stop_playback_session_impl(
    state: &Arc<CoreState>,
    ctx: RequestContext,
    req: StopPlaybackSessionRequest,
) -> ServiceResult<StopPlaybackSessionResponse> {
    let caller = require_caller(state, &ctx).await?;
    let profile = require_owned_profile(state, &caller, &req.profile_id).await?;
    let id = super::helpers::parse_uuid(&req.playback_session_id, "playback_session_id")?;
    let released = stop(
        state,
        PlaybackId {
            user: caller.user_id,
            profile: profile.profile_id,
            id,
        },
    )
    .await?;
    Ok(Response::new(StopPlaybackSessionResponse {
        released,
        ..Default::default()
    }))
}

pub(crate) async fn stop(state: &CoreState, id: PlaybackId) -> Result<bool, ConnectError> {
    close(state, id, Access::Stop).await
}

pub(crate) async fn expire(state: &CoreState, id: PlaybackId) -> Result<bool, ConnectError> {
    close(state, id, Access::Expire).await
}

const PREEMPT_SESSION_TIMEOUT: Duration = Duration::from_secs(5);

/// Best-effort self-preemption of any prior live transform sessions owned by the same
/// `(user, profile)` before opening a new transform, releasing relay grants, transform
/// worker slots, and distinct source sessions within a bounded timeout.
pub(super) async fn preempt_profile_transforms(
    state: &CoreState,
    user: Uuid,
    profile: Uuid,
    skip_source: Option<&Handle>,
) -> usize {
    let Ok(sessions) = state.store.live_owned_playbacks(user, profile).await else {
        tracing::warn!(profile_id = %profile, "failed listing live sessions for self-preemption");
        return 0;
    };
    let mut preempted = 0usize;
    for id in sessions {
        let Ok(Some(peek)) = state
            .store
            .playback_resources(id, &state.secrets.cipher, Access::Read)
            .await
        else {
            continue;
        };
        if peek.transform.is_none() {
            continue;
        }
        match tokio::time::timeout(PREEMPT_SESSION_TIMEOUT, preempt_one(state, id, skip_source))
            .await
        {
            Ok(Ok(true)) => {
                preempted += 1;
                tracing::info!(
                    profile_id = %profile,
                    preempted_session_id = %id.id,
                    "preempted prior profile transform session"
                );
            }
            Ok(Ok(false)) => {}
            Ok(Err(err)) => {
                tracing::warn!(
                    profile_id = %profile,
                    preempted_session_id = %id.id,
                    error = %err,
                    "best-effort profile transform self-preemption failed"
                );
            }
            Err(_) => {
                tracing::warn!(
                    profile_id = %profile,
                    preempted_session_id = %id.id,
                    "best-effort profile transform self-preemption timed out"
                );
            }
        }
    }
    preempted
}

async fn preempt_one(
    state: &CoreState,
    id: PlaybackId,
    skip_source: Option<&Handle>,
) -> Result<bool, ConnectError> {
    let Some(mut handles) = state
        .store
        .playback_resources(id, &state.secrets.cipher, Access::Stop)
        .await
        .map_err(|_| ConnectError::internal("failed to claim playback session"))?
    else {
        return Ok(false);
    };
    if let Some(keep) = skip_source
        && handles.source.as_ref() == Some(keep)
    {
        handles.source = None;
    }
    finish_claimed(state, id, handles, "session_preempted").await
}

async fn close(state: &CoreState, id: PlaybackId, access: Access) -> Result<bool, ConnectError> {
    let cipher = &state.secrets.cipher;
    let Some(handles) = state
        .store
        .playback_resources(id, cipher, access)
        .await
        .map_err(|_| ConnectError::internal("failed to claim playback session"))?
    else {
        return Ok(false);
    };
    let reason = match access {
        Access::Stop => "session_stopped",
        Access::Expire => "expired",
        Access::Fail => "failover",
        Access::Read => "session_stopped",
    };
    finish_claimed(state, id, handles, reason).await
}

pub(super) async fn finish_claimed(
    state: &CoreState,
    id: PlaybackId,
    mut handles: Resources,
    revocation_reason: &str,
) -> Result<bool, ConnectError> {
    // Revoke all `/media/` relay grants for this session immediately so active
    // streams terminate before/while upstream handles are released.
    crate::relay::revoke_session(state, id.id, revocation_reason).await;
    let cipher = &state.secrets.cipher;
    let released = release(state, &mut handles).await;
    state
        .store
        .finish_playback(id, cipher, (!released).then_some(&handles))
        .await
        .map_err(|_| ConnectError::internal("failed to finish playback session"))?;
    if !released {
        return Err(ConnectError::unavailable(
            "upstream session release pending, retry stop",
        ));
    }
    Ok(true)
}

async fn release(state: &CoreState, handles: &mut Resources) -> bool {
    if let Some(handle) = &handles.transform
        && release_one(state, handle, true).await
    {
        handles.transform = None;
    }
    if let Some(handle) = &handles.source
        && release_one(state, handle, false).await
    {
        handles.source = None;
    }
    if let Some(handle) = &handles.prewarm
        && release_one(state, handle, false).await
    {
        handles.prewarm = None;
    }
    handles.subtitles.clear();
    handles.context = None;
    handles.acquisition = None;
    handles.transform.is_none() && handles.source.is_none() && handles.prewarm.is_none()
}

async fn release_one(state: &CoreState, handle: &Handle, transform: bool) -> bool {
    let id = handle.id.clone();
    let result = state
        .plugins
        .execute_teardown(&handle.plugin, |config| async move {
            let http = PluginRegistry::http_client_for(&config)?;
            let released = if transform {
                PlaybackTransformPluginServiceClient::new(http, config)
                    .stop_transform_session(StopTransformSessionRequest {
                        transform_session_id: id,
                        ..Default::default()
                    })
                    .await
                    .map(|_| ())
            } else {
                SourcePluginServiceClient::new(http, config)
                    .release_source_session(ReleaseSourceSessionRequest {
                        session_id: id,
                        ..Default::default()
                    })
                    .await
                    .map(|_| ())
            };
            match released {
                Ok(()) => Ok(()),
                // A source or worker may have reaped the slot before Core.
                Err(err) if err.code == suyori_contracts::connectrpc::ErrorCode::NotFound => Ok(()),
                Err(_) => Err("upstream release failed".to_owned()),
            }
        })
        .await;
    if result.is_err() {
        tracing::warn!(plugin_id = %handle.plugin, "playback release failed");
    }
    result.is_ok()
}
