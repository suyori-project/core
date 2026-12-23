//! Strictly read-only `suyori.ops.v1.OpsService` mounted ONLY on the isolated
//! management listener (`server.ops_listen`). Contains zero mutation endpoints (ADR-0009).

use std::sync::Arc;

use suyori_contracts::CONTRACT_VERSION;
use suyori_contracts::buffa::{EnumValue, MessageField};
use suyori_contracts::connectrpc::{
    ConnectError, Encodable, RequestContext, Response, Router, ServiceRequest, ServiceResult,
};
use suyori_contracts::suyori::api::v1::SyncConflict;
use suyori_contracts::suyori::common::v1::{
    CanonicalRef, DeliveryMode as ProtoDeliveryMode, FallbackDecision, FallbackTrace, HealthState,
    MediaDomain as ProtoMediaDomain, PageResponse,
};
use suyori_contracts::suyori::ops::v1::{
    GetEffectiveConfigRequest, GetEffectiveConfigResponse, GetInfrastructureStatusRequest,
    GetInfrastructureStatusResponse, GetSystemOverviewRequest, GetSystemOverviewResponse,
    InfrastructureBackendStatus, ListAllSyncConflictsRequest, ListAllSyncConflictsResponse,
    ListPlaybackTracesRequest, ListPlaybackTracesResponse, ListPluginStatusesRequest,
    ListPluginStatusesResponse, ListSyncStatusesRequest, ListSyncStatusesResponse, OpsService,
    OpsServiceExt, SyncQueueSummary,
};
use suyori_domain::media::MediaDomain;
use suyori_domain::playback::DeliveryMode;

use crate::auth_ctx::require_ops_read;
use crate::registry::chrono_to_proto_ts;
use crate::state::CoreState;

/// Read-only operations and diagnostics handler.
pub struct OpsServiceImpl {
    state: Arc<CoreState>,
}

impl OpsServiceImpl {
    /// Create a new read-only `OpsService` handler backed by [`CoreState`].
    pub fn new(state: Arc<CoreState>) -> Self {
        Self { state }
    }
}

/// Assemble the isolated ConnectRPC router serving ONLY read-only `OpsService`.
pub fn build_ops_router(state: Arc<CoreState>) -> Router {
    Arc::new(OpsServiceImpl::new(state)).register(Router::new())
}

impl OpsService for OpsServiceImpl {
    async fn get_system_overview<'a>(
        &'a self,
        ctx: RequestContext,
        _request: ServiceRequest<'_, GetSystemOverviewRequest>,
    ) -> ServiceResult<impl Encodable<GetSystemOverviewResponse> + Send + use<'a>> {
        require_ops_read(&self.state, &ctx).await?;
        let (plugins_total, plugins_degraded, plugins_unhealthy) =
            self.state.plugins.health_counts().await;
        let db_ok = self.state.store.ping().await.is_ok();
        let open_conflicts = self
            .state
            .store
            .conflict_count(None)
            .await
            .map_err(ConnectError::internal)?;
        let active_wt_rooms = self
            .state
            .store
            .count_watch_together_rooms()
            .await
            .map_err(|_| ConnectError::internal("failed counting rooms"))?;
        let active_sessions = self
            .state
            .store
            .active_playback_count()
            .await
            .map_err(suyori_contracts::connectrpc::ConnectError::internal)?;

        let overall = if !db_ok || (plugins_total > 0 && plugins_unhealthy == plugins_total) {
            HealthState::HEALTH_STATE_UNHEALTHY
        } else if plugins_degraded > 0 || plugins_unhealthy > 0 {
            HealthState::HEALTH_STATE_DEGRADED
        } else {
            HealthState::HEALTH_STATE_HEALTHY
        };

        Ok(Response::new(GetSystemOverviewResponse {
            server_version: env!("CARGO_PKG_VERSION").into(),
            contract_version: CONTRACT_VERSION.into(),
            ha_mode: self.state.effective_config.config.server.ha_mode,
            overall_health: EnumValue::from(overall),
            plugins_total,
            plugins_degraded,
            plugins_unhealthy,
            open_sync_conflicts: open_conflicts,
            active_playback_sessions: active_sessions,
            active_watch_together_rooms: active_wt_rooms,
            started_at: MessageField::some(chrono_to_proto_ts(self.state.started_at)),
            ..Default::default()
        }))
    }

    async fn list_plugin_statuses<'a>(
        &'a self,
        ctx: RequestContext,
        _request: ServiceRequest<'_, ListPluginStatusesRequest>,
    ) -> ServiceResult<impl Encodable<ListPluginStatusesResponse> + Send + use<'a>> {
        require_ops_read(&self.state, &ctx).await?;
        let plugins = self.state.plugins.list_statuses().await;
        Ok(Response::new(ListPluginStatusesResponse {
            plugins,
            ..Default::default()
        }))
    }

    async fn get_infrastructure_status<'a>(
        &'a self,
        ctx: RequestContext,
        _request: ServiceRequest<'_, GetInfrastructureStatusRequest>,
    ) -> ServiceResult<impl Encodable<GetInfrastructureStatusResponse> + Send + use<'a>> {
        require_ops_read(&self.state, &ctx).await?;
        let db_ok = self.state.store.ping().await.is_ok();
        let backends = self
            .state
            .infra_capabilities
            .iter()
            .map(|(subsystem, caps)| {
                let state = if caps.implementation == "postgres" && !db_ok {
                    HealthState::HEALTH_STATE_UNHEALTHY
                } else {
                    HealthState::HEALTH_STATE_HEALTHY
                };
                InfrastructureBackendStatus {
                    subsystem: (*subsystem).into(),
                    implementation: caps.implementation.into(),
                    supports_ha: caps.supports_ha,
                    state: EnumValue::from(state),
                    detail: format!("durable={}, ordered={}", caps.durable, caps.ordered),
                    ..Default::default()
                }
            })
            .collect();

        Ok(Response::new(GetInfrastructureStatusResponse {
            backends,
            ..Default::default()
        }))
    }

    async fn list_sync_statuses<'a>(
        &'a self,
        ctx: RequestContext,
        _request: ServiceRequest<'_, ListSyncStatusesRequest>,
    ) -> ServiceResult<impl Encodable<ListSyncStatusesResponse> + Send + use<'a>> {
        require_ops_read(&self.state, &ctx).await?;
        let mut trackers = Vec::new();
        for tracker in &self.state.effective_config.config.library_sync.trackers {
            let open_conflicts = self
                .state
                .store
                .conflict_count(Some(&tracker.plugin_id))
                .await
                .map_err(ConnectError::internal)?;
            let (pending, failed) = self
                .state
                .outbox
                .counts(Some(&tracker.plugin_id))
                .await
                .map_err(|_| ConnectError::unavailable("tracker queue unavailable"))?;
            let last_synced = self
                .state
                .store
                .latest_sync_time_for_plugin(&tracker.plugin_id)
                .await
                .map_err(|_| ConnectError::unavailable("sync status unavailable"))?;
            trackers.push(SyncQueueSummary {
                plugin_id: tracker.plugin_id.clone(),
                pending_outbox_items: pending as u64,
                failed_outbox_items: failed as u64,
                open_conflicts,
                last_successful_sync_at: last_synced
                    .map(chrono_to_proto_ts)
                    .map(MessageField::some)
                    .unwrap_or_default(),
                ..Default::default()
            });
        }

        Ok(Response::new(ListSyncStatusesResponse {
            trackers,
            ..Default::default()
        }))
    }

    async fn list_all_sync_conflicts<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, ListAllSyncConflictsRequest>,
    ) -> ServiceResult<impl Encodable<ListAllSyncConflictsResponse> + Send + use<'a>> {
        require_ops_read(&self.state, &ctx).await?;
        let req = request.to_owned_message();
        let page_size = req
            .page
            .as_option()
            .map(|p| p.page_size)
            .filter(|&n| n > 0)
            .unwrap_or(50) as usize;

        let raw = self
            .state
            .store
            .list_open_conflicts(None, page_size)
            .await
            .map_err(|e| ConnectError::internal(format!("failed listing sync conflicts: {e}")))?;

        let mut conflicts = Vec::with_capacity(raw.len());
        for c in raw {
            let domain = self
                .state
                .store
                .get_media(c.canonical_media_id)
                .await
                .ok()
                .flatten()
                .map(|m| to_proto_domain(m.domain))
                .unwrap_or(ProtoMediaDomain::MEDIA_DOMAIN_UNSPECIFIED);
            let plugin_display_name = self.state.plugins.display_name(&c.plugin_id).await;
            conflicts.push(SyncConflict {
                conflict_id: c.conflict_id.to_string(),
                profile_id: c.profile_id.to_string(),
                media: MessageField::some(CanonicalRef {
                    canonical_id: c.canonical_media_id.to_string(),
                    domain: EnumValue::from(domain),
                    ..Default::default()
                }),
                plugin_id: c.plugin_id,
                field_name: c.field_name,
                // Personal notes and custom lists belong only in the owner's inbox.
                local_value: String::new(),
                remote_value: String::new(),
                detected_at: MessageField::some(chrono_to_proto_ts(c.detected_at)),
                plugin_display_name,
                ..Default::default()
            });
        }
        let total = conflicts.len() as u64;

        Ok(Response::new(ListAllSyncConflictsResponse {
            conflicts,
            page: MessageField::some(PageResponse {
                next_page_token: String::new(),
                total_size: Some(total),
                ..Default::default()
            }),
            ..Default::default()
        }))
    }

    async fn get_effective_config<'a>(
        &'a self,
        ctx: RequestContext,
        _request: ServiceRequest<'_, GetEffectiveConfigRequest>,
    ) -> ServiceResult<impl Encodable<GetEffectiveConfigResponse> + Send + use<'a>> {
        require_ops_read(&self.state, &ctx).await?;
        Ok(Response::new(GetEffectiveConfigResponse {
            schema_version: self.state.effective_config.config.api_version.clone(),
            config_sha256: self.state.effective_config.sha256.clone(),
            redacted_yaml: self.state.effective_config.redacted_yaml.clone(),
            loaded_at: MessageField::some(chrono_to_proto_ts(self.state.started_at)),
            ..Default::default()
        }))
    }

    async fn list_playback_traces<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, ListPlaybackTracesRequest>,
    ) -> ServiceResult<impl Encodable<ListPlaybackTracesResponse> + Send + use<'a>> {
        require_ops_read(&self.state, &ctx).await?;
        let req = request.to_owned_message();
        let page_size = req
            .page
            .as_option()
            .map(|p| p.page_size)
            .filter(|&n| n > 0)
            .unwrap_or(50) as usize;

        let rows = self
            .state
            .store
            .list_playback_traces(page_size)
            .await
            .map_err(|e| ConnectError::internal(format!("failed listing playback traces: {e}")))?;

        let total = rows.len() as u64;
        let traces = rows
            .into_iter()
            .map(|t| FallbackTrace {
                trace_id: t.trace_id.to_string(),
                selected_mode: EnumValue::from(to_proto_delivery_mode(t.selected_mode)),
                selected_source_plugin_id: t.selected_source_plugin_id,
                transform_worker_plugin_id: t.transform_worker_plugin_id,
                decisions: t
                    .decisions
                    .into_iter()
                    .map(|d| FallbackDecision {
                        step: d.step,
                        candidate_id: d.candidate_id,
                        outcome: d.outcome,
                        reason: d.reason,
                        ..Default::default()
                    })
                    .collect(),
                evaluated_at: MessageField::some(chrono_to_proto_ts(t.evaluated_at)),
                ..Default::default()
            })
            .collect();

        Ok(Response::new(ListPlaybackTracesResponse {
            traces,
            page: MessageField::some(PageResponse {
                next_page_token: String::new(),
                total_size: Some(total),
                ..Default::default()
            }),
            ..Default::default()
        }))
    }
}

pub(crate) fn to_proto_domain(domain: MediaDomain) -> ProtoMediaDomain {
    match domain {
        MediaDomain::Anime => ProtoMediaDomain::MEDIA_DOMAIN_ANIME,
        MediaDomain::Show => ProtoMediaDomain::MEDIA_DOMAIN_SHOW,
        MediaDomain::Movie => ProtoMediaDomain::MEDIA_DOMAIN_MOVIE,
    }
}

pub(crate) fn to_proto_delivery_mode(mode: DeliveryMode) -> ProtoDeliveryMode {
    match mode {
        DeliveryMode::Unavailable => ProtoDeliveryMode::DELIVERY_MODE_UNSPECIFIED,
        DeliveryMode::DirectRedirect => ProtoDeliveryMode::DELIVERY_MODE_DIRECT_REDIRECT,
        DeliveryMode::DirectStream => ProtoDeliveryMode::DELIVERY_MODE_DIRECT_STREAM,
        DeliveryMode::LosslessRemux => ProtoDeliveryMode::DELIVERY_MODE_LOSSLESS_REMUX,
        DeliveryMode::AudioTranscode => ProtoDeliveryMode::DELIVERY_MODE_AUDIO_TRANSCODE,
        DeliveryMode::VideoTranscode => ProtoDeliveryMode::DELIVERY_MODE_VIDEO_TRANSCODE,
    }
}
