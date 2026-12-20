//! `suyori.api.v1.PlaybackService` — Live storage/indexer/intel/source/subtitle resolution,
//! direct-play-first negotiation, sidecar/plugin subtitles, progress sync, and session cleanup.

mod cleanup;
pub(crate) use cleanup::stop;
mod discovery;
mod enrichment;
mod helpers;
mod inventory;
mod metadata;
pub(super) use inventory::file_inventory;
mod options;
mod payload;
mod prewarm;
mod resolve;
mod selection;
mod session;
mod source;
mod transform;

use std::sync::Arc;

use suyori_contracts::connectrpc::{Encodable, RequestContext, ServiceRequest, ServiceResult};
use suyori_contracts::suyori::api::v1::{
    FetchSubtitleRequest, FetchSubtitleResponse, ListPlaybackOptionsRequest,
    ListPlaybackOptionsResponse, PlaybackService, ReportPlaybackFailureRequest,
    ReportPlaybackFailureResponse, ReportPlaybackProgressRequest, ReportPlaybackProgressResponse,
    ResolvePlaybackRequest, ResolvePlaybackResponse, StopPlaybackSessionRequest,
    StopPlaybackSessionResponse,
};

use crate::state::CoreState;

/// ConnectRPC `PlaybackService` handler.
pub struct PlaybackServiceImpl {
    pub(crate) state: Arc<CoreState>,
}

impl PlaybackServiceImpl {
    pub(crate) fn new(state: Arc<CoreState>) -> Self {
        Self { state }
    }
}

impl PlaybackService for PlaybackServiceImpl {
    async fn list_playback_options<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, ListPlaybackOptionsRequest>,
    ) -> ServiceResult<impl Encodable<ListPlaybackOptionsResponse> + Send + use<'a>> {
        selection::list(&self.state, ctx, request.to_owned_message()).await
    }

    async fn report_playback_failure<'a>(
        &'a self,
        _: RequestContext,
        _: ServiceRequest<'_, ReportPlaybackFailureRequest>,
    ) -> ServiceResult<impl Encodable<ReportPlaybackFailureResponse> + Send + use<'a>> {
        use suyori_contracts::connectrpc::{ConnectError, Response};
        Err::<Response<ReportPlaybackFailureResponse>, _>(ConnectError::unimplemented(
            "client failover is unavailable",
        ))
    }

    async fn resolve_playback<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, ResolvePlaybackRequest>,
    ) -> ServiceResult<impl Encodable<ResolvePlaybackResponse> + Send + use<'a>> {
        resolve::resolve_playback_impl(&self.state, ctx, request.to_owned_message()).await
    }

    async fn report_playback_progress<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, ReportPlaybackProgressRequest>,
    ) -> ServiceResult<impl Encodable<ReportPlaybackProgressResponse> + Send + use<'a>> {
        session::report_playback_progress_impl(&self.state, ctx, request.to_owned_message()).await
    }

    async fn fetch_subtitle<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, FetchSubtitleRequest>,
    ) -> ServiceResult<impl Encodable<FetchSubtitleResponse> + Send + use<'a>> {
        enrichment::fetch_subtitle_impl(&self.state, ctx, request.to_owned_message()).await
    }

    async fn stop_playback_session<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, StopPlaybackSessionRequest>,
    ) -> ServiceResult<impl Encodable<StopPlaybackSessionResponse> + Send + use<'a>> {
        cleanup::stop_playback_session_impl(&self.state, ctx, request.to_owned_message()).await
    }
}
