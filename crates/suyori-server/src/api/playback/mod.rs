//! `suyori.api.v1.PlaybackService` — Live storage/indexer/intel/source/subtitle resolution,
//! direct-play-first negotiation, sidecar/plugin subtitles, progress sync, and session cleanup.

mod cleanup;
pub(crate) use cleanup::stop;
mod discovery;
mod enrichment;
mod helpers;
mod inventory;
pub(super) use inventory::file_inventory;
mod options;
mod payload;
mod prewarm;
mod resolve;
mod session;
mod source;
mod transform;

use std::sync::Arc;

use suyori_contracts::connectrpc::{Encodable, RequestContext, ServiceRequest, ServiceResult};
use suyori_contracts::suyori::api::v1::{
    FetchSubtitleRequest, FetchSubtitleResponse, PlaybackService, ReportPlaybackProgressRequest,
    ReportPlaybackProgressResponse, ResolvePlaybackRequest, ResolvePlaybackResponse,
    StopPlaybackSessionRequest, StopPlaybackSessionResponse,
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
