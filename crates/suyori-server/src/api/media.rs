//! `suyori.api.v1.MediaService` — PostgreSQL canonical media lookup with live
//! `MetadataPluginService` search & episode ingestion.

pub(super) mod episodes;
mod relations;
mod schedule;
mod search;

use std::sync::Arc;

use suyori_contracts::buffa::MessageField;
use suyori_contracts::connectrpc::{
    ConnectError, Encodable, RequestContext, Response, ServiceRequest, ServiceResult,
};
use suyori_contracts::suyori::api::v1::{
    GetAiringScheduleRequest, GetAiringScheduleResponse, GetMediaRequest, GetMediaResponse,
    MediaService, SearchMediaRequest, SearchMediaResponse,
};
use uuid::Uuid;

use crate::auth_ctx::{require_caller, require_owned_profile};
use crate::state::CoreState;

use super::conversions::{
    attach_entry_progress, episode_to_proto, media_to_proto, resume_to_proto,
};

/// ConnectRPC `MediaService` handler.
pub struct MediaServiceImpl {
    pub(crate) state: Arc<CoreState>,
}

impl MediaServiceImpl {
    pub(crate) fn new(state: Arc<CoreState>) -> Self {
        Self { state }
    }
}

impl MediaService for MediaServiceImpl {
    async fn get_airing_schedule<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, GetAiringScheduleRequest>,
    ) -> ServiceResult<impl Encodable<GetAiringScheduleResponse> + Send + use<'a>> {
        let result = schedule::get(&self.state, &ctx, request.to_owned_message()).await?;
        Ok(Response::new(result))
    }

    async fn get_media<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, GetMediaRequest>,
    ) -> ServiceResult<impl Encodable<GetMediaResponse> + Send + use<'a>> {
        let caller = require_caller(&self.state, &ctx).await?;
        let req = request.to_owned_message();
        let profile = require_owned_profile(&self.state, &caller, &req.profile_id).await?;
        let media_id = Uuid::parse_str(req.canonical_media_id.trim()).map_err(|_| {
            ConnectError::invalid_argument("canonical_media_id must be a valid UUID")
        })?;

        let media = self
            .state
            .store
            .get_media(media_id)
            .await
            .map_err(|e| ConnectError::internal(format!("get_media failed: {e}")))?
            .ok_or_else(|| ConnectError::not_found("canonical media not found"))?;

        let (entry, relations) = relations::details(&self.state, &profile, &media).await?;
        let client = req.file_client.as_option();
        if client.is_some() && entry.is_none() {
            return Err(ConnectError::not_found("library entry not found"));
        }

        let mut episodes = self
            .state
            .store
            .list_episodes(media_id)
            .await
            .map_err(|e| ConnectError::internal(format!("list_episodes failed: {e}")))?;

        let file_inventory = if let Some(client) = client {
            MessageField::some(
                super::playback::file_inventory(
                    &self.state,
                    &ctx,
                    &profile,
                    &media,
                    &episodes,
                    client,
                )
                .await?,
            )
        } else {
            episodes::enrich(&self.state, &media, &mut episodes).await;
            MessageField::none()
        };
        let progress = self
            .state
            .store
            .load_entry_progress(profile.profile_id, media_id)
            .await
            .map_err(|_| ConnectError::internal("progress lookup failed"))?;
        let mut wire_media = media_to_proto(&media, profile.profile_id, entry.as_ref());
        if let Some(proto_entry) = wire_media.profile_entry.as_option_mut() {
            attach_entry_progress(proto_entry, Some(&progress));
        }
        let episode_progress = progress
            .episode_progress
            .iter()
            .map(resume_to_proto)
            .collect();
        Ok(Response::new(GetMediaResponse {
            relations,
            file_inventory,
            media: MessageField::some(wire_media),
            episodes: episodes.iter().map(episode_to_proto).collect(),
            episode_progress,
            ..Default::default()
        }))
    }

    async fn search_media<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, SearchMediaRequest>,
    ) -> ServiceResult<impl Encodable<SearchMediaResponse> + Send + use<'a>> {
        let caller = require_caller(&self.state, &ctx).await?;
        let req = request.to_owned_message();
        let profile = require_owned_profile(&self.state, &caller, &req.profile_id).await?;
        Ok(Response::new(
            search::search(&self.state, &profile, req).await?,
        ))
    }
}
