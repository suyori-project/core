//! `suyori.api.v1.MediaService` — PostgreSQL canonical media lookup with live
//! `MetadataPluginService` search & episode ingestion.

use std::sync::Arc;

use suyori_contracts::buffa::{EnumValue, MessageField};
use suyori_contracts::connectrpc::{
    ConnectError, Encodable, RequestContext, Response, ServiceRequest, ServiceResult,
};
use suyori_contracts::suyori::api::v1::{
    GetMediaRequest, GetMediaResponse, MediaService, SearchMediaRequest, SearchMediaResponse,
};
use suyori_contracts::suyori::common::v1::{ExternalId, PageResponse};
use suyori_contracts::suyori::plugin::v1::{
    GetEpisodesMetadataRequest, MetadataPluginServiceClient, SearchMediaMetadataRequest,
};
use suyori_domain::media::MediaDomain;
use uuid::Uuid;

use crate::auth_ctx::{require_caller, require_owned_profile};
use crate::ops::to_proto_domain;
use crate::registry::PluginRegistry;
use crate::state::CoreState;

use super::conversions::{
    episode_to_proto, media_to_proto, proto_domain_to_domain, proto_episode_to_canonical,
    proto_metadata_to_canonical,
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

        let mut episodes = self
            .state
            .store
            .list_episodes(media_id)
            .await
            .map_err(|e| ConnectError::internal(format!("list_episodes failed: {e}")))?;

        // Best-effort live episode ingestion from configured metadata plugins if none stored yet.
        if episodes.is_empty() && !media.external_ids.is_empty() {
            'meta_ep: for plugin in self.state.plugins.by_category("metadata") {
                let pid = plugin.config.id.clone();
                for ext in &media.external_ids {
                    let proto_ext = ExternalId {
                        provider: ext.provider.clone(),
                        domain: EnumValue::from(to_proto_domain(ext.domain)),
                        value: ext.value.clone(),
                        confidence: ext.confidence,
                        ..Default::default()
                    };
                    if let Ok(fetched) = self
                        .state
                        .plugins
                        .execute_guarded(&pid, |cfg| async move {
                            let http = PluginRegistry::http_client_for(&cfg)?;
                            let client = MetadataPluginServiceClient::new(http, cfg);
                            let resp = client
                                .get_episodes_metadata(GetEpisodesMetadataRequest {
                                    external_id: MessageField::some(proto_ext),
                                    preferred_languages: vec!["en".into(), "ja".into()],
                                    ..Default::default()
                                })
                                .await
                                .map_err(|e| e.to_string())?;
                            Ok(resp.into_view().to_owned_message().episodes)
                        })
                        .await
                        && !fetched.is_empty()
                    {
                        let canonical_eps: Vec<_> = fetched
                            .iter()
                            .map(|ep| proto_episode_to_canonical(media_id, ep))
                            .collect();
                        let _ = self
                            .state
                            .store
                            .upsert_canonical_media(media.clone(), canonical_eps.clone())
                            .await;
                        episodes = canonical_eps;
                        break 'meta_ep;
                    }
                }
            }
        }

        let entry = self
            .state
            .store
            .get_library_entry(profile.profile_id, media_id)
            .await
            .map_err(|e| ConnectError::internal(format!("get_library_entry failed: {e}")))?;

        Ok(Response::new(GetMediaResponse {
            media: MessageField::some(media_to_proto(&media, profile.profile_id, entry.as_ref())),
            episodes: episodes.iter().map(episode_to_proto).collect(),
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
        let domain = req.domain.and_then(proto_domain_to_domain);
        let limit = req
            .page
            .as_option()
            .map(|p| p.page_size)
            .filter(|&n| n > 0)
            .unwrap_or(20) as usize;

        let mut results = self
            .state
            .store
            .search_media(&req.query, domain, limit)
            .await
            .map_err(|e| ConnectError::internal(format!("search_media failed: {e}")))?;

        // Live metadata plugin search & ingestion when local results are sparse.
        if results.len() < limit && !req.query.trim().is_empty() {
            let query_domain = domain.unwrap_or(MediaDomain::Anime);
            for plugin in self.state.plugins.by_category("metadata") {
                let pid = plugin.config.id.clone();
                let q = req.query.clone();
                let dom_proto = to_proto_domain(query_domain);
                if let Ok(found) = self
                    .state
                    .plugins
                    .execute_guarded(&pid, |cfg| async move {
                        let http = PluginRegistry::http_client_for(&cfg)?;
                        let client = MetadataPluginServiceClient::new(http, cfg);
                        let resp = client
                            .search_media_metadata(SearchMediaMetadataRequest {
                                domain: EnumValue::from(dom_proto),
                                query: q,
                                ..Default::default()
                            })
                            .await
                            .map_err(|e| e.to_string())?;
                        Ok(resp.into_view().to_owned_message().items)
                    })
                    .await
                {
                    for item in found.into_iter().take(limit) {
                        let existing_id =
                            find_existing_media_id(&self.state, &item.external_ids, query_domain)
                                .await;
                        let canonical_id = existing_id.unwrap_or_else(Uuid::now_v7);
                        let canonical = proto_metadata_to_canonical(canonical_id, &item, &pid);
                        let _ = self
                            .state
                            .store
                            .upsert_canonical_media(canonical.clone(), Vec::new())
                            .await;
                        if !results
                            .iter()
                            .any(|r| r.canonical_id == canonical.canonical_id)
                        {
                            results.push(canonical);
                        }
                    }
                    break;
                }
            }
        }

        let mut items = Vec::with_capacity(results.len());
        for media in results.into_iter().take(limit) {
            let entry = self
                .state
                .store
                .get_library_entry(profile.profile_id, media.canonical_id)
                .await
                .unwrap_or(None);
            items.push(media_to_proto(&media, profile.profile_id, entry.as_ref()));
        }
        let total = items.len() as u64;

        Ok(Response::new(SearchMediaResponse {
            items,
            page: MessageField::some(PageResponse {
                next_page_token: String::new(),
                total_size: Some(total),
                ..Default::default()
            }),
            ..Default::default()
        }))
    }
}

async fn find_existing_media_id(
    state: &CoreState,
    external_ids: &[ExternalId],
    fallback_domain: MediaDomain,
) -> Option<Uuid> {
    for ext in external_ids {
        let dom = proto_domain_to_domain(ext.domain).unwrap_or(fallback_domain);
        if let Ok(Some(id)) = state
            .store
            .find_media_by_external_id(&ext.provider.to_ascii_lowercase(), dom, &ext.value)
            .await
        {
            return Some(id);
        }
    }
    None
}
