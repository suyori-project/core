//! `suyori.api.v1.ViewService` — Server-evaluated SmartViews & Shelf layouts
//! strictly isolated per authenticated profile and backed by PostgreSQL.

use std::sync::Arc;

use suyori_contracts::buffa::MessageField;
use suyori_contracts::connectrpc::{
    ConnectError, Encodable, RequestContext, Response, ServiceRequest, ServiceResult,
};
use suyori_contracts::suyori::api::v1::{
    EvaluateSmartViewRequest, EvaluateSmartViewResponse, GetLayoutRequest, GetLayoutResponse,
    RenderedShelf, ViewService,
};
use suyori_contracts::suyori::common::v1::PageResponse;
use suyori_domain::smart_view::{evaluate_layout, evaluate_smart_view_in_memory};

use crate::auth_ctx::{require_caller, require_owned_profile};
use crate::state::CoreState;

use super::conversions::media_to_proto;

/// ConnectRPC `ViewService` handler.
pub struct ViewServiceImpl {
    pub(crate) state: Arc<CoreState>,
}

impl ViewServiceImpl {
    pub(crate) fn new(state: Arc<CoreState>) -> Self {
        Self { state }
    }
}

impl ViewService for ViewServiceImpl {
    async fn get_layout<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, GetLayoutRequest>,
    ) -> ServiceResult<impl Encodable<GetLayoutResponse> + Send + use<'a>> {
        let caller = require_caller(&self.state, &ctx).await?;
        let req = request.to_owned_message();
        let profile = require_owned_profile(&self.state, &caller, &req.profile_id).await?;
        let placement = if req.placement.trim().is_empty() {
            "home"
        } else {
            req.placement.trim()
        };

        let pres = self.state.presentation.read().await;
        let Some(layout) = pres.layouts.get(placement) else {
            return Ok(Response::new(GetLayoutResponse {
                shelves: Vec::new(),
                profile_customization_allowed: pres.shelf_policy.allow_profile_overrides,
                ..Default::default()
            }));
        };

        let dataset = self
            .state
            .store
            .load_dataset_for_profile(profile.profile_id)
            .await
            .map_err(|e| ConnectError::internal(format!("failed loading view dataset: {e}")))?;

        let rendered = evaluate_layout(
            layout,
            &pres.shelf_policy,
            &profile.roles,
            &pres.smart_views,
            &dataset,
            profile.profile_id,
            (req.items_per_shelf > 0).then_some(req.items_per_shelf),
        )
        .map_err(|e| ConnectError::internal(format!("layout evaluation failed: {e}")))?;

        let profile_lib = dataset.libraries.get(&profile.profile_id);
        let shelves = rendered
            .into_iter()
            .map(|shelf| {
                let items: Vec<_> = shelf
                    .items
                    .iter()
                    .filter_map(|id| {
                        let media = dataset.media.get(id)?;
                        let entry = profile_lib.and_then(|l| l.get(id));
                        Some(media_to_proto(media, profile.profile_id, entry))
                    })
                    .collect();
                let count = items.len() as u64;
                RenderedShelf {
                    shelf_id: shelf.shelf_id,
                    title: shelf.title,
                    placement: shelf.placement,
                    degraded: shelf.degraded,
                    degradation_reason: shelf.degradation_reason,
                    items,
                    page: MessageField::some(PageResponse {
                        next_page_token: String::new(),
                        total_size: Some(count),
                        ..Default::default()
                    }),
                    ..Default::default()
                }
            })
            .collect();

        Ok(Response::new(GetLayoutResponse {
            shelves,
            profile_customization_allowed: pres.shelf_policy.allow_profile_overrides,
            ..Default::default()
        }))
    }

    async fn evaluate_smart_view<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, EvaluateSmartViewRequest>,
    ) -> ServiceResult<impl Encodable<EvaluateSmartViewResponse> + Send + use<'a>> {
        let caller = require_caller(&self.state, &ctx).await?;
        let req = request.to_owned_message();
        let profile = require_owned_profile(&self.state, &caller, &req.profile_id).await?;

        let pres = self.state.presentation.read().await;
        let view = pres.smart_views.get(req.view_id.trim()).ok_or_else(|| {
            ConnectError::not_found(format!("SmartView `{}` not found", req.view_id))
        })?;

        let dataset = self
            .state
            .store
            .load_dataset_for_profile(profile.profile_id)
            .await
            .map_err(|e| ConnectError::internal(format!("failed loading view dataset: {e}")))?;

        let evaluated =
            evaluate_smart_view_in_memory(view, &dataset, profile.profile_id, &pres.smart_views)
                .map_err(|e| ConnectError::internal(format!("SmartView evaluation failed: {e}")))?;

        let profile_lib = dataset.libraries.get(&profile.profile_id);
        let page_size = req
            .page
            .as_option()
            .map(|p| p.page_size)
            .filter(|&n| n > 0)
            .unwrap_or(view.limit) as usize;

        let items: Vec<_> = evaluated
            .into_iter()
            .take(page_size)
            .filter_map(|row| {
                let media = dataset.media.get(&row.canonical_id)?;
                let entry = profile_lib.and_then(|l| l.get(&row.canonical_id));
                Some(media_to_proto(media, profile.profile_id, entry))
            })
            .collect();
        let total = items.len() as u64;

        Ok(Response::new(EvaluateSmartViewResponse {
            view_id: view.id.clone(),
            title: view.title.clone(),
            degraded: false,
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
