//! Authenticated layouts. Compile each visible source once and project only
//! the bounded page of canonical results selected by PostgreSQL.
mod selection;
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use crate::auth_ctx::{require_caller, require_owned_profile};
use crate::state::CoreState;
use crate::store::{ProfileRecord, media_pg::PresentedMedia};
use suyori_contracts::buffa::MessageField;
use suyori_contracts::connectrpc::{
    ConnectError, Encodable, RequestContext, Response, ServiceRequest, ServiceResult,
};
use suyori_contracts::suyori::api::v1::{
    CanonicalMedia, EvaluateSmartViewRequest, EvaluateSmartViewResponse, GetLayoutRequest,
    GetLayoutResponse, RenderedShelf, ViewService,
};
use suyori_contracts::suyori::common::v1::PageResponse;
use uuid::Uuid;

use super::conversions::{attach_entry_progress, media_to_proto};
use selection::Selection;

/// ConnectRPC `ViewService` handler.
pub struct ViewServiceImpl {
    pub(crate) state: Arc<CoreState>,
}

impl ViewServiceImpl {
    pub(crate) fn new(state: Arc<CoreState>) -> Self {
        Self { state }
    }

    async fn items(
        &self,
        profile: &ProfileRecord,
        ids: &[Uuid],
    ) -> Result<Vec<CanonicalMedia>, ConnectError> {
        let rows: Vec<PresentedMedia> = self
            .state
            .store
            .display_media(profile, ids)
            .await
            .map_err(|_| ConnectError::internal("cannot load view items"))?;
        let entry_ids: Vec<Uuid> = rows
            .iter()
            .filter_map(|(m, l)| l.is_some().then_some(m.canonical_id))
            .collect();
        let progress_map = self
            .state
            .store
            .load_entry_progress_batch(profile.profile_id, &entry_ids)
            .await
            .map_err(|_| ConnectError::internal("cannot load view progress"))?;
        Ok(rows
            .into_iter()
            .map(|(m, l)| {
                let mut item = media_to_proto(&m, profile.profile_id, l.as_ref());
                if let Some(proto_entry) = item.profile_entry.as_option_mut() {
                    attach_entry_progress(proto_entry, progress_map.get(&m.canonical_id));
                }
                item
            })
            .collect())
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
        let placement = match req.placement.trim() {
            "" => "home",
            id => id,
        };
        // Never hold the presentation lock over a remote provider call.
        let pres = self.state.presentation.read().await.clone();
        let mut selection = Selection::new(&self.state, &pres, &profile);
        let mut response = GetLayoutResponse {
            profile_customization_allowed: pres.shelf_policy.allow_profile_overrides,
            ..Default::default()
        };
        let Some(layout) = pres.layouts.get(placement) else {
            return Ok(Response::new(response));
        };
        let mut rendered = BTreeMap::<&str, Vec<Uuid>>::new();
        for shelf in &layout.shelves {
            if !crate::state::shelf_visible(shelf, &profile.roles) {
                continue;
            }
            let source = selection.source(&shelf.source)?;
            let (mut ids, degraded) = selection.select(&source).await?;
            if degraded && shelf.degraded_behavior == "hide" {
                continue;
            }
            let excluded: HashSet<_> = shelf
                .exclude_items_from_shelves
                .iter()
                .filter_map(|id| rendered.get(id.as_str()))
                .flatten()
                .copied()
                .collect();
            ids.retain(|id| !excluded.contains(id));
            let cap = if req.items_per_shelf == 0 {
                shelf.max_items
            } else {
                req.items_per_shelf.min(shelf.max_items)
            };
            ids.truncate(cap as usize);
            if ids.is_empty() && shelf.empty_behavior == "hide" {
                continue;
            }
            let items = self.items(&profile, &ids).await?;
            rendered.insert(&shelf.id, ids);
            response.shelves.push(RenderedShelf {
                shelf_id: shelf.id.clone(),
                title: shelf.title.clone(),
                placement: placement.to_owned(),
                degraded,
                degradation_reason: if degraded {
                    "Catalog refresh pending".into()
                } else {
                    String::new()
                },
                page: MessageField::some(PageResponse {
                    total_size: Some(items.len() as u64),
                    ..Default::default()
                }),
                items,
                ..Default::default()
            });
        }
        Ok(Response::new(response))
    }

    async fn evaluate_smart_view<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, EvaluateSmartViewRequest>,
    ) -> ServiceResult<impl Encodable<EvaluateSmartViewResponse> + Send + use<'a>> {
        let caller = require_caller(&self.state, &ctx).await?;
        let req = request.to_owned_message();
        let profile = require_owned_profile(&self.state, &caller, &req.profile_id).await?;
        let pres = self.state.presentation.read().await.clone();
        let view = pres
            .smart_views
            .get(req.view_id.trim())
            .filter(|v| pres.view_visible(&v.id, &profile.roles))
            .ok_or_else(|| ConnectError::not_found("SmartView not found"))?;
        let offset = match req.page.page_token.as_str() {
            "" => 0,
            token => token
                .parse::<usize>()
                .ok()
                .filter(|n| *n <= view.limit as usize)
                .ok_or_else(|| ConnectError::invalid_argument("invalid view page token"))?,
        };
        let size = if req.page.page_size == 0 {
            view.limit
        } else {
            req.page.page_size.min(view.limit)
        } as usize;
        let mut selection = Selection::new(&self.state, &pres, &profile);
        let (ids, degraded) = selection.select(view).await?;
        let end = (offset + size).min(ids.len());
        let items = self.items(&profile, &ids[offset.min(end)..end]).await?;
        Ok(Response::new(EvaluateSmartViewResponse {
            view_id: view.id.clone(),
            title: view.title.clone(),
            degraded,
            items,
            page: MessageField::some(PageResponse {
                next_page_token: if end < ids.len() {
                    end.to_string()
                } else {
                    String::new()
                },
                total_size: Some(ids.len() as u64),
                ..Default::default()
            }),
            ..Default::default()
        }))
    }
}
