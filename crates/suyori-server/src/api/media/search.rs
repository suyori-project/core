//! Search canonical metadata without crossing domains or replacing a
//! previously merged detail record with a provider's abbreviated search hit.
use crate::api::conversions::{attach_entry_progress, media_to_proto, proto_domain_to_domain};
use crate::api::{
    discovery,
    sync_runtime::{hydrate_search, valid_metadata},
};
use crate::ops::to_proto_domain;
use crate::registry::PluginRegistry;
use crate::state::CoreState;
use crate::store::ProfileRecord;
use std::sync::Arc;
use suyori_contracts::connectrpc::ConnectError;
use suyori_contracts::suyori::api::v1::{SearchMediaRequest, SearchMediaResponse};
use suyori_contracts::suyori::common::v1::{PageRequest, PageResponse};
use suyori_contracts::suyori::plugin::v1::{
    MetadataPluginServiceClient, SearchMediaMetadataRequest,
};
use suyori_domain::media::MediaDomain;
use uuid::Uuid;

pub(super) async fn search(
    state: &Arc<CoreState>,
    owner: &ProfileRecord,
    req: SearchMediaRequest,
) -> Result<SearchMediaResponse, ConnectError> {
    let domain = req
        .domain
        .map(|d| {
            proto_domain_to_domain(d)
                .ok_or_else(|| ConnectError::invalid_argument("invalid search domain"))
        })
        .transpose()?;
    let limit = match req.page.page_size {
        0 => 20,
        size => size.min(100),
    } as usize;
    let offset = match req.page.page_token.as_str() {
        "" => 0,
        raw => raw
            .parse::<usize>()
            .ok()
            .filter(|n| *n <= 10000)
            .ok_or_else(|| ConnectError::invalid_argument("invalid search page token"))?,
    };
    let target = offset + limit + 1;
    let text = req.query.trim();
    let mut ids = Vec::new();
    if text.is_empty()
        && let Some(scope) = domain
    {
        let pres = state.presentation.read().await.clone();
        for catalog in pres
            .catalogs
            .values()
            .filter(|c| c.domain == scope.as_str() && pres.browse_catalog(&c.id, &owner.roles))
        {
            if ids.len() >= target {
                break;
            }
            let feed = discovery::members(
                state,
                owner.into(),
                catalog,
                discovery::window(&pres, &catalog.id),
            )
            .await
            .map_err(|_| ConnectError::unavailable("cannot load catalog"))?;
            if let Some(members) = feed.ids {
                for id in members {
                    if !ids.contains(&id) {
                        ids.push(id)
                    }
                }
            }
        }
    }
    if ids.len() < target {
        for m in state
            .store
            .search_media(text, domain, target)
            .await
            .map_err(|_| ConnectError::internal("cannot search titles"))?
        {
            if !ids.contains(&m.canonical_id) {
                ids.push(m.canonical_id)
            }
        }
    }
    if !text.is_empty() && ids.len() < target {
        expand(state, text, domain, target, &mut ids).await?;
    }
    let end = (offset + limit).min(ids.len());
    let rows = state
        .store
        .display_media(owner, &ids[offset.min(end)..end])
        .await
        .map_err(|_| ConnectError::internal("cannot project search results"))?;
    let entry_ids: Vec<Uuid> = rows
        .iter()
        .filter_map(|(m, l)| l.is_some().then_some(m.canonical_id))
        .collect();
    let progress_map = state
        .store
        .load_entry_progress_batch(owner.profile_id, &entry_ids)
        .await
        .map_err(|_| ConnectError::internal("cannot load search progress"))?;
    let items = rows
        .into_iter()
        .filter(|(m, _)| domain.is_none_or(|d| d == m.domain))
        .map(|(m, l)| {
            let mut item = media_to_proto(&m, owner.profile_id, l.as_ref());
            if let Some(proto_entry) = item.profile_entry.as_option_mut() {
                attach_entry_progress(proto_entry, progress_map.get(&m.canonical_id));
            }
            item
        })
        .collect();
    Ok(SearchMediaResponse {
        items,
        page: Some(PageResponse {
            next_page_token: if end < ids.len() && end <= 10000 {
                end.to_string()
            } else {
                String::new()
            },
            total_size: (end == ids.len()).then_some(ids.len() as u64),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    })
}

async fn expand(
    state: &CoreState,
    text: &str,
    scope: Option<MediaDomain>,
    limit: usize,
    ids: &mut Vec<Uuid>,
) -> Result<(), ConnectError> {
    for domain in [MediaDomain::Anime, MediaDomain::Show, MediaDomain::Movie] {
        if ids.len() >= limit {
            return Ok(());
        }
        if scope.is_some_and(|d| d != domain) {
            continue;
        }
        let mut hits = Vec::new();
        for plugin in state.plugins.by_category("metadata") {
            let status = plugin.status_record().await;
            let supported = &status.manifest.supported_domains;
            let requested = to_proto_domain(domain);
            if !supported.is_empty() && !supported.contains(&requested.into()) {
                continue;
            }
            let request = SearchMediaMetadataRequest {
                domain: requested.into(),
                query: text.to_owned(),
                page: Some(PageRequest {
                    page_size: limit.min(50) as u32,
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            };
            let pid = &plugin.config.id;
            let Ok(found) = state
                .plugins
                .execute_guarded(pid, |cfg| async move {
                    let client = MetadataPluginServiceClient::new(
                        PluginRegistry::http_client_for(&cfg)?,
                        cfg,
                    );
                    let response = client
                        .search_media_metadata(request)
                        .await
                        .map_err(|_| "metadata search failed")?;
                    Ok(response.into_view().to_owned_message().items)
                })
                .await
            else {
                continue;
            };

            hits.extend(
                found
                    .into_iter()
                    .filter(|m| valid_metadata(m, domain))
                    .take(limit.min(50))
                    .map(|m| (pid.clone(), m)),
            );
        }
        let canonical = hydrate_search(state, domain, hits)
            .await
            .map_err(|_| ConnectError::internal("cannot store search results"))?;
        for id in canonical {
            if !ids.contains(&id) {
                ids.push(id);
            }
            if ids.len() >= limit {
                return Ok(());
            }
        }
    }
    Ok(())
}
