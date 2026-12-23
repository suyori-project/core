//! Read a bounded catalog window through the declared category. Only
//! normalized, same-domain identifiers are admitted to hydration.
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::time::Duration;
use suyori_config::CatalogSource;
use suyori_contracts::suyori::common::v1::{ExternalId, PageRequest};
use suyori_contracts::suyori::plugin::v1::{
    CatalogEntry, CatalogPluginServiceClient, FetchCatalogRequest,
    GetRecommendationCapabilitiesRequest, GetRecommendationsRequest,
    RecommendationPluginServiceClient, RecommendationSeed,
};
use suyori_domain::media::MediaDomain;
use suyori_infra::DistributedCache;

use super::Feed;
use crate::api::conversions::{proto_domain_to_domain, watch_status_to_proto};
use crate::ops::to_proto_domain;
use crate::registry::PluginRegistry;
use crate::state::CoreState;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct RecCapabilities {
    pub(super) supports_profile_history: bool,
    pub(super) seed_id_providers: Vec<String>,
}

struct Page {
    entries: Vec<CatalogEntry>,
    next: String,
}

pub(super) async fn fetch(state: &CoreState, feed: &Feed) -> Result<Vec<ExternalId>, String> {
    let (plugin, category) = match &feed.key.catalog.source {
        CatalogSource::PluginCatalog { plugin_id, .. } => (plugin_id, "catalog"),
        CatalogSource::PluginRecommendation { plugin_id, .. } => (plugin_id, "recommendation"),
        CatalogSource::LocalCanonical => return Err("a local catalog has no provider".into()),
    };
    let entry = state
        .plugins
        .get(plugin)
        .map_err(|_| "catalog plugin unavailable")?;
    if !entry
        .config
        .categories
        .iter()
        .any(|c| c.eq_ignore_ascii_case(category))
    {
        return Err("undeclared catalog category".into());
    }
    let mut seeds = Vec::new();
    if category == "recommendation" {
        if feed.seeds.is_empty() {
            return Ok(vec![]);
        }
        seeds = selected_seeds(feed);
    }
    let mut ids = Vec::new();
    let mut seen = HashSet::new();
    let mut visited = HashSet::new();
    let mut page_token = String::new();
    // A provider may filter a complete upstream page out of a sparse feed.
    // Continue on its cursor, with a hard stop for unbounded or cyclic pagination.
    for _ in 0..64 {
        let page = PageRequest {
            page_size: (feed.window - ids.len()).min(50) as u32,
            page_token,
            ..Default::default()
        };
        let response = state
            .plugins
            .execute_guarded(plugin, |cfg| async {
                let http = PluginRegistry::http_client_for(&cfg)?;
                let result = match &feed.key.catalog.source {
                    CatalogSource::PluginCatalog {
                        remote_catalog_id,
                        filters,
                        ..
                    } => {
                        let client = CatalogPluginServiceClient::new(http, cfg);
                        let response = client
                            .fetch_catalog(FetchCatalogRequest {
                                catalog_id: remote_catalog_id.clone(),
                                filters: filters.clone().into_iter().collect(),
                                page: Some(page).into(),
                                ..Default::default()
                            })
                            .await
                            .map_err(|_| "catalog request failed")?
                            .into_view()
                            .to_owned_message();
                        Page {
                            entries: response.entries,
                            next: response.page.next_page_token.clone(),
                        }
                    }
                    CatalogSource::PluginRecommendation { .. } => {
                        let client = RecommendationPluginServiceClient::new(http, cfg);
                        let response = client
                            .get_recommendations(GetRecommendationsRequest {
                                domain: to_proto_domain(feed.domain).into(),
                                seeds: seeds.clone(),
                                page: Some(page).into(),
                                ..Default::default()
                            })
                            .await
                            .map_err(|_| "recommendation request failed")?
                            .into_view()
                            .to_owned_message();
                        Page {
                            entries: response.recommendations,
                            next: response.page.next_page_token.clone(),
                        }
                    }
                    CatalogSource::LocalCanonical => return Err("invalid remote feed".into()),
                };
                if result.entries.iter().any(|item| {
                    item.external_id
                        .as_option()
                        .is_none_or(|id| !valid(id, feed.domain))
                }) {
                    return Err("catalog returned an invalid or foreign ID".into());
                }
                Ok(result)
            })
            .await
            .map_err(|_| "catalog temporarily unavailable")?;
        for item in response.entries {
            let mut id = item.external_id.into_option().ok_or("missing catalog ID")?;
            id.provider.make_ascii_lowercase();
            if seen.insert((id.provider.clone(), id.value.clone())) {
                ids.push(id);
                if ids.len() == feed.window {
                    return Ok(ids);
                }
            }
        }
        page_token = response.next;
        if page_token.is_empty() {
            return Ok(ids);
        }
        if !visited.insert(page_token.clone()) {
            return Err("catalog cursor did not advance".into());
        }
    }
    Err("catalog exceeded its page budget".into())
}

fn valid(id: &ExternalId, domain: MediaDomain) -> bool {
    proto_domain_to_domain(id.domain) == Some(domain)
        && !id.provider.trim().is_empty()
        && !id.value.trim().is_empty()
        && id.confidence.is_finite()
}

pub(super) async fn recommendation_capabilities(
    state: &CoreState,
    plugin: &str,
    media_domain: MediaDomain,
) -> Result<RecCapabilities, String> {
    let entry = state
        .plugins
        .get(plugin)
        .map_err(|_| "recommendation plugin unavailable")?;
    if !entry
        .config
        .categories
        .iter()
        .any(|c| c.eq_ignore_ascii_case("recommendation"))
    {
        return Err("undeclared recommendation category".into());
    }
    let domain = to_proto_domain(media_domain);
    let cache_key = format!("rec-caps:v1:{plugin}:{}", media_domain.as_str());
    let live = state
        .plugins
        .execute_guarded(plugin, |cfg| async move {
            let client =
                RecommendationPluginServiceClient::new(PluginRegistry::http_client_for(&cfg)?, cfg);
            let caps = client
                .get_recommendation_capabilities(GetRecommendationCapabilitiesRequest::default())
                .await
                .map_err(|_| "recommendation capabilities unavailable")?
                .into_view()
                .to_owned_message()
                .capabilities
                .into_option()
                .ok_or("missing recommendation capabilities")?;
            if !caps.supports_seed_media || !caps.supported_domains.contains(&domain.into()) {
                return Err("unsupported recommendation target".into());
            }
            let mut seed_id_providers = Vec::new();
            for provider in &caps.supported_seed_id_providers {
                let normalized = provider.trim().to_ascii_lowercase();
                if !normalized.is_empty() && !seed_id_providers.contains(&normalized) {
                    seed_id_providers.push(normalized);
                }
            }
            Ok(RecCapabilities {
                supports_profile_history: caps.supports_profile_history,
                seed_id_providers,
            })
        })
        .await;
    match live {
        Ok(caps) => {
            if let Ok(bytes) = serde_json::to_vec(&caps) {
                let _ = state
                    .cache
                    .set(
                        &cache_key,
                        bytes,
                        Duration::from_secs(3600),
                        Duration::from_secs(86400),
                    )
                    .await;
            }
            Ok(caps)
        }
        Err(_) => {
            if let Ok(Some(cached)) = state.cache.get(&cache_key).await
                && let Ok(caps) = serde_json::from_slice::<RecCapabilities>(&cached.payload)
            {
                return Ok(caps);
            }
            Err("recommendation inputs unavailable".into())
        }
    }
}

fn selected_seeds(feed: &Feed) -> Vec<RecommendationSeed> {
    let domain = to_proto_domain(feed.domain);
    feed.seeds
        .iter()
        .take(if feed.supports_profile_history { 20 } else { 1 })
        .map(|seed| RecommendationSeed {
            external_id: Some(ExternalId {
                provider: seed.provider.clone(),
                value: seed.value.clone(),
                domain: domain.into(),
                confidence: 1.0,
                ..Default::default()
            })
            .into(),
            status: watch_status_to_proto(seed.status).into(),
            score_normalized: seed.score,
            ..Default::default()
        })
        .collect()
}
