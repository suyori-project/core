//! Discovery cache shared by the view and media endpoints. Cache entries
//! contain canonical IDs. Profile-specific state is projected on every read.
mod fetch;

use std::{sync::Arc, time::Duration};
use suyori_config::{CatalogDefinition, CatalogSource};
use suyori_domain::media::MediaDomain;
use suyori_infra::LeaseCoordinator;
use uuid::Uuid;

use super::sync_runtime::hydrate_catalog;
use crate::state::CoreState;
use crate::store::{
    catalog_pg::{CacheKey, Seed, Viewer},
    hash_token,
    media_pg::CatalogMembers,
};

struct Feed {
    key: CacheKey,
    domain: MediaDomain,
    seeds: Vec<Seed>,
    supports_profile_history: bool,
    window: usize,
}

pub(super) async fn members(
    state: &Arc<CoreState>,
    viewer: Viewer,
    catalog: &CatalogDefinition,
    window: usize,
) -> Result<CatalogMembers, String> {
    let domain = MediaDomain::parse(&catalog.domain).map_err(|_| "invalid catalog domain")?;
    let (seeds, supports_profile_history) = match &catalog.source {
        CatalogSource::LocalCanonical => {
            return Ok(CatalogMembers {
                domain,
                ids: None,
                degraded: false,
            });
        }
        CatalogSource::PluginCatalog { .. } => (vec![], false),
        CatalogSource::PluginRecommendation {
            plugin_id,
            seed_statuses,
            min_seed_score,
        } => {
            let Ok(rec_caps) = fetch::recommendation_capabilities(state, plugin_id, domain).await
            else {
                return Ok(CatalogMembers {
                    domain,
                    ids: Some(Vec::new()),
                    degraded: true,
                });
            };
            let seeds = state
                .store
                .recommendation_seeds(
                    viewer,
                    domain,
                    &rec_caps.seed_id_providers,
                    seed_statuses,
                    *min_seed_score,
                )
                .await?;
            (seeds, rec_caps.supports_profile_history)
        }
    };
    // Changing a seed, filter, source or domain invalidates the snapshot.
    let definition =
        serde_json::to_string(&(catalog, &seeds, window)).map_err(|_| "invalid catalog inputs")?;
    let key = CacheKey {
        viewer,
        catalog: catalog.clone(),
        input: hash_token(&definition),
    };
    let feed = Feed {
        key,
        domain,
        seeds,
        supports_profile_history,
        window,
    };
    if let Some(current) = state.store.discovery_snapshot(&feed.key).await? {
        if !current.fresh {
            let state = Arc::clone(state);
            tokio::spawn(async move {
                if refresh(&state, &feed, false).await.is_err() {
                    tracing::debug!("catalog refresh deferred");
                }
            });
        }
        return Ok(CatalogMembers {
            domain,
            ids: Some(current.ids),
            degraded: !current.fresh,
        });
    }
    match refresh(state, &feed, true).await {
        Ok(ids) => Ok(CatalogMembers {
            domain,
            ids: Some(ids),
            degraded: false,
        }),
        Err(_) => Ok(CatalogMembers {
            domain,
            ids: Some(Vec::new()),
            degraded: true,
        }),
    }
}

async fn refresh(state: &CoreState, feed: &Feed, cold: bool) -> Result<Vec<Uuid>, String> {
    let key = format!(
        "catalog:{}:{}",
        feed.key.viewer.profile, feed.key.catalog.id
    );
    let holder = Uuid::now_v7().to_string();
    let ttl = Duration::from_secs(45);
    if !state
        .leases
        .try_acquire(&key, &holder, ttl)
        .await
        .map_err(|_| "catalog lease unavailable")?
    {
        if cold {
            // Simultaneous cold pulls share the first completed snapshot.
            for _ in 0..20 {
                tokio::time::sleep(Duration::from_millis(100)).await;
                if let Some(row) = state.store.discovery_snapshot(&feed.key).await?
                    && row.fresh
                {
                    return Ok(row.ids);
                }
            }
        }
        return Err("refresh already in progress".into());
    }
    let result = tokio::time::timeout(Duration::from_secs(40), async {
        if let Some(row) = state.store.discovery_snapshot(&feed.key).await?
            && row.fresh
        {
            return Ok(row.ids);
        }
        let entries = fetch::fetch(state, feed).await?;
        let ids = hydrate_catalog(state, feed.domain, &entries).await?;
        state.store.publish_snapshot(&feed.key, &ids).await?;
        Ok(ids)
    })
    .await;
    if state.leases.release(&key, &holder).await.is_err() {
        tracing::warn!("catalog refresh lease will expire automatically");
    }
    result.map_err(|_| "catalog refresh exceeded deadline")?
}

pub(super) fn window(presentation: &crate::state::LoadedPresentation, id: &str) -> usize {
    let view_sizes = presentation
        .smart_views
        .values()
        .filter(|v| v.base_catalog_ref.as_deref() == Some(id))
        .map(|v| v.limit);
    let shelves = presentation
            .layouts
            .values()
            .flat_map(|l| &l.shelves)
            .filter(|s| matches!(&s.source,suyori_config::ShelfSource::Catalog{catalog_ref} if catalog_ref==id))
            .map(|s| s.max_items);
    // Allow room for filtering and cross-shelf exclusions up to the
    // maximum result count supported by the SmartView schema.
    view_sizes
        .chain(shelves)
        .max()
        .unwrap_or(20)
        .saturating_mul(2)
        .clamp(20, 500) as usize
}
