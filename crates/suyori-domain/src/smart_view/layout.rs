//! Declarative Shelf layout evaluation with RBAC visibility and cross-shelf deduplication.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use suyori_config::{
    LayoutDefinition, ShelfDefinition, ShelfPolicy, ShelfSource, SmartViewDefinition,
};
use uuid::Uuid;

use crate::DomainError;

use super::{InMemoryDataset, evaluate_smart_view_in_memory};

/// Rendered presentation shelf ready for Public API `ViewService.GetLayout`.
#[derive(Debug, Clone)]
pub struct RenderedShelfResult {
    /// Shelf ID.
    pub shelf_id: String,
    /// Display title.
    pub title: String,
    /// Placement name.
    pub placement: String,
    /// True when serving stale/degraded data.
    pub degraded: bool,
    /// Human-readable degradation reason if degraded.
    pub degradation_reason: String,
    /// Ordered canonical media UUIDs after deduplication and cross-shelf exclusions.
    pub items: Vec<Uuid>,
}

/// Evaluate an entire declarative [`LayoutDefinition`] with RBAC role visibility,
/// cross-shelf exclusions, empty behavior, and degraded behavior.
pub fn evaluate_layout(
    layout: &LayoutDefinition,
    _policy: &ShelfPolicy,
    profile_roles: &BTreeSet<String>,
    views: &BTreeMap<String, SmartViewDefinition>,
    dataset: &InMemoryDataset,
    profile_id: Uuid,
    items_per_shelf_override: Option<u32>,
) -> Result<Vec<RenderedShelfResult>, DomainError> {
    let mut rendered_by_id: HashMap<String, HashSet<Uuid>> = HashMap::new();
    let mut results = Vec::new();

    for shelf in &layout.shelves {
        if !shelf_visible(shelf, profile_roles) {
            continue;
        }

        let (raw_items, degraded, degradation_reason) = match &shelf.source {
            ShelfSource::SmartView { smart_view_ref } => {
                let Some(view) = views.get(smart_view_ref) else {
                    continue;
                };
                let evaluated = evaluate_smart_view_in_memory(view, dataset, profile_id, views)?;
                let ids: Vec<Uuid> = evaluated.into_iter().map(|i| i.canonical_id).collect();
                let (deg, reason) = view
                    .base_catalog_ref
                    .as_ref()
                    .and_then(|c| dataset.degraded_catalogs.get(c))
                    .map(|r| (true, r.clone()))
                    .unwrap_or((false, String::new()));
                (ids, deg, reason)
            }
            ShelfSource::Catalog { catalog_ref } => {
                let ids = dataset
                    .catalog_items
                    .get(catalog_ref)
                    .cloned()
                    .unwrap_or_default();
                let (deg, reason) = dataset
                    .degraded_catalogs
                    .get(catalog_ref)
                    .map(|r| (true, r.clone()))
                    .unwrap_or((false, String::new()));
                (ids, deg, reason)
            }
        };

        if degraded && shelf.degraded_behavior == "hide" {
            continue;
        }

        let mut excluded = HashSet::new();
        for ref_shelf_id in &shelf.exclude_items_from_shelves {
            if let Some(prev_ids) = rendered_by_id.get(ref_shelf_id) {
                excluded.extend(prev_ids.iter().copied());
            }
        }

        let cap = items_per_shelf_override
            .filter(|&n| n > 0)
            .map(|n| n.min(shelf.max_items))
            .unwrap_or(shelf.max_items) as usize;

        let filtered: Vec<Uuid> = raw_items
            .into_iter()
            .filter(|id| !excluded.contains(id))
            .take(cap)
            .collect();

        if filtered.is_empty() && shelf.empty_behavior == "hide" {
            rendered_by_id.insert(shelf.id.clone(), HashSet::new());
            continue;
        }

        rendered_by_id.insert(shelf.id.clone(), filtered.iter().copied().collect());
        results.push(RenderedShelfResult {
            shelf_id: shelf.id.clone(),
            title: shelf.title.clone(),
            placement: layout.placement.clone(),
            degraded,
            degradation_reason,
            items: filtered,
        });
    }

    Ok(results)
}

fn shelf_visible(shelf: &ShelfDefinition, profile_roles: &BTreeSet<String>) -> bool {
    if shelf.visible_to_roles.is_empty() {
        return true;
    }
    shelf
        .visible_to_roles
        .iter()
        .any(|role| profile_roles.contains(role))
}
