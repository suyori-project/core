//! Deterministic in-memory evaluator mirroring [`super::compile_smart_view_sql`].

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

mod airing;
mod fields;
use fields::{compare_by_sort_rule, eval_field_predicate};
use suyori_config::{DeduplicateBy, Predicate, RelationPredicate, SmartViewDefinition};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::DomainError;
use crate::media::{CanonicalMedia, MediaDomain, RelationType};
use crate::sync::{LibraryEntryState, WatchStatus};

/// In-memory dataset snapshot evaluated by [`evaluate_smart_view_in_memory`] and [`super::evaluate_layout`].
#[derive(Debug, Default, Clone)]
pub struct InMemoryDataset {
    /// Canonical media records keyed by canonical UUID.
    pub media: BTreeMap<Uuid, CanonicalMedia>,
    /// Persisted episodes by owning title. Unknown air times stay unknown.
    pub episodes: HashMap<Uuid, Vec<crate::media::CanonicalEpisode>>,
    /// Per-profile library entries: `profile_id -> (canonical_media_id -> entry)`.
    pub libraries: HashMap<Uuid, HashMap<Uuid, LibraryEntryState>>,
    /// Per-profile last-watched timestamps for ordering (`(profile_id, media_id) -> ts`).
    pub last_watched: HashMap<(Uuid, Uuid), OffsetDateTime>,
    /// Pre-fetched catalog media UUID lists keyed by catalog ID.
    pub catalog_items: BTreeMap<String, Vec<Uuid>>,
    /// Catalog IDs currently degraded/stale.
    pub degraded_catalogs: BTreeMap<String, String>,
}

/// Scored result row returned by [`evaluate_smart_view_in_memory`].
#[derive(Debug, Clone)]
pub struct EvaluatedMediaItem {
    /// Canonical media UUID.
    pub canonical_id: Uuid,
    /// Computed scoring boost total.
    pub computed_score: f64,
}

/// Evaluate a [`SmartViewDefinition`] deterministically over a dataset snapshot.
pub fn evaluate_smart_view_in_memory(
    view: &SmartViewDefinition,
    dataset: &InMemoryDataset,
    profile_id: Uuid,
    known_views: &BTreeMap<String, SmartViewDefinition>,
) -> Result<Vec<EvaluatedMediaItem>, DomainError> {
    let mut visited = BTreeSet::new();
    visited.insert(view.id.clone());
    evaluate_smart_view_inner(view, dataset, profile_id, known_views, &mut visited)
}

fn evaluate_smart_view_inner(
    view: &SmartViewDefinition,
    dataset: &InMemoryDataset,
    profile_id: Uuid,
    known_views: &BTreeMap<String, SmartViewDefinition>,
    visited: &mut BTreeSet<String>,
) -> Result<Vec<EvaluatedMediaItem>, DomainError> {
    let profile_lib = dataset.libraries.get(&profile_id);

    let base_ids: Vec<Uuid> = if let Some(cat_id) = &view.base_catalog_ref {
        dataset
            .catalog_items
            .get(cat_id)
            .cloned()
            .unwrap_or_default()
    } else if let Some(base_view_id) = &view.base_view_ref {
        if !visited.insert(base_view_id.clone()) {
            return Err(DomainError::CyclicSmartView(base_view_id.clone()));
        }
        let target = known_views.get(base_view_id).ok_or_else(|| {
            DomainError::InvalidSmartView(format!("base_view_ref `{base_view_id}` not found"))
        })?;
        let res = evaluate_smart_view_inner(target, dataset, profile_id, known_views, visited)?;
        visited.remove(base_view_id);
        res.into_iter().map(|r| r.canonical_id).collect()
    } else {
        dataset.media.keys().copied().collect()
    };

    let target_domain = if view.domain == "mixed" {
        None
    } else {
        Some(MediaDomain::parse(&view.domain)?)
    };

    let mut matched = Vec::new();
    for id in base_ids {
        let Some(media) = dataset.media.get(&id) else {
            continue;
        };
        if let Some(dom) = target_domain
            && media.domain != dom
        {
            continue;
        }
        let entry = profile_lib.and_then(|l| l.get(&id));

        if let Some(builtin) = &view.builtin
            && !matches_builtin(builtin, media, entry, dataset, profile_id)?
        {
            continue;
        }

        if let Some(pred) = &view.filter
            && !eval_predicate(
                pred,
                media,
                entry,
                dataset,
                profile_id,
                known_views,
                visited,
            )?
        {
            continue;
        }

        let mut score = 0.0;
        for rule in &view.scoring {
            if eval_predicate(
                &rule.when,
                media,
                entry,
                dataset,
                profile_id,
                known_views,
                visited,
            )? {
                score += rule.weight;
            }
        }
        matched.push(EvaluatedMediaItem {
            canonical_id: id,
            computed_score: score,
        });
    }

    matched.sort_by(|a, b| {
        for rule in &view.sort {
            let ord = compare_by_sort_rule(a, b, rule, dataset, profile_id);
            if ord != std::cmp::Ordering::Equal {
                return if rule.direction == "desc" {
                    ord.reverse()
                } else {
                    ord
                };
            }
        }
        b.computed_score
            .total_cmp(&a.computed_score)
            .then_with(|| a.canonical_id.cmp(&b.canonical_id))
    });

    let mut seen_keys = HashSet::new();
    let mut deduped = Vec::new();
    for item in matched {
        let key = match view.deduplicate_by {
            DeduplicateBy::CanonicalId => item.canonical_id,
            DeduplicateBy::FranchiseRoot => dataset
                .media
                .get(&item.canonical_id)
                .and_then(|m| m.franchise_root_id)
                .unwrap_or(item.canonical_id),
        };
        if seen_keys.insert(key) {
            deduped.push(item);
            if deduped.len() >= view.limit as usize {
                break;
            }
        }
    }

    Ok(deduped)
}

fn matches_builtin(
    builtin: &str,
    media: &CanonicalMedia,
    entry: Option<&LibraryEntryState>,
    dataset: &InMemoryDataset,
    profile_id: Uuid,
) -> Result<bool, DomainError> {
    match builtin {
        "continue_watching" => Ok(entry.is_some_and(|e| {
            matches!(e.status, WatchStatus::Watching | WatchStatus::Rewatching)
                && e.progress_count > 0
        })),
        "next_up" => Ok(entry.is_some_and(|e| {
            matches!(e.status, WatchStatus::Watching | WatchStatus::Rewatching)
                && media
                    .total_episodes
                    .is_none_or(|total| e.progress_count < total)
        })),
        "plan_to_watch" => Ok(entry.is_some_and(|e| e.status == WatchStatus::PlanToWatch)),
        "sequels_you_missed" => Ok(airing::sequel(media, entry, dataset, profile_id)),
        "missed_sequels" | "sequels_missed" => {
            let not_started = entry.is_none_or(|e| e.status == WatchStatus::PlanToWatch);
            if !not_started {
                return Ok(false);
            }
            let lib = dataset.libraries.get(&profile_id);
            Ok(media.relations.iter().any(|r| {
                r.relation_type == RelationType::Prequel
                    && dataset
                        .media
                        .get(&r.target_id)
                        .is_some_and(|target| target.domain == media.domain)
                    && lib
                        .and_then(|l| l.get(&r.target_id))
                        .is_some_and(|preq| preq.status == WatchStatus::Completed)
            }))
        }
        other => Err(DomainError::InvalidSmartView(format!(
            "unknown builtin SmartView `{other}`"
        ))),
    }
}

fn eval_predicate(
    pred: &Predicate,
    media: &CanonicalMedia,
    entry: Option<&LibraryEntryState>,
    dataset: &InMemoryDataset,
    profile_id: Uuid,
    known_views: &BTreeMap<String, SmartViewDefinition>,
    visited: &mut BTreeSet<String>,
) -> Result<bool, DomainError> {
    match pred {
        Predicate::All { all } => {
            for child in all {
                if !eval_predicate(
                    child,
                    media,
                    entry,
                    dataset,
                    profile_id,
                    known_views,
                    visited,
                )? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        Predicate::Any { any } => {
            for child in any {
                if eval_predicate(
                    child,
                    media,
                    entry,
                    dataset,
                    profile_id,
                    known_views,
                    visited,
                )? {
                    return Ok(true);
                }
            }
            Ok(false)
        }
        Predicate::Not { not } => Ok(!eval_predicate(
            not,
            media,
            entry,
            dataset,
            profile_id,
            known_views,
            visited,
        )?),
        Predicate::InView { in_view } => {
            if !visited.insert(in_view.clone()) {
                return Err(DomainError::CyclicSmartView(in_view.clone()));
            }
            let target = known_views.get(in_view).ok_or_else(|| {
                DomainError::InvalidSmartView(format!("in_view `{in_view}` not found"))
            })?;
            let items =
                evaluate_smart_view_inner(target, dataset, profile_id, known_views, visited)?;
            visited.remove(in_view);
            Ok(items.iter().any(|i| i.canonical_id == media.canonical_id))
        }
        Predicate::RelationExists { relation_exists } => eval_relation_exists(
            relation_exists,
            media,
            dataset,
            profile_id,
            known_views,
            visited,
        ),
        Predicate::Field { field, op, value } => {
            eval_field_predicate(field, op, value.as_ref(), media, entry, dataset, profile_id)
        }
    }
}

fn eval_relation_exists(
    rel: &RelationPredicate,
    origin: &CanonicalMedia,
    dataset: &InMemoryDataset,
    profile_id: Uuid,
    known_views: &BTreeMap<String, SmartViewDefinition>,
    visited: &mut BTreeSet<String>,
) -> Result<bool, DomainError> {
    let rel_type = RelationType::parse(&rel.relation_type)?;
    let max_depth = rel.max_depth.clamp(1, 5);
    let mut frontier = vec![origin.canonical_id];
    let mut seen = HashSet::new();
    seen.insert(origin.canonical_id);
    let lib = dataset.libraries.get(&profile_id);

    for _depth in 0..max_depth {
        let mut next_frontier = Vec::new();
        for current_id in frontier {
            let Some(current) = dataset.media.get(&current_id) else {
                continue;
            };
            for edge in &current.relations {
                if edge.relation_type != rel_type || !seen.insert(edge.target_id) {
                    continue;
                }
                if let Some(target_media) = dataset.media.get(&edge.target_id) {
                    let target_entry = lib.and_then(|l| l.get(&edge.target_id));
                    if eval_predicate(
                        &rel.target_where,
                        target_media,
                        target_entry,
                        dataset,
                        profile_id,
                        known_views,
                        visited,
                    )? {
                        return Ok(true);
                    }
                    next_frontier.push(edge.target_id);
                }
            }
        }
        if next_frontier.is_empty() {
            break;
        }
        frontier = next_frontier;
    }
    Ok(false)
}
