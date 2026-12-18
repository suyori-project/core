//! Deterministic in-memory evaluator mirroring [`super::compile_smart_view_sql`].

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use serde_json::Value;
use suyori_config::{DeduplicateBy, Predicate, RelationPredicate, SmartViewDefinition, SortRule};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::DomainError;
use crate::media::{CanonicalMedia, MediaDomain, RelationType, ReleaseStatus};
use crate::sync::{LibraryEntryState, WatchStatus};

/// In-memory dataset snapshot evaluated by [`evaluate_smart_view_in_memory`] and [`super::evaluate_layout`].
#[derive(Debug, Default, Clone)]
pub struct InMemoryDataset {
    /// Canonical media records keyed by canonical UUID.
    pub media: BTreeMap<Uuid, CanonicalMedia>,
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
        "missed_sequels" => {
            let not_started = entry.is_none_or(|e| e.status == WatchStatus::PlanToWatch);
            if !not_started {
                return Ok(false);
            }
            let lib = dataset.libraries.get(&profile_id);
            Ok(media.relations.iter().any(|r| {
                r.relation_type == RelationType::Prequel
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

fn eval_field_predicate(
    field: &str,
    op: &str,
    value: Option<&Value>,
    media: &CanonicalMedia,
    entry: Option<&LibraryEntryState>,
    dataset: &InMemoryDataset,
    profile_id: Uuid,
) -> Result<bool, DomainError> {
    let extracted: Option<Value> = match field {
        "media.domain" => Some(Value::String(media.domain.as_str().into())),
        "media.anime_format" => media.anime_format.map(|f| Value::String(f.as_str().into())),
        "media.release_status" => Some(Value::String(media.release_status.as_str().into())),
        "media.release_year" => media.release_year.map(Value::from),
        "media.total_episodes" => media.total_episodes.map(Value::from),
        "media.community_score" => media.community_score.map(|s| Value::from(f64::from(s))),
        "media.genres" => Some(Value::Array(
            media.genres.iter().cloned().map(Value::String).collect(),
        )),
        "media.tags" => Some(Value::Array(
            media.tags.iter().cloned().map(Value::String).collect(),
        )),
        "media.studios" => Some(Value::Array(
            media.studios.iter().cloned().map(Value::String).collect(),
        )),
        "media.is_adult" => Some(Value::Bool(media.is_adult)),
        "media.has_unaired_episodes" => Some(Value::Bool(matches!(
            media.release_status,
            ReleaseStatus::Releasing | ReleaseStatus::NotYetReleased
        ))),
        "library.in_library" => Some(Value::Bool(entry.is_some())),
        "library.status" => entry.map(|e| Value::String(e.status.as_str().into())),
        "library.progress_count" => entry.map(|e| Value::from(e.progress_count)),
        "library.rewatch_count" => entry.map(|e| Value::from(e.rewatch_count)),
        "library.score" | "library.score_normalized" => {
            entry.and_then(|e| e.score_normalized).map(Value::from)
        }
        "library.has_unwatched_aired_episodes" => Some(Value::Bool(entry.is_some_and(|e| {
            media
                .total_episodes
                .is_none_or(|total| e.progress_count < total)
        }))),
        "library.days_since_last_watched" => entry.map(|e| {
            let ref_ts = dataset
                .last_watched
                .get(&(profile_id, media.canonical_id))
                .copied()
                .unwrap_or(e.updated_at);
            let days = (OffsetDateTime::now_utc() - ref_ts).as_seconds_f64() / 86_400.0;
            Value::from(days.max(0.0))
        }),
        "library.is_private" => entry.map(|e| Value::Bool(e.is_private)),
        "library.custom_lists" => {
            entry.map(|e| Value::Array(e.custom_lists.iter().cloned().map(Value::String).collect()))
        }
        other => {
            return Err(DomainError::InvalidSmartView(format!(
                "unsupported SmartView field `{other}`"
            )));
        }
    };

    if op == "is_null" {
        let want_null = value.and_then(Value::as_bool).unwrap_or(true);
        return Ok(extracted.is_none() == want_null);
    }

    let Some(actual) = extracted else {
        return Ok(op == "not_in");
    };
    let expected = value.ok_or_else(|| {
        DomainError::InvalidSmartView(format!("operator `{op}` on `{field}` requires value"))
    })?;

    match op {
        "eq" => Ok(actual == *expected),
        "ne" => Ok(actual != *expected),
        "in" => Ok(expected
            .as_array()
            .is_some_and(|arr| arr.iter().any(|item| item == &actual))),
        "not_in" => Ok(expected
            .as_array()
            .is_some_and(|arr| !arr.iter().any(|item| item == &actual))),
        "contains" => Ok(actual
            .as_array()
            .is_some_and(|arr| arr.iter().any(|item| item == expected))),
        "gt" | "gte" | "lt" | "lte" => {
            let (Some(a), Some(b)) = (actual.as_f64(), expected.as_f64()) else {
                return Ok(false);
            };
            Ok(match op {
                "gt" => a > b,
                "gte" => a >= b,
                "lt" => a < b,
                "lte" => a <= b,
                _ => false,
            })
        }
        other => Err(DomainError::InvalidSmartView(format!(
            "unsupported operator `{other}`"
        ))),
    }
}

fn compare_by_sort_rule(
    a: &EvaluatedMediaItem,
    b: &EvaluatedMediaItem,
    rule: &SortRule,
    dataset: &InMemoryDataset,
    profile_id: Uuid,
) -> std::cmp::Ordering {
    let ma = dataset.media.get(&a.canonical_id);
    let mb = dataset.media.get(&b.canonical_id);
    let lib = dataset.libraries.get(&profile_id);
    let la = lib.and_then(|l| l.get(&a.canonical_id));
    let lb = lib.and_then(|l| l.get(&b.canonical_id));

    match rule.by.as_str() {
        "computed_score" | "catalog.rank" => a.computed_score.total_cmp(&b.computed_score),
        "media.release_year" => ma
            .and_then(|m| m.release_year)
            .cmp(&mb.and_then(|m| m.release_year)),
        "media.started_at" => ma
            .and_then(|m| m.started_at)
            .cmp(&mb.and_then(|m| m.started_at)),
        "media.community_score" => ma
            .and_then(|m| m.community_score)
            .unwrap_or(0.0)
            .total_cmp(&mb.and_then(|m| m.community_score).unwrap_or(0.0)),
        "media.title" | "media.primary_title" => ma
            .map(|m| m.primary_title.as_str())
            .cmp(&mb.map(|m| m.primary_title.as_str())),
        "library.updated_at" => la.map(|e| e.updated_at).cmp(&lb.map(|e| e.updated_at)),
        "library.last_watched_at" => dataset
            .last_watched
            .get(&(profile_id, a.canonical_id))
            .cmp(&dataset.last_watched.get(&(profile_id, b.canonical_id))),
        "library.completed_at" => la
            .and_then(|e| e.completed_at)
            .cmp(&lb.and_then(|e| e.completed_at)),
        "library.score" | "library.score_normalized" => la
            .and_then(|e| e.score_normalized)
            .cmp(&lb.and_then(|e| e.score_normalized)),
        _ => std::cmp::Ordering::Equal,
    }
}
