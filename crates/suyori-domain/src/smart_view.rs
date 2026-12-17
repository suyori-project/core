//! Server-evaluated SmartView typed AST compiler (parameterized PostgreSQL SQL),
//! deterministic in-memory evaluator, and Shelf presentation layout engine (ADR-0006).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use serde_json::Value;
use suyori_config::{
    DeduplicateBy, LayoutDefinition, Predicate, RelationPredicate, ScoringRule, ShelfDefinition,
    ShelfPolicy, ShelfSource, SmartViewDefinition, SortRule,
};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::DomainError;
use crate::media::{CanonicalMedia, MediaDomain, RelationType};
use crate::sync::{LibraryEntryState, WatchStatus};

/// Strongly typed SQL bind parameter produced by [`compile_smart_view_sql`].
///
/// No user or configuration literal is ever interpolated directly into SQL strings.
#[derive(Debug, Clone, PartialEq)]
pub enum SqlParam {
    /// Text string parameter.
    Text(String),
    /// 64-bit integer parameter.
    Int(i64),
    /// Floating-point parameter.
    Float(f64),
    /// Boolean parameter.
    Bool(bool),
    /// UUID parameter.
    Uuid(Uuid),
    /// Text array parameter (for `= ANY($n)` / array overlap).
    TextArray(Vec<String>),
}

/// Safe parameterized PostgreSQL query compiled from a [`SmartViewDefinition`].
#[derive(Debug, Clone, PartialEq)]
pub struct CompiledSql {
    /// Parameterized PostgreSQL query string (`$1`, `$2`, ...).
    pub sql: String,
    /// Ordered bind parameters matching `$1..=$N`.
    pub params: Vec<SqlParam>,
}

/// Compile a declarative [`SmartViewDefinition`] into a safe parameterized PostgreSQL query.
pub fn compile_smart_view_sql(
    view: &SmartViewDefinition,
    profile_id: Uuid,
    known_views: &BTreeMap<String, SmartViewDefinition>,
) -> Result<CompiledSql, DomainError> {
    let mut visited = BTreeSet::new();
    visited.insert(view.id.clone());

    let mut params = vec![SqlParam::Uuid(profile_id)];
    let mut where_clauses = Vec::new();

    if view.domain != "mixed" {
        let domain = MediaDomain::parse(&view.domain)?;
        let idx = push_param(&mut params, SqlParam::Text(domain.as_str().into()));
        where_clauses.push(format!("m.domain = ${idx}"));
    }

    if let Some(builtin) = &view.builtin {
        match builtin.as_str() {
            "continue_watching" => {
                where_clauses
                    .push("l.status IN ('watching', 'rewatching') AND l.progress_count > 0".into());
            }
            "next_up" => {
                where_clauses.push(
                    "l.status IN ('watching', 'rewatching') AND (m.total_episodes IS NULL OR l.progress_count < m.total_episodes)".into(),
                );
            }
            "missed_sequels" => {
                where_clauses.push(
                    "(l.status IS NULL OR l.status = 'plan_to_watch') AND EXISTS (\
                     SELECT 1 FROM media_relations r \
                     JOIN library_entries rl ON rl.canonical_media_id = r.target_id AND rl.profile_id = $1 \
                     WHERE r.source_id = m.canonical_id AND r.relation_type = 'prequel' AND rl.status = 'completed'\
                     )".into(),
                );
            }
            other => {
                return Err(DomainError::InvalidSmartView(format!(
                    "unknown builtin SmartView `{other}`"
                )));
            }
        }
    }

    if let Some(base_ref) = &view.base_view_ref {
        let clause = compile_in_view(base_ref, "m", "l", &mut params, known_views, &mut visited)?;
        where_clauses.push(clause);
    }

    if let Some(pred) = &view.filter {
        let clause = compile_predicate(pred, "m", "l", &mut params, known_views, &mut visited)?;
        where_clauses.push(clause);
    }

    let score_expr = if view.scoring.is_empty() {
        "0.0::double precision".to_string()
    } else {
        let mut terms = Vec::with_capacity(view.scoring.len());
        for ScoringRule { when, weight } in &view.scoring {
            let cond = compile_predicate(when, "m", "l", &mut params, known_views, &mut visited)?;
            let w_idx = push_param(&mut params, SqlParam::Float(*weight));
            terms.push(format!("CASE WHEN ({cond}) THEN ${w_idx} ELSE 0.0 END"));
        }
        format!("({})", terms.join(" + "))
    };

    let order_by = compile_sort(&view.sort)?;
    let where_sql = if where_clauses.is_empty() {
        "TRUE".to_string()
    } else {
        where_clauses.join(" AND ")
    };
    let limit_idx = push_param(&mut params, SqlParam::Int(i64::from(view.limit.max(1))));

    let sql = match view.deduplicate_by {
        DeduplicateBy::CanonicalId => format!(
            "SELECT m.canonical_id, {score_expr} AS computed_score \
             FROM canonical_media m \
             LEFT JOIN library_entries l ON l.canonical_media_id = m.canonical_id AND l.profile_id = $1 \
             WHERE {where_sql} \
             ORDER BY {order_by} \
             LIMIT ${limit_idx}"
        ),
        DeduplicateBy::FranchiseRoot => format!(
            "SELECT canonical_id, computed_score FROM (\
                SELECT DISTINCT ON (COALESCE(m.franchise_root_id, m.canonical_id)) \
                    m.canonical_id, {score_expr} AS computed_score, \
                    m.release_year, m.community_score, m.primary_title, \
                    l.updated_at, l.last_watched_at, l.completed_at, l.score_normalized \
                FROM canonical_media m \
                LEFT JOIN library_entries l ON l.canonical_media_id = m.canonical_id AND l.profile_id = $1 \
                WHERE {where_sql} \
                ORDER BY COALESCE(m.franchise_root_id, m.canonical_id), {order_by}\
             ) deduped \
             ORDER BY computed_score DESC, canonical_id ASC \
             LIMIT ${limit_idx}"
        ),
    };

    Ok(CompiledSql { sql, params })
}

fn push_param(params: &mut Vec<SqlParam>, param: SqlParam) -> usize {
    params.push(param);
    params.len()
}

fn compile_in_view(
    target_view_id: &str,
    m_alias: &str,
    l_alias: &str,
    params: &mut Vec<SqlParam>,
    known_views: &BTreeMap<String, SmartViewDefinition>,
    visited: &mut BTreeSet<String>,
) -> Result<String, DomainError> {
    if !visited.insert(target_view_id.to_string()) {
        return Err(DomainError::CyclicSmartView(target_view_id.to_string()));
    }
    let target = known_views.get(target_view_id).ok_or_else(|| {
        DomainError::InvalidSmartView(format!("referenced view `{target_view_id}` not found"))
    })?;

    let mut sub_clauses = Vec::new();
    if target.domain != "mixed" {
        let domain = MediaDomain::parse(&target.domain)?;
        let idx = push_param(params, SqlParam::Text(domain.as_str().into()));
        sub_clauses.push(format!("{m_alias}.domain = ${idx}"));
    }
    if let Some(pred) = &target.filter {
        sub_clauses.push(compile_predicate(
            pred,
            m_alias,
            l_alias,
            params,
            known_views,
            visited,
        )?);
    }
    visited.remove(target_view_id);

    if sub_clauses.is_empty() {
        Ok("TRUE".into())
    } else {
        Ok(format!("({})", sub_clauses.join(" AND ")))
    }
}

fn compile_predicate(
    pred: &Predicate,
    m_alias: &str,
    l_alias: &str,
    params: &mut Vec<SqlParam>,
    known_views: &BTreeMap<String, SmartViewDefinition>,
    visited: &mut BTreeSet<String>,
) -> Result<String, DomainError> {
    match pred {
        Predicate::All { all } => {
            if all.is_empty() {
                return Ok("TRUE".into());
            }
            let parts: Result<Vec<_>, _> = all
                .iter()
                .map(|p| compile_predicate(p, m_alias, l_alias, params, known_views, visited))
                .collect();
            Ok(format!("({})", parts?.join(" AND ")))
        }
        Predicate::Any { any } => {
            if any.is_empty() {
                return Ok("FALSE".into());
            }
            let parts: Result<Vec<_>, _> = any
                .iter()
                .map(|p| compile_predicate(p, m_alias, l_alias, params, known_views, visited))
                .collect();
            Ok(format!("({})", parts?.join(" OR ")))
        }
        Predicate::Not { not } => {
            let inner = compile_predicate(not, m_alias, l_alias, params, known_views, visited)?;
            Ok(format!("(NOT ({inner}))"))
        }
        Predicate::InView { in_view } => {
            compile_in_view(in_view, m_alias, l_alias, params, known_views, visited)
        }
        Predicate::RelationExists { relation_exists } => {
            compile_relation_exists(relation_exists, m_alias, params, known_views, visited)
        }
        Predicate::Field { field, op, value } => {
            compile_field_predicate(field, op, value.as_ref(), m_alias, l_alias, params)
        }
    }
}

fn compile_relation_exists(
    rel: &RelationPredicate,
    parent_m_alias: &str,
    params: &mut Vec<SqlParam>,
    known_views: &BTreeMap<String, SmartViewDefinition>,
    visited: &mut BTreeSet<String>,
) -> Result<String, DomainError> {
    let rel_type = RelationType::parse(&rel.relation_type)?;
    let max_depth = rel.max_depth.clamp(1, 5);
    let rel_idx = push_param(params, SqlParam::Text(rel_type.as_str().into()));
    let target_cond =
        compile_predicate(&rel.target_where, "rm", "rl", params, known_views, visited)?;

    if max_depth == 1 {
        Ok(format!(
            "EXISTS (\
                SELECT 1 FROM media_relations r \
                JOIN canonical_media rm ON rm.canonical_id = r.target_id \
                LEFT JOIN library_entries rl ON rl.canonical_media_id = rm.canonical_id AND rl.profile_id = $1 \
                WHERE r.source_id = {parent_m_alias}.canonical_id \
                  AND r.relation_type = ${rel_idx} \
                  AND ({target_cond})\
            )"
        ))
    } else {
        let depth_idx = push_param(params, SqlParam::Int(i64::from(max_depth)));
        Ok(format!(
            "EXISTS (\
                WITH RECURSIVE walk(target_id, depth) AS (\
                    SELECT r.target_id, 1 FROM media_relations r \
                    WHERE r.source_id = {parent_m_alias}.canonical_id AND r.relation_type = ${rel_idx} \
                    UNION \
                    SELECT r2.target_id, w.depth + 1 FROM walk w \
                    JOIN media_relations r2 ON r2.source_id = w.target_id AND r2.relation_type = ${rel_idx} \
                    WHERE w.depth < ${depth_idx}\
                ) \
                SELECT 1 FROM walk w \
                JOIN canonical_media rm ON rm.canonical_id = w.target_id \
                LEFT JOIN library_entries rl ON rl.canonical_media_id = rm.canonical_id AND rl.profile_id = $1 \
                WHERE ({target_cond})\
            )"
        ))
    }
}

#[derive(Clone, Copy)]
enum FieldKind {
    Text,
    Int,
    Float,
    Bool,
    TextArray,
    Timestamp,
}

fn resolve_whitelisted_column(
    field: &str,
    m_alias: &str,
    l_alias: &str,
) -> Result<(String, FieldKind), DomainError> {
    let mapped = match field {
        "media.domain" => (format!("{m_alias}.domain"), FieldKind::Text),
        "media.anime_format" => (format!("{m_alias}.anime_format"), FieldKind::Text),
        "media.release_status" => (format!("{m_alias}.release_status"), FieldKind::Text),
        "media.release_year" => (format!("{m_alias}.release_year"), FieldKind::Int),
        "media.total_episodes" => (format!("{m_alias}.total_episodes"), FieldKind::Int),
        "media.community_score" => (format!("{m_alias}.community_score"), FieldKind::Float),
        "media.genres" => (format!("{m_alias}.genres"), FieldKind::TextArray),
        "media.tags" => (format!("{m_alias}.tags"), FieldKind::TextArray),
        "media.studios" => (format!("{m_alias}.studios"), FieldKind::TextArray),
        "media.is_adult" => (format!("{m_alias}.is_adult"), FieldKind::Bool),
        "library.status" => (format!("{l_alias}.status"), FieldKind::Text),
        "library.progress_count" => (format!("{l_alias}.progress_count"), FieldKind::Int),
        "library.rewatch_count" => (format!("{l_alias}.rewatch_count"), FieldKind::Int),
        "library.score_normalized" => (format!("{l_alias}.score_normalized"), FieldKind::Int),
        "library.is_private" => (format!("{l_alias}.is_private"), FieldKind::Bool),
        "library.custom_lists" => (format!("{l_alias}.custom_lists"), FieldKind::TextArray),
        "library.updated_at" => (format!("{l_alias}.updated_at"), FieldKind::Timestamp),
        "library.last_watched_at" => (format!("{l_alias}.last_watched_at"), FieldKind::Timestamp),
        "library.completed_at" => (format!("{l_alias}.completed_at"), FieldKind::Timestamp),
        other => {
            return Err(DomainError::InvalidSmartView(format!(
                "field `{other}` is not in the SmartView whitelist"
            )));
        }
    };
    Ok(mapped)
}

fn compile_field_predicate(
    field: &str,
    op: &str,
    value: Option<&Value>,
    m_alias: &str,
    l_alias: &str,
    params: &mut Vec<SqlParam>,
) -> Result<String, DomainError> {
    let (col, kind) = resolve_whitelisted_column(field, m_alias, l_alias)?;
    if op == "is_null" {
        let want_null = value.and_then(Value::as_bool).unwrap_or(true);
        return Ok(if want_null {
            format!("{col} IS NULL")
        } else {
            format!("{col} IS NOT NULL")
        });
    }

    let val = value.ok_or_else(|| {
        DomainError::InvalidSmartView(format!("operator `{op}` on `{field}` requires a value"))
    })?;

    match op {
        "eq" | "ne" | "gt" | "gte" | "lt" | "lte" => {
            let sql_op = match op {
                "eq" => "=",
                "ne" => "<>",
                "gt" => ">",
                "gte" => ">=",
                "lt" => "<",
                "lte" => "<=",
                _ => unreachable!(),
            };
            let param = json_to_scalar_param(val, kind, field)?;
            let idx = push_param(params, param);
            Ok(format!("{col} {sql_op} ${idx}"))
        }
        "in" | "not_in" => {
            let arr = val.as_array().ok_or_else(|| {
                DomainError::InvalidSmartView(format!(
                    "operator `{op}` on `{field}` requires an array value"
                ))
            })?;
            let items: Result<Vec<String>, DomainError> = arr
                .iter()
                .map(|v| {
                    v.as_str()
                        .map(ToOwned::to_owned)
                        .or_else(|| v.as_i64().map(|n| n.to_string()))
                        .ok_or_else(|| {
                            DomainError::InvalidSmartView(format!(
                                "invalid array element for `{field}`"
                            ))
                        })
                })
                .collect();
            let idx = push_param(params, SqlParam::TextArray(items?));
            if op == "in" {
                Ok(format!("{col}::text = ANY(${idx})"))
            } else {
                Ok(format!(
                    "({col} IS NULL OR NOT ({col}::text = ANY(${idx})))"
                ))
            }
        }
        "contains" => {
            if !matches!(kind, FieldKind::TextArray) {
                return Err(DomainError::InvalidSmartView(format!(
                    "operator `contains` is only valid for array fields, got `{field}`"
                )));
            }
            let needle = val.as_str().ok_or_else(|| {
                DomainError::InvalidSmartView(format!(
                    "`contains` on `{field}` requires a string element"
                ))
            })?;
            let idx = push_param(params, SqlParam::Text(needle.to_string()));
            Ok(format!("${idx} = ANY({col})"))
        }
        other => Err(DomainError::InvalidSmartView(format!(
            "unsupported predicate operator `{other}`"
        ))),
    }
}

fn json_to_scalar_param(
    val: &Value,
    kind: FieldKind,
    field: &str,
) -> Result<SqlParam, DomainError> {
    match kind {
        FieldKind::Text | FieldKind::Timestamp => val
            .as_str()
            .map(|s| SqlParam::Text(s.to_string()))
            .ok_or_else(|| {
                DomainError::InvalidSmartView(format!("field `{field}` expects a string value"))
            }),
        FieldKind::Int => val.as_i64().map(SqlParam::Int).ok_or_else(|| {
            DomainError::InvalidSmartView(format!("field `{field}` expects an integer value"))
        }),
        FieldKind::Float => val.as_f64().map(SqlParam::Float).ok_or_else(|| {
            DomainError::InvalidSmartView(format!("field `{field}` expects a numeric value"))
        }),
        FieldKind::Bool => val.as_bool().map(SqlParam::Bool).ok_or_else(|| {
            DomainError::InvalidSmartView(format!("field `{field}` expects a boolean value"))
        }),
        FieldKind::TextArray => Err(DomainError::InvalidSmartView(format!(
            "array field `{field}` requires `contains`"
        ))),
    }
}

fn compile_sort(rules: &[SortRule]) -> Result<String, DomainError> {
    if rules.is_empty() {
        return Ok("computed_score DESC, m.canonical_id ASC".into());
    }
    let mut parts = Vec::with_capacity(rules.len() + 1);
    for rule in rules {
        let col = match rule.by.as_str() {
            "computed_score" => "computed_score",
            "media.release_year" => "m.release_year",
            "media.community_score" => "m.community_score",
            "media.primary_title" => "m.primary_title",
            "library.updated_at" => "l.updated_at",
            "library.last_watched_at" => "l.last_watched_at",
            "library.completed_at" => "l.completed_at",
            "library.score_normalized" => "l.score_normalized",
            other => {
                return Err(DomainError::InvalidSmartView(format!(
                    "sort field `{other}` is not in the SmartView whitelist"
                )));
            }
        };
        let dir = match rule.direction.as_str() {
            "asc" => "ASC NULLS LAST",
            "desc" => "DESC NULLS LAST",
            other => {
                return Err(DomainError::InvalidSmartView(format!(
                    "invalid sort direction `{other}`"
                )));
            }
        };
        parts.push(format!("{col} {dir}"));
    }
    parts.push("m.canonical_id ASC".into());
    Ok(parts.join(", "))
}

// ---------------------------------------------------------------------------
// Pure In-Memory SmartView & Shelf Layout Evaluator
// ---------------------------------------------------------------------------

/// In-memory dataset snapshot evaluated by [`evaluate_smart_view_in_memory`] and [`evaluate_layout`].
#[derive(Debug, Default)]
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

/// Evaluate a [`SmartViewDefinition`] purely in memory (identical semantics to compiled SQL).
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

    // Base candidate pool: catalog -> base_view -> all canonical media.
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

    // Deterministic sort.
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

    // Deduplicate.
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
            eval_field_predicate(field, op, value.as_ref(), media, entry)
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
                if edge.relation_type != rel_type {
                    continue;
                }
                if !seen.insert(edge.target_id) {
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
        "library.status" => entry.map(|e| Value::String(e.status.as_str().into())),
        "library.progress_count" => entry.map(|e| Value::from(e.progress_count)),
        "library.rewatch_count" => entry.map(|e| Value::from(e.rewatch_count)),
        "library.score_normalized" => entry.and_then(|e| e.score_normalized).map(Value::from),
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
        "computed_score" => a.computed_score.total_cmp(&b.computed_score),
        "media.release_year" => ma
            .and_then(|m| m.release_year)
            .cmp(&mb.and_then(|m| m.release_year)),
        "media.community_score" => ma
            .and_then(|m| m.community_score)
            .unwrap_or(0.0)
            .total_cmp(&mb.and_then(|m| m.community_score).unwrap_or(0.0)),
        "media.primary_title" => ma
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
        "library.score_normalized" => la
            .and_then(|e| e.score_normalized)
            .cmp(&lb.and_then(|e| e.score_normalized)),
        _ => std::cmp::Ordering::Equal,
    }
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

        // Apply cross-shelf exclusions (`exclude_items_from_shelves`).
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
