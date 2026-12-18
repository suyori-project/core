//! Parameterized PostgreSQL SQL compiler for declarative `SmartViewDefinition` ASTs.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;
use suyori_config::{
    DeduplicateBy, Predicate, RelationPredicate, ScoringRule, SmartViewDefinition, SortRule,
};

use crate::DomainError;
use crate::media::{MediaDomain, RelationType};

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
    Uuid(uuid::Uuid),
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
    profile_id: uuid::Uuid,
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
                    m.release_year, m.started_at, m.community_score, m.primary_title, \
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
        "media.has_unaired_episodes" => (
            format!("({m_alias}.release_status IN ('releasing', 'not_yet_released'))"),
            FieldKind::Bool,
        ),
        "library.in_library" => (format!("({l_alias}.status IS NOT NULL)"), FieldKind::Bool),
        "library.status" => (format!("{l_alias}.status"), FieldKind::Text),
        "library.progress_count" => (format!("{l_alias}.progress_count"), FieldKind::Int),
        "library.rewatch_count" => (format!("{l_alias}.rewatch_count"), FieldKind::Int),
        "library.score" | "library.score_normalized" => {
            (format!("{l_alias}.score_normalized"), FieldKind::Int)
        }
        "library.has_unwatched_aired_episodes" => (
            format!(
                "({l_alias}.status IS NOT NULL AND ({m_alias}.total_episodes IS NULL OR {l_alias}.progress_count < {m_alias}.total_episodes))"
            ),
            FieldKind::Bool,
        ),
        "library.days_since_last_watched" => (
            format!(
                "EXTRACT(EPOCH FROM (NOW() - COALESCE({l_alias}.last_watched_at, {l_alias}.updated_at))) / 86400.0"
            ),
            FieldKind::Float,
        ),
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
            "computed_score" | "catalog.rank" => "computed_score",
            "media.release_year" => "m.release_year",
            "media.started_at" => "m.started_at",
            "media.community_score" => "m.community_score",
            "media.title" | "media.primary_title" => "m.primary_title",
            "library.updated_at" => "l.updated_at",
            "library.last_watched_at" => "l.last_watched_at",
            "library.completed_at" => "l.completed_at",
            "library.score" | "library.score_normalized" => "l.score_normalized",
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
