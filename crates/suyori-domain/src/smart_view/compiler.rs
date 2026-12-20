//! Parameterized PostgreSQL SQL compiler for declarative `SmartViewDefinition` ASTs.

use std::collections::{BTreeMap, BTreeSet};

mod columns;
use columns::{compile_field_predicate, compile_sort};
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
    /// Ordered, profile-scoped catalog membership. Only a local catalog binds NULL.
    CatalogIds(String),
    /// Data domain declared on the catalog, including for mixed SmartViews.
    CatalogDomain(String),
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
    let mut params = vec![SqlParam::Uuid(profile_id)];
    let sql = compile_view(view, &mut params, known_views, &mut BTreeSet::new())?;
    Ok(CompiledSql { sql, params })
}

fn push_param(params: &mut Vec<SqlParam>, param: SqlParam) -> usize {
    params.push(param);
    params.len()
}

fn compile_view(
    view: &SmartViewDefinition,
    params: &mut Vec<SqlParam>,
    known: &BTreeMap<String, SmartViewDefinition>,
    visited: &mut BTreeSet<String>,
) -> Result<String, DomainError> {
    if !visited.insert(view.id.clone()) {
        return Err(DomainError::CyclicSmartView(view.id.clone()));
    }
    let mut clauses = Vec::new();
    if view.domain != "mixed" {
        let domain = MediaDomain::parse(&view.domain)?;
        let idx = push_param(params, SqlParam::Text(domain.as_str().into()));
        clauses.push(format!("m.domain=${idx}"));
    }
    let rank = if let Some(catalog) = &view.base_catalog_ref {
        let ids = push_param(params, SqlParam::CatalogIds(catalog.clone()));
        let domain = push_param(params, SqlParam::CatalogDomain(catalog.clone()));
        clauses.push(format!(
            "m.domain=${domain} AND (${ids}::uuid[] IS NULL OR m.canonical_id=ANY(${ids}))"
        ));
        format!("array_position(${ids}::uuid[],m.canonical_id)")
    } else {
        "NULL::integer".to_owned()
    };
    if let Some(base) = &view.base_view_ref {
        clauses.push(compile_in_view(base, "m", "l", params, known, visited)?);
    }
    if let Some(name) = &view.builtin {
        let clause=match name.as_str(){
            "continue_watching"=>"l.status IN ('watching','rewatching') AND l.progress_count>0",
            "next_up"=>"l.status IN ('watching','rewatching') AND (m.total_episodes IS NULL OR l.progress_count<m.total_episodes)",
            "plan_to_watch"=>"l.status='plan_to_watch'",
            "sequels_you_missed"=>
                "(l.status IS NULL OR l.status='plan_to_watch')
                 AND m.release_status NOT IN ('not_yet_released','cancelled')
                 AND (m.started_at IS NULL OR m.started_at<=NOW())
                 AND (EXISTS (SELECT FROM canonical_episodes e WHERE e.canonical_media_id=m.canonical_id
                                AND e.kind='regular' AND e.aired_at<=NOW())
                      OR (m.release_status IN ('releasing','finished')
                          AND NOT EXISTS (SELECT FROM canonical_episodes e
                                          WHERE e.canonical_media_id=m.canonical_id
                                            AND e.kind='regular' AND e.aired_at>NOW())))
                 AND EXISTS (
                    SELECT FROM media_relations r
                    JOIN canonical_media pre ON pre.canonical_id=r.source_id AND pre.domain=m.domain
                    JOIN library_entries rl ON rl.canonical_media_id=pre.canonical_id AND rl.profile_id=$1
                    WHERE r.target_id=m.canonical_id AND r.relation_type='sequel'
                      AND (rl.status='completed' OR
                           (rl.status='watching' AND pre.total_episodes>0
                            AND rl.progress_count>=pre.total_episodes
                            AND NOT EXISTS (SELECT FROM canonical_episodes e WHERE e.canonical_media_id=pre.canonical_id
                                            AND e.kind='regular' AND e.aired_at>NOW()))))",
            "missed_sequels"|"sequels_missed"=>
                "(l.status IS NULL OR l.status='plan_to_watch') AND EXISTS (
                    SELECT 1 FROM media_relations r
                    JOIN canonical_media pre ON pre.canonical_id=r.target_id AND pre.domain=m.domain
                    JOIN library_entries rl ON rl.canonical_media_id=pre.canonical_id AND rl.profile_id=$1
                    WHERE r.source_id=m.canonical_id AND r.relation_type='prequel' AND rl.status='completed')",
            other=>return Err(DomainError::InvalidSmartView(format!("unknown builtin SmartView `{other}`"))),
        };
        clauses.push(clause.into());
    }
    if let Some(pred) = &view.filter {
        clauses.push(compile_predicate(pred, "m", "l", params, known, visited)?);
    }
    let mut terms = vec!["0.0::double precision".to_owned()];
    for ScoringRule { when, weight } in &view.scoring {
        let predicate = compile_predicate(when, "m", "l", params, known, visited)?;
        let w = push_param(params, SqlParam::Float(*weight));
        terms.push(format!(
            "CASE WHEN ({predicate}) THEN ${w}::double precision ELSE 0 END"
        ));
    }
    let score = format!("({})", terms.join(" + "));
    let order = compile_sort(&view.sort, &score, &rank)?;
    let filter = if clauses.is_empty() {
        "TRUE".to_owned()
    } else {
        clauses.join(" AND ")
    };
    let source = format!(
        "FROM canonical_media m
        LEFT JOIN library_entries l ON l.canonical_media_id=m.canonical_id AND l.profile_id=$1
        WHERE {filter}"
    );
    let cap = push_param(params, SqlParam::Int(i64::from(view.limit.max(1))));
    let sql=match view.deduplicate_by{
        DeduplicateBy::CanonicalId=>format!(
            "SELECT m.canonical_id,{score} AS computed_score {source} ORDER BY {order} LIMIT ${cap}"),
        DeduplicateBy::FranchiseRoot=>format!(
            "SELECT canonical_id,computed_score FROM (
                SELECT m.canonical_id,{score} AS computed_score,
                  ROW_NUMBER() OVER (ORDER BY {order}) AS position,
                  ROW_NUMBER() OVER (PARTITION BY m.domain,COALESCE(m.franchise_root_id,m.canonical_id)
                    ORDER BY {order}) AS entry_number
                {source}
             ) ranked WHERE entry_number=1 ORDER BY position LIMIT ${cap}"),
    };
    visited.remove(&view.id);
    Ok(sql)
}

fn compile_in_view(
    target_id: &str,
    m: &str,
    _library: &str,
    params: &mut Vec<SqlParam>,
    known: &BTreeMap<String, SmartViewDefinition>,
    visited: &mut BTreeSet<String>,
) -> Result<String, DomainError> {
    let view = known
        .get(target_id)
        .ok_or_else(|| DomainError::InvalidSmartView(format!("unknown view `{target_id}`")))?;
    let sql = compile_view(view, params, known, visited)?;
    Ok(format!(
        "{m}.canonical_id IN (SELECT members.canonical_id FROM ({sql}) members)"
    ))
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
    parent: &str,
    params: &mut Vec<SqlParam>,
    known: &BTreeMap<String, SmartViewDefinition>,
    visited: &mut BTreeSet<String>,
) -> Result<String, DomainError> {
    let kind = RelationType::parse(&rel.relation_type)?;
    let idx = push_param(params, SqlParam::Text(kind.as_str().into()));
    // Allocate a distinct pair of aliases at each level so a nested
    // relationship refers to its immediate parent, never to itself.
    let m = format!("rm{idx}");
    let l = format!("rl{idx}");
    let condition = compile_predicate(&rel.target_where, &m, &l, params, known, visited)?;
    let join=format!("JOIN canonical_media {m} ON {m}.canonical_id=r.target_id AND {m}.domain={parent}.domain
        LEFT JOIN library_entries {l} ON {l}.canonical_media_id={m}.canonical_id AND {l}.profile_id=$1");
    if rel.max_depth <= 1 {
        return Ok(format!(
            "EXISTS (SELECT 1 FROM media_relations r {join}
            WHERE r.source_id={parent}.canonical_id AND r.relation_type=${idx} AND ({condition}))"
        ));
    }
    let depth = push_param(params, SqlParam::Int(i64::from(rel.max_depth.min(5))));
    Ok(format!("EXISTS (
        WITH RECURSIVE walk(target_id,depth) AS (
            SELECT e.target_id,1 FROM media_relations e JOIN canonical_media target ON target.canonical_id=e.target_id
            WHERE e.source_id={parent}.canonical_id AND e.relation_type=${idx} AND target.domain={parent}.domain
            UNION
            SELECT e.target_id,w.depth+1 FROM walk w JOIN media_relations e ON e.source_id=w.target_id
            JOIN canonical_media target ON target.canonical_id=e.target_id
            WHERE e.relation_type=${idx} AND w.depth<${depth}::bigint AND target.domain={parent}.domain
        )
        SELECT 1 FROM walk r {join}
        WHERE r.target_id<>{parent}.canonical_id AND ({condition}))"))
}
