//! Closed set of field names, operators and sort expressions.
use super::{DomainError, SortRule, SqlParam, push_param};
use serde_json::Value;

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
                "({l_alias}.status IS NOT NULL AND {l_alias}.progress_count < (
                    SELECT COUNT(*) FILTER (WHERE air.aired_at <= NOW()) +
                        CASE WHEN {m_alias}.release_status='finished' THEN
                            GREATEST(COUNT(*), COALESCE({m_alias}.total_episodes,0)) - COUNT(air.aired_at)
                        ELSE 0 END
                    FROM canonical_episodes air
                    WHERE air.canonical_media_id={m_alias}.canonical_id AND air.kind='regular'
                ))"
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

pub(super) fn compile_field_predicate(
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
            let ty = match kind {
                FieldKind::Int => "::bigint",
                FieldKind::Float => "::double precision",
                FieldKind::Timestamp => "::text::timestamptz",
                _ => "",
            };
            Ok(format!("COALESCE(({col}) {sql_op} ${idx}{ty}, FALSE)"))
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
                Ok(format!("COALESCE(({col})::text = ANY(${idx}), FALSE)"))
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
            Ok(format!("COALESCE(${idx} = ANY({col}), FALSE)"))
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

pub(super) fn compile_sort(
    rules: &[SortRule],
    score: &str,
    catalog_rank: &str,
) -> Result<String, DomainError> {
    if rules.is_empty() {
        return Ok(format!(
            "{score} DESC, {catalog_rank} ASC NULLS LAST, m.canonical_id ASC"
        ));
    }
    let mut parts = Vec::with_capacity(rules.len() + 1);
    for rule in rules {
        let col = match rule.by.as_str() {
            "computed_score" => score,
            "catalog.rank" => catalog_rank,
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
    if !rules.iter().any(|r| r.by == "computed_score") {
        parts.push(format!("{score} DESC"));
    }
    parts.push("m.canonical_id ASC".into());
    Ok(parts.join(", "))
}
