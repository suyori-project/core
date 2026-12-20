//! Scalar comparisons and ordering for the reference evaluator.
use super::*;
use crate::media::ReleaseStatus;
use serde_json::Value;
use suyori_config::SortRule;

pub(super) fn eval_field_predicate(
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

pub(super) fn compare_by_sort_rule(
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
