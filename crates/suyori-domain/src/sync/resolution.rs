//! Apply the owner's choice to exactly one field. Other local edits survive.
use super::{ConflictPolicy, LibraryEntryState, WatchStatus};
use std::collections::BTreeSet;
use time::OffsetDateTime;

/// Resolve one divergent field. A non-regressive choice retains the furthest
/// progress, a set score over a clear, both sets of notes and the stricter
/// privacy setting. A deleted entry can only be restored from observed data.
pub fn resolve_field(
    mut local: Option<LibraryEntryState>,
    field: &str,
    remote: &str,
    restored: Option<LibraryEntryState>,
    choice: ConflictPolicy,
    now: OffsetDateTime,
) -> Result<Option<LibraryEntryState>, &'static str> {
    let merge = match choice {
        ConflictPolicy::PreferLocal => return Ok(local),
        ConflictPolicy::PreferRemote => false,
        ConflictPolicy::NonRegressiveMerge => true,
        ConflictPolicy::ManualReview => return Err("a concrete choice is required"),
    };
    if field == "entry" {
        return match remote {
            "deleted" if merge => Ok(local),
            "deleted" => Ok(None),
            "modified" => {
                let mut entry = restored.ok_or("missing tracker edit")?;
                if merge && local.is_some() {
                    return Ok(local);
                }
                entry.updated_at = now;
                Ok(Some(entry))
            }
            _ => Err("invalid deletion conflict"),
        };
    }
    let Some(entry) = &mut local else {
        return Err("the local entry was deleted");
    };
    match field {
        "status" => {
            let other = WatchStatus::parse(remote).ok_or("invalid status")?;
            if !merge || other.progression_rank() > entry.status.progression_rank() {
                entry.status = other;
            }
        }
        "progress_count" | "rewatch_count" => {
            let value = if field == "progress_count" {
                &mut entry.progress_count
            } else {
                &mut entry.rewatch_count
            };
            let other = remote.parse::<u32>().map_err(|_| "invalid count")?;
            *value = if merge { other.max(*value) } else { other };
        }
        "score_normalized" => {
            // Accept scores from pre-existing conflicts as well as the wire format.
            let raw = remote
                .strip_prefix("Some(")
                .and_then(|s| s.strip_suffix(')'))
                .unwrap_or(remote);
            let other = match raw {
                "None" | "unset" => None,
                _ => Some(
                    raw.parse::<u8>()
                        .ok()
                        .filter(|v| *v <= 100)
                        .ok_or("invalid score")?,
                ),
            };
            entry.score_normalized = if merge {
                entry.score_normalized.max(other)
            } else {
                other
            };
        }
        "custom_lists" => {
            let other: Vec<String> = if remote.starts_with('[') {
                serde_json::from_str(remote).map_err(|_| "invalid list membership")?
            } else {
                // Older records used comma-separated names.
                remote
                    .split(',')
                    .filter(|v| !v.is_empty())
                    .map(String::from)
                    .collect()
            };
            entry.custom_lists = if merge {
                entry
                    .custom_lists
                    .iter()
                    .cloned()
                    .chain(other)
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect()
            } else {
                other
            };
        }
        "notes" => {
            if !merge || entry.notes.is_empty() {
                entry.notes = remote.to_owned();
            } else if !remote.is_empty() && entry.notes != remote {
                entry.notes.push('\n');
                entry.notes.push_str(remote);
            }
        }
        "is_private" => {
            let other = remote.parse::<bool>().map_err(|_| "invalid privacy flag")?;
            entry.is_private = other || (merge && entry.is_private);
        }
        _ => return Err("unrecognized conflict field"),
    }
    entry.updated_at = now;
    Ok(local)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ConflictPolicy::*;

    fn local() -> LibraryEntryState {
        LibraryEntryState {
            status: WatchStatus::Completed,
            progress_count: 10,
            rewatch_count: 2,
            score_normalized: Some(73),
            started_at: None,
            completed_at: None,
            notes: "local".into(),
            is_private: true,
            custom_lists: vec!["Weekends".into()],
            updated_at: OffsetDateTime::UNIX_EPOCH,
        }
    }

    fn choose(field: &str, value: &str, policy: ConflictPolicy) -> LibraryEntryState {
        resolve_field(
            Some(local()),
            field,
            value,
            None,
            policy,
            OffsetDateTime::now_utc(),
        )
        .unwrap()
        .unwrap()
    }

    #[test]
    fn retains_advanced_state_and_list_names_during_merge() {
        assert_eq!(
            choose("status", "dropped", NonRegressiveMerge).status,
            WatchStatus::Completed
        );
        assert_eq!(
            choose("progress_count", "11", NonRegressiveMerge).progress_count,
            11
        );
        assert_eq!(
            choose("rewatch_count", "1", NonRegressiveMerge).rewatch_count,
            2
        );
        assert_eq!(
            choose("notes", "personal", NonRegressiveMerge).notes,
            "local\npersonal"
        );
        assert!(choose("is_private", "false", NonRegressiveMerge).is_private);
        assert_eq!(
            choose("custom_lists", r#"["A, B","Weekends"]"#, NonRegressiveMerge).custom_lists,
            ["A, B", "Weekends"]
        );
        assert_eq!(
            choose("score_normalized", "unset", NonRegressiveMerge).score_normalized,
            Some(73)
        );
        assert_eq!(
            choose("score_normalized", "unset", PreferRemote).score_normalized,
            None
        );
        assert_eq!(
            choose("score_normalized", "Some(83)", PreferRemote).score_normalized,
            Some(83)
        );
        assert_eq!(choose("status", "dropped", PreferLocal), local());
    }

    #[test]
    fn failure_leaves_invalid_choices_and_missing_backups_unresolved() {
        let now = OffsetDateTime::now_utc();
        for (field, value) in [
            ("status", "unknown"),
            ("progress_count", "-1"),
            ("score_normalized", "103"),
            ("entry", "modified"),
            ("custom_lists", "["),
        ] {
            assert!(resolve_field(Some(local()), field, value, None, PreferRemote, now).is_err());
        }
        assert!(resolve_field(Some(local()), "notes", "x", None, ManualReview, now).is_err());
        assert!(
            resolve_field(
                None,
                "entry",
                "modified",
                Some(local()),
                NonRegressiveMerge,
                now
            )
            .unwrap()
            .is_some()
        );
        assert!(
            resolve_field(Some(local()), "entry", "deleted", None, PreferRemote, now)
                .unwrap()
                .is_none()
        );
    }
}
