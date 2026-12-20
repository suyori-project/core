//! Field-level three-way merge for an entry present on both sides.

use super::*;

pub(super) fn reconcile_both(
    loc: &LibraryEntryState,
    rem: &LibraryEntryState,
    base: Option<&LibraryEntryState>,
    caps: &TrackerCapabilities,
    policy: &SyncReconcilePolicy,
    now: OffsetDateTime,
) -> ReconcileOutcome {
    if policy.role == SyncRole::PushOnly {
        let needs_push = caps.supports_push && !remote_matches_projected(loc, rem, caps, policy);
        return ReconcileOutcome {
            merged_local: loc.clone(),
            should_update_local: false,
            should_delete_local: false,
            should_delete_remote: false,
            remote_push: needs_push.then(|| prepare_remote_push(loc, caps, policy)),
            conflicts: Vec::new(),
            new_snapshot: loc.clone(),
        };
    }

    let mut merged = loc.clone();
    let mut conflicts = Vec::new();

    // 1. Status (with capability-safe preservation when remote lacks local status)
    let local_status_unsupported = !caps.supported_statuses.contains(&loc.status);
    let expected_remote_status = if local_status_unsupported {
        match policy.unsupported_status_strategy {
            UnsupportedStatusStrategy::SkipStatusPush => base.map(|b| b.status),
            UnsupportedStatusStrategy::MapToFallback => {
                policy.status_fallback_map.get(&loc.status).copied()
            }
        }
    } else {
        Some(loc.status)
    };

    let status_local_changed = base.is_none_or(|b| b.status != loc.status);
    let status_remote_changed = if local_status_unsupported {
        // Ignore degraded echo of our own unsupported status.
        expected_remote_status != Some(rem.status) && base.is_none_or(|b| b.status != rem.status)
    } else {
        base.is_none_or(|b| b.status != rem.status)
    };

    if loc.status != rem.status && !(local_status_unsupported && !status_remote_changed) {
        if !status_local_changed && status_remote_changed {
            merged.status = rem.status;
        } else if status_local_changed && !status_remote_changed {
            merged.status = loc.status;
        } else if status_local_changed && status_remote_changed {
            match policy.conflict_policy {
                ConflictPolicy::PreferLocal => merged.status = loc.status,
                ConflictPolicy::PreferRemote => merged.status = rem.status,
                ConflictPolicy::ManualReview => {
                    conflicts.push(SyncConflictRecord {
                        field_name: "status".into(),
                        local_value: loc.status.as_str().into(),
                        remote_value: rem.status.as_str().into(),
                    });
                }
                ConflictPolicy::NonRegressiveMerge => {
                    let contradictory = matches!(
                        (loc.status, rem.status),
                        (WatchStatus::Completed, WatchStatus::Dropped)
                            | (WatchStatus::Dropped, WatchStatus::Completed)
                    );
                    if contradictory {
                        conflicts.push(SyncConflictRecord {
                            field_name: "status".into(),
                            local_value: loc.status.as_str().into(),
                            remote_value: rem.status.as_str().into(),
                        });
                    } else if local_status_unsupported
                        && matches!(loc.status, WatchStatus::Paused | WatchStatus::Rewatching)
                        && rem.status == WatchStatus::Watching
                    {
                        merged.status = loc.status;
                    } else if rem.status.progression_rank() > loc.status.progression_rank() {
                        merged.status = rem.status;
                    }
                }
            }
        }
    }

    // 2. Progress count
    let prog_loc_chg = base.is_none_or(|b| b.progress_count != loc.progress_count);
    let prog_rem_chg = base.is_none_or(|b| b.progress_count != rem.progress_count);
    if loc.progress_count != rem.progress_count {
        if !prog_loc_chg && prog_rem_chg {
            merged.progress_count = rem.progress_count;
        } else if prog_loc_chg && prog_rem_chg {
            match policy.conflict_policy {
                ConflictPolicy::PreferLocal => {}
                ConflictPolicy::PreferRemote => merged.progress_count = rem.progress_count,
                ConflictPolicy::NonRegressiveMerge => {
                    merged.progress_count = loc.progress_count.max(rem.progress_count);
                }
                ConflictPolicy::ManualReview => {
                    conflicts.push(SyncConflictRecord {
                        field_name: "progress_count".into(),
                        local_value: loc.progress_count.to_string(),
                        remote_value: rem.progress_count.to_string(),
                    });
                }
            }
        }
    }

    // 3. Rewatch count (only reconcile if remote supports it)
    if caps.supports_rewatch_count && loc.rewatch_count != rem.rewatch_count {
        let r_loc = base.is_none_or(|b| b.rewatch_count != loc.rewatch_count);
        let r_rem = base.is_none_or(|b| b.rewatch_count != rem.rewatch_count);
        if !r_loc && r_rem {
            merged.rewatch_count = rem.rewatch_count;
        } else if r_loc && r_rem {
            match policy.conflict_policy {
                ConflictPolicy::PreferLocal => {}
                ConflictPolicy::PreferRemote => merged.rewatch_count = rem.rewatch_count,
                ConflictPolicy::NonRegressiveMerge => {
                    merged.rewatch_count = loc.rewatch_count.max(rem.rewatch_count);
                }
                ConflictPolicy::ManualReview => {
                    conflicts.push(SyncConflictRecord {
                        field_name: "rewatch_count".into(),
                        local_value: loc.rewatch_count.to_string(),
                        remote_value: rem.rewatch_count.to_string(),
                    });
                }
            }
        }
    }

    // 4. Score (only reconcile if remote supports scoring)
    if caps.score_max > 0 && loc.score_normalized != rem.score_normalized {
        let s_loc = base.is_none_or(|b| b.score_normalized != loc.score_normalized);
        let s_rem = base.is_none_or(|b| b.score_normalized != rem.score_normalized);
        if !s_loc && s_rem {
            merged.score_normalized = rem.score_normalized;
        } else if s_loc && s_rem {
            match policy.conflict_policy {
                ConflictPolicy::PreferLocal => {}
                ConflictPolicy::PreferRemote => merged.score_normalized = rem.score_normalized,
                ConflictPolicy::NonRegressiveMerge => {
                    match (loc.score_normalized, rem.score_normalized) {
                        (None, Some(s)) => merged.score_normalized = Some(s),
                        (Some(_), None) => {}
                        (Some(ls), Some(rs)) if ls != rs => {
                            conflicts.push(SyncConflictRecord {
                                field_name: "score_normalized".into(),
                                local_value: ls.to_string(),
                                remote_value: rs.to_string(),
                            });
                        }
                        _ => {}
                    }
                }
                ConflictPolicy::ManualReview => {
                    conflicts.push(SyncConflictRecord {
                        field_name: "score_normalized".into(),
                        local_value: score_label(loc.score_normalized),
                        remote_value: score_label(rem.score_normalized),
                    });
                }
            }
        }
    }

    // 5. Custom lists (union under NonRegressiveMerge when supported)
    if caps.supports_custom_lists && loc.custom_lists != rem.custom_lists {
        let c_loc = base.is_none_or(|b| b.custom_lists != loc.custom_lists);
        let c_rem = base.is_none_or(|b| b.custom_lists != rem.custom_lists);
        if !c_loc && c_rem {
            merged.custom_lists = rem.custom_lists.clone();
        } else if c_loc && c_rem {
            match policy.conflict_policy {
                ConflictPolicy::PreferLocal => {}
                ConflictPolicy::PreferRemote => merged.custom_lists = rem.custom_lists.clone(),
                ConflictPolicy::NonRegressiveMerge => {
                    let set: BTreeSet<String> = loc
                        .custom_lists
                        .iter()
                        .chain(rem.custom_lists.iter())
                        .cloned()
                        .collect();
                    merged.custom_lists = set.into_iter().collect();
                }
                ConflictPolicy::ManualReview => {
                    conflicts.push(SyncConflictRecord {
                        field_name: "custom_lists".into(),
                        local_value: serde_json::Value::from(loc.custom_lists.clone()).to_string(),
                        remote_value: serde_json::Value::from(rem.custom_lists.clone()).to_string(),
                    });
                }
            }
        }
    }

    if caps.supports_notes && loc.notes != rem.notes && base.is_none_or(|b| b.notes != rem.notes) {
        if base.is_some_and(|b| b.notes == loc.notes)
            || policy.conflict_policy == ConflictPolicy::PreferRemote
        {
            merged.notes = rem.notes.clone();
        } else if policy.conflict_policy != ConflictPolicy::PreferLocal {
            conflicts.push(SyncConflictRecord {
                field_name: "notes".into(),
                local_value: loc.notes.clone(),
                remote_value: rem.notes.clone(),
            });
        }
    }
    if caps.supports_private_flag
        && loc.is_private != rem.is_private
        && base.is_none_or(|b| b.is_private != rem.is_private)
    {
        if base.is_some_and(|b| b.is_private == loc.is_private)
            || policy.conflict_policy == ConflictPolicy::PreferRemote
        {
            merged.is_private = rem.is_private;
        } else if policy.conflict_policy == ConflictPolicy::ManualReview {
            conflicts.push(SyncConflictRecord {
                field_name: "is_private".into(),
                local_value: loc.is_private.to_string(),
                remote_value: rem.is_private.to_string(),
            });
        } else if policy.conflict_policy == ConflictPolicy::NonRegressiveMerge {
            merged.is_private |= rem.is_private;
        }
    }
    let should_update_local = !entry_semantically_eq(&merged, loc);

    if should_update_local {
        merged.updated_at = now;
    }

    let remote_push = if conflicts.is_empty()
        && policy.role == SyncRole::Bidirectional
        && caps.supports_push
        && !remote_matches_projected(&merged, rem, caps, policy)
    {
        let payload = prepare_remote_push(&merged, caps, policy);
        // Avoid pushing an empty no-op when only an unsupported skipped status differed.
        let non_status_diff = merged.progress_count != rem.progress_count
            || (caps.supports_rewatch_count && merged.rewatch_count != rem.rewatch_count)
            || (caps.score_max > 0 && merged.score_normalized != rem.score_normalized)
            || (caps.supports_notes && merged.notes != rem.notes)
            || (caps.supports_private_flag && merged.is_private != rem.is_private)
            || (caps.supports_custom_lists && merged.custom_lists != rem.custom_lists);
        if payload.status.is_some() || non_status_diff {
            Some(payload)
        } else {
            None
        }
    } else {
        None
    };

    let new_snapshot = merged.clone();
    ReconcileOutcome {
        merged_local: merged,
        should_update_local,
        should_delete_local: false,
        should_delete_remote: false,
        remote_push,
        conflicts,
        new_snapshot,
    }
}

fn remote_matches_projected(
    local: &LibraryEntryState,
    remote: &LibraryEntryState,
    caps: &TrackerCapabilities,
    policy: &SyncReconcilePolicy,
) -> bool {
    let projected = prepare_remote_push(local, caps, policy);
    let status_ok = match projected.status {
        Some(expected) => remote.status == expected,
        None => true,
    };
    let progress_ok = remote.progress_count == projected.progress_count;
    let rewatch_ok = projected
        .rewatch_count
        .is_none_or(|expected| remote.rewatch_count == expected);
    let score_ok = caps.score_max == 0 || remote.score_normalized == projected.score_normalized;
    let lists_ok = projected
        .custom_lists
        .as_ref()
        .is_none_or(|expected| &remote.custom_lists == expected);
    let notes_ok = projected
        .notes
        .as_ref()
        .is_none_or(|notes| notes == &remote.notes);
    let privacy_ok = projected.is_private.is_none_or(|v| v == remote.is_private);
    status_ok && progress_ok && rewatch_ok && score_ok && lists_ok && notes_ok && privacy_ok
}

fn score_label(value: Option<u8>) -> String {
    value.map_or_else(|| "unset".into(), |n| n.to_string())
}
