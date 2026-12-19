//! Three-way diffing library sync engine with capability-safe degradation and
//! lossless score normalization (ADR-0005).

mod merge;
use merge::reconcile_both;

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

use crate::media::MediaDomain;

/// Rich native canonical watch status stored per profile.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WatchStatus {
    /// Actively watching.
    Watching,
    /// Rewatching a previously completed work.
    Rewatching,
    /// Temporarily paused / on hold.
    Paused,
    /// Finished watching.
    Completed,
    /// Planned to watch later.
    PlanToWatch,
    /// Abandoned.
    Dropped,
}

impl WatchStatus {
    /// Stable wire/SQL representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Watching => "watching",
            Self::Rewatching => "rewatching",
            Self::Paused => "paused",
            Self::Completed => "completed",
            Self::PlanToWatch => "plan_to_watch",
            Self::Dropped => "dropped",
        }
    }

    /// Parse from canonical lowercase string.
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "watching" => Some(Self::Watching),
            "rewatching" => Some(Self::Rewatching),
            "paused" => Some(Self::Paused),
            "completed" => Some(Self::Completed),
            "plan_to_watch" => Some(Self::PlanToWatch),
            "dropped" => Some(Self::Dropped),
            _ => None,
        }
    }

    /// Progression rank used for non-regressive merge tie-breaking.
    const fn progression_rank(self) -> u8 {
        match self {
            Self::PlanToWatch => 0,
            Self::Watching => 1,
            Self::Paused => 2,
            Self::Completed => 3,
            Self::Rewatching => 4,
            Self::Dropped => 1,
        }
    }
}

/// Directionality role configured per tracker binding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SyncRole {
    /// Pull remote deltas and push local changes.
    Bidirectional,
    /// Push local changes outward; never let remote overwrite canonical state.
    PushOnly,
    /// Pull remote changes inward; never push local state outward.
    PullOnly,
}

/// Conflict resolution strategy when both local and remote changed since last snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConflictPolicy {
    /// Merge non-regressively (higher progress/rewatch count, preserve richer native statuses).
    NonRegressiveMerge,
    /// Always keep Suyori's canonical local value.
    PreferLocal,
    /// Always adopt the remote tracker's value.
    PreferRemote,
    /// Keep local value intact and emit explicit conflict records for manual resolution.
    ManualReview,
}

/// Degradation strategy when a tracker does not support a native Suyori status (e.g., `Paused`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UnsupportedStatusStrategy {
    /// Omit unsupported status from outbound pushes while preserving it locally.
    SkipStatusPush,
    /// Map unsupported status to a declared fallback status on outbound push only.
    MapToFallback,
}

/// Declared capabilities of a `library` tracker plugin.
#[derive(Debug, Clone, PartialEq)]
pub struct TrackerCapabilities {
    /// Supported media domains.
    pub supported_domains: BTreeSet<MediaDomain>,
    /// Supported watch statuses.
    pub supported_statuses: BTreeSet<WatchStatus>,
    /// Whether remote pulls are supported.
    pub supports_pull: bool,
    /// Whether remote pushes are supported.
    pub supports_push: bool,
    /// Whether remote supports rewatch counts.
    pub supports_rewatch_count: bool,
    /// Whether remote supports free-form notes.
    pub supports_notes: bool,
    /// Whether remote supports custom lists.
    pub supports_custom_lists: bool,
    /// Whether remote supports private entries.
    pub supports_private_flag: bool,
    /// Maximum remote score scale (e.g. `10`, `100`, `5`; `0` if scoring unsupported).
    pub score_max: u32,
    /// Minimum remote score increment (e.g. `1.0`, `0.5`).
    pub score_step: f32,
}

/// Canonical library entry state compared during 3-way reconciliation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LibraryEntryState {
    /// Watch status.
    pub status: WatchStatus,
    /// Watched episode count.
    pub progress_count: u32,
    /// Completed rewatch count.
    pub rewatch_count: u32,
    /// Normalized score (`0..=100`).
    pub score_normalized: Option<u8>,
    /// Optional start timestamp.
    pub started_at: Option<OffsetDateTime>,
    /// Optional completion timestamp.
    pub completed_at: Option<OffsetDateTime>,
    /// Free-form personal notes.
    pub notes: String,
    /// Private flag.
    pub is_private: bool,
    /// Custom list memberships.
    pub custom_lists: Vec<String>,
    /// Last modification timestamp.
    pub updated_at: OffsetDateTime,
}

/// Outbound push payload adapted to the target tracker's capabilities.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemotePushPayload {
    /// Status to send (`None` when `SkipStatusPush` suppresses an unsupported status).
    pub status: Option<WatchStatus>,
    /// Watched episode count.
    pub progress_count: u32,
    /// Optional rewatch count (omitted if tracker does not support rewatches).
    pub rewatch_count: Option<u32>,
    /// Optional normalized score (omitted if tracker `score_max == 0`).
    pub score_normalized: Option<u8>,
    /// Optional notes.
    pub notes: Option<String>,
    /// Optional private flag.
    pub is_private: Option<bool>,
    /// Optional custom lists.
    pub custom_lists: Option<Vec<String>>,
}

/// Explicit conflict record raised when divergent local/remote changes cannot auto-resolve cleanly.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncConflictRecord {
    /// Conflicting field name.
    pub field_name: String,
    /// Stringified local value.
    pub local_value: String,
    /// Stringified remote value.
    pub remote_value: String,
}

/// Result of running 3-way reconciliation for a single `(profile, media, tracker)` tuple.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconcileOutcome {
    /// Authoritative canonical local state after reconciliation.
    pub merged_local: LibraryEntryState,
    /// True if canonical PostgreSQL state needs to be written/updated.
    pub should_update_local: bool,
    /// True if the entry was deleted remotely since `base_snapshot` and should be deleted locally.
    pub should_delete_local: bool,
    /// True if the entry was deleted locally since `base_snapshot` and should be deleted remotely.
    pub should_delete_remote: bool,
    /// Outbound payload to enqueue on `OutboxQueue`, if a remote push is warranted.
    pub remote_push: Option<RemotePushPayload>,
    /// Any unresolved conflicts to persist in `sync_conflicts`.
    pub conflicts: Vec<SyncConflictRecord>,
    /// Updated baseline snapshot to persist once local/remote state converges.
    pub new_snapshot: LibraryEntryState,
}

/// Policy bundle controlling 3-way reconciliation for one tracker binding.
#[derive(Debug, Clone)]
pub struct SyncReconcilePolicy {
    /// Sync directionality.
    pub role: SyncRole,
    /// Conflict resolution strategy.
    pub conflict_policy: ConflictPolicy,
    /// Unsupported status degradation strategy.
    pub unsupported_status_strategy: UnsupportedStatusStrategy,
    /// Optional fallback map for `UnsupportedStatusStrategy::MapToFallback`.
    pub status_fallback_map: BTreeMap<WatchStatus, WatchStatus>,
}

/// Convert a provider-native score (e.g. 7.5/10 or 85/100) into Suyori's `0..=100` scale.
pub fn scale_score_to_normalized(raw_score: f32, score_max: u32) -> Option<u8> {
    if score_max == 0 || !raw_score.is_finite() || raw_score < 0.0 {
        return None;
    }
    let ratio = (raw_score / score_max as f32).clamp(0.0, 1.0);
    Some((ratio * 100.0).round() as u8)
}

/// Convert Suyori's `0..=100` normalized score into a provider's `(score_max, score_step)` scale.
pub fn scale_score_from_normalized(normalized: u8, score_max: u32, score_step: f32) -> Option<f32> {
    if score_max == 0 {
        return None;
    }
    let clamped = f32::from(normalized.min(100));
    let raw = (clamped / 100.0) * score_max as f32;
    let step = if score_step.is_finite() && score_step > 0.0 {
        score_step
    } else {
        1.0
    };
    let quantized = (raw / step).round() * step;
    Some(quantized.clamp(0.0, score_max as f32))
}

/// Build an outbound push payload while enforcing capability-safe degradation.
pub fn prepare_remote_push(
    state: &LibraryEntryState,
    caps: &TrackerCapabilities,
    policy: &SyncReconcilePolicy,
) -> RemotePushPayload {
    let status = if caps.supported_statuses.contains(&state.status) {
        Some(state.status)
    } else {
        match policy.unsupported_status_strategy {
            UnsupportedStatusStrategy::SkipStatusPush => None,
            UnsupportedStatusStrategy::MapToFallback => policy
                .status_fallback_map
                .get(&state.status)
                .copied()
                .filter(|mapped| caps.supported_statuses.contains(mapped)),
        }
    };

    RemotePushPayload {
        status,
        progress_count: state.progress_count,
        rewatch_count: caps.supports_rewatch_count.then_some(state.rewatch_count),
        score_normalized: if caps.score_max > 0 {
            state.score_normalized
        } else {
            None
        },
        notes: caps.supports_notes.then(|| state.notes.clone()),
        is_private: caps.supports_private_flag.then_some(state.is_private),
        custom_lists: caps
            .supports_custom_lists
            .then(|| state.custom_lists.clone()),
    }
}

/// True 3-way reconciliation comparing `local`, `remote`, and per-tracker `base_snapshot`.
///
/// Guarantees:
/// - `PushOnly` never mutates `local` from `remote`.
/// - `PullOnly` never schedules an outbound push.
/// - Unsupported remote statuses (e.g. a tracker lacking `Paused` or `Rewatching`) never
///   clobber Suyori's richer local canonical status when pulled back.
/// - `NonRegressiveMerge` keeps monotonic progress/rewatches and raises explicit conflicts
///   on genuinely contradictory state changes (e.g., `Completed` vs `Dropped`, conflicting scores).
pub fn reconcile_entry(
    local: Option<&LibraryEntryState>,
    remote: Option<&LibraryEntryState>,
    base_snapshot: Option<&LibraryEntryState>,
    caps: &TrackerCapabilities,
    policy: &SyncReconcilePolicy,
    now: OffsetDateTime,
) -> Option<ReconcileOutcome> {
    match (local, remote) {
        (None, None) => None,
        (Some(loc), None) => {
            if let Some(base) = base_snapshot
                && policy.role != SyncRole::PushOnly
                && caps.supports_pull
            {
                let local_unchanged = entry_semantically_eq(loc, base);
                if local_unchanged || policy.conflict_policy == ConflictPolicy::PreferRemote {
                    return Some(ReconcileOutcome {
                        merged_local: loc.clone(),
                        should_update_local: false,
                        should_delete_local: true,
                        should_delete_remote: false,
                        remote_push: None,
                        conflicts: Vec::new(),
                        new_snapshot: loc.clone(),
                    });
                }
                if policy.conflict_policy != ConflictPolicy::PreferLocal {
                    return Some(ReconcileOutcome {
                        merged_local: loc.clone(),
                        should_update_local: false,
                        should_delete_local: false,
                        should_delete_remote: false,
                        remote_push: None,
                        conflicts: vec![SyncConflictRecord {
                            field_name: "entry".into(),
                            local_value: "modified".into(),
                            remote_value: "deleted".into(),
                        }],
                        new_snapshot: base.clone(),
                    });
                }
            }
            let push = (policy.role != SyncRole::PullOnly && caps.supports_push)
                .then(|| prepare_remote_push(loc, caps, policy));
            Some(ReconcileOutcome {
                merged_local: loc.clone(),
                should_update_local: false,
                should_delete_local: false,
                should_delete_remote: false,
                remote_push: push,
                conflicts: Vec::new(),
                new_snapshot: loc.clone(),
            })
        }
        (None, Some(rem)) => {
            if let Some(base) = base_snapshot
                && policy.role != SyncRole::PullOnly
            {
                let remote_unchanged = entry_semantically_eq(rem, base);
                if remote_unchanged || policy.conflict_policy == ConflictPolicy::PreferLocal {
                    return Some(ReconcileOutcome {
                        merged_local: rem.clone(),
                        should_update_local: false,
                        should_delete_local: false,
                        should_delete_remote: caps.supports_push,
                        remote_push: None,
                        conflicts: Vec::new(),
                        new_snapshot: rem.clone(),
                    });
                }
            }
            if policy.role == SyncRole::PushOnly || !caps.supports_pull {
                return None;
            }
            let mut adopted = rem.clone();
            adopted.updated_at = now;
            Some(ReconcileOutcome {
                merged_local: adopted.clone(),
                should_update_local: true,
                should_delete_local: false,
                should_delete_remote: false,
                remote_push: None,
                conflicts: Vec::new(),
                new_snapshot: adopted,
            })
        }
        (Some(loc), Some(rem)) => Some(reconcile_both(loc, rem, base_snapshot, caps, policy, now)),
    }
}

/// Compare the tracker-facing state without incidental update timestamps.
pub fn entry_semantically_eq(a: &LibraryEntryState, b: &LibraryEntryState) -> bool {
    a.status == b.status
        && a.progress_count == b.progress_count
        && a.rewatch_count == b.rewatch_count
        && a.score_normalized == b.score_normalized
        && a.notes == b.notes
        && a.is_private == b.is_private
        && a.custom_lists == b.custom_lists
}
