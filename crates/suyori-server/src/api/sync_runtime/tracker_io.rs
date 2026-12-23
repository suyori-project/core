//! Tracker reconciliation policy and protocol payload helpers.

use std::collections::BTreeMap;

use suyori_config::TrackerSyncConfig;
use suyori_contracts::buffa::{EnumValue, MessageField};
use suyori_contracts::suyori::common::v1::ExternalId;
use suyori_contracts::suyori::plugin::v1::{LibraryCapabilities, RemoteLibraryEntry};
use suyori_domain::media::CanonicalMedia;
use suyori_domain::sync::{
    ConflictPolicy, LibraryEntryState, SyncReconcilePolicy, SyncRole, TrackerCapabilities,
    UnsupportedStatusStrategy, WatchStatus, scale_score_from_normalized, scale_score_to_normalized,
};
use time::OffsetDateTime;

use crate::ops::to_proto_domain;
use crate::registry::chrono_to_proto_ts;

use super::super::conversions::{
    proto_domain_to_domain, proto_ts_to_offset, proto_watch_status_to_domain, watch_status_to_proto,
};
pub(super) fn find_provider_external_id(
    media: Option<&CanonicalMedia>,
    plugin_id: &str,
) -> Option<ExternalId> {
    let media = media?;
    let expected_provider = plugin_id.strip_prefix("library_").unwrap_or(plugin_id);
    // Prefer the tracker's native ID, then only documented alternatives.
    // Keep the source namespace intact. The plugin resolves its own aliases.
    let aliases: &[&str] = match expected_provider {
        "mal" => &["mal_id", "myanimelist"],
        "simkl" => &[
            "simkl_id",
            "mal",
            "anilist",
            "anidb",
            "imdb",
            "tmdb",
            "tvdb",
            "themoviedb",
            "thetvdb",
            "myanimelist",
        ],
        "trakt" => &[
            "trakt_id",
            "imdb",
            "tmdb",
            "tvdb",
            "trakt_slug",
            "slug",
            "themoviedb",
            "thetvdb",
        ],
        _ => &[],
    };
    let link = std::iter::once(expected_provider)
        .chain(aliases.iter().copied())
        .find_map(|name| {
            media.external_ids.iter().find(|e| {
                e.domain == media.domain
                    && e.provider.eq_ignore_ascii_case(name)
                    && !e.value.trim().is_empty()
            })
        })?;
    Some(ExternalId {
        provider: link.provider.clone(),
        domain: EnumValue::from(to_proto_domain(link.domain)),
        value: link.value.clone(),
        confidence: link.confidence,
        ..Default::default()
    })
}

pub(super) fn validate_entry(rem: &RemoteLibraryEntry) -> Result<(), String> {
    if rem.status.as_known().is_none()
        || rem
            .score_normalized
            .is_some_and(|v| v > 100 || rem.clear_score && v != 0)
        || (rem.clear_notes && !rem.notes.is_empty())
        || (rem.clear_custom_lists && !rem.custom_lists.is_empty())
        || (rem.clear_started_at && rem.started_at.is_set())
        || (rem.clear_completed_at && rem.completed_at.is_set())
        || (proto_watch_status_to_domain(rem.status).is_none()
            && rem.score_normalized.is_none()
            && !rem.clear_score)
    {
        return Err("invalid tracker fields".into());
    }
    Ok(())
}

/// A missing field is unknown. Only the matching explicit clear flag
/// authorizes a deletion. Rating-only records never create watch history.
pub(super) fn remote_entry_to_state(
    rem: &RemoteLibraryEntry,
    previous: Option<&LibraryEntryState>,
    caps: &TrackerCapabilities,
    now: OffsetDateTime,
) -> Option<LibraryEntryState> {
    let score = if rem.clear_score {
        None
    } else if let Some(reported) = rem.score_normalized {
        // Do not discard local precision on a 10-point provider's round trip.
        let echo = previous.and_then(|p| p.score_normalized).filter(|prior| {
            scale_score_from_normalized(*prior, caps.score_max, caps.score_step)
                .and_then(|raw| scale_score_to_normalized(raw, caps.score_max))
                .map(u32::from)
                == Some(reported)
        });
        echo.or_else(|| u8::try_from(reported).ok())
    } else {
        previous.and_then(|p| p.score_normalized)
    };
    let updated_at = rem
        .updated_at
        .as_option()
        .and_then(proto_ts_to_offset)
        .unwrap_or(now);
    let Some(status) = proto_watch_status_to_domain(rem.status) else {
        let mut entry = previous?.clone();
        entry.score_normalized = score;
        entry.updated_at = updated_at;
        return Some(entry);
    };
    Some(LibraryEntryState {
        status,
        progress_count: rem.progress_count,
        rewatch_count: if caps.supports_rewatch_count {
            rem.rewatch_count
        } else {
            previous.map_or(0, |p| p.rewatch_count)
        },
        score_normalized: score,
        started_at: if rem.clear_started_at {
            None
        } else {
            rem.started_at
                .as_option()
                .and_then(proto_ts_to_offset)
                .or_else(|| previous.and_then(|p| p.started_at))
        },
        completed_at: if rem.clear_completed_at {
            None
        } else {
            rem.completed_at
                .as_option()
                .and_then(proto_ts_to_offset)
                .or_else(|| previous.and_then(|p| p.completed_at))
        },
        notes: if !rem.notes.is_empty() || rem.clear_notes {
            rem.notes.clone()
        } else {
            previous.map(|p| p.notes.clone()).unwrap_or_default()
        },
        is_private: if caps.supports_private_flag {
            rem.is_private
        } else {
            previous.is_some_and(|p| p.is_private)
        },
        custom_lists: if !rem.custom_lists.is_empty() || rem.clear_custom_lists {
            rem.custom_lists.clone()
        } else {
            previous.map(|p| p.custom_lists.clone()).unwrap_or_default()
        },
        updated_at,
    })
}

pub(super) fn build_remote_entry_payload(
    external_id: ExternalId,
    state: &LibraryEntryState,
    remote_entry_id: &str,
) -> RemoteLibraryEntry {
    RemoteLibraryEntry {
        external_id: MessageField::some(external_id),
        status: EnumValue::from(watch_status_to_proto(state.status)),
        progress_count: state.progress_count,
        rewatch_count: state.rewatch_count,
        score_normalized: state.score_normalized.map(u32::from),
        started_at: state
            .started_at
            .map(chrono_to_proto_ts)
            .map(MessageField::some)
            .unwrap_or_default(),
        completed_at: state
            .completed_at
            .map(chrono_to_proto_ts)
            .map(MessageField::some)
            .unwrap_or_default(),
        updated_at: MessageField::some(chrono_to_proto_ts(state.updated_at)),
        notes: state.notes.clone(),
        is_private: state.is_private,
        custom_lists: state.custom_lists.clone(),
        remote_entry_id: remote_entry_id.to_owned(),
        ..Default::default()
    }
}

pub(super) fn build_reconcile_policy(cfg: Option<&TrackerSyncConfig>) -> SyncReconcilePolicy {
    let role = match cfg.map(|c| c.sync_role.as_str()) {
        Some("push_only") => SyncRole::PushOnly,
        Some("pull_only") => SyncRole::PullOnly,
        _ => SyncRole::Bidirectional,
    };
    let conflict_policy = match cfg.map(|c| c.conflict_policy.as_str()) {
        Some("prefer_local") => ConflictPolicy::PreferLocal,
        Some("prefer_remote") => ConflictPolicy::PreferRemote,
        Some("manual_review") => ConflictPolicy::ManualReview,
        _ => ConflictPolicy::NonRegressiveMerge,
    };
    let unsupported_status_strategy = match cfg.map(|c| c.unsupported_status_strategy.as_str()) {
        Some("map_to_fallback") => UnsupportedStatusStrategy::MapToFallback,
        _ => UnsupportedStatusStrategy::SkipStatusPush,
    };
    let mut status_fallback_map = BTreeMap::new();
    if let Some(c) = cfg {
        for (k, v) in &c.status_fallback_map {
            if let (Some(from), Some(to)) = (WatchStatus::parse(k), WatchStatus::parse(v)) {
                status_fallback_map.insert(from, to);
            }
        }
    }
    SyncReconcilePolicy {
        role,
        conflict_policy,
        unsupported_status_strategy,
        status_fallback_map,
    }
}

pub(super) fn tracker_capabilities(caps_proto: &LibraryCapabilities) -> TrackerCapabilities {
    TrackerCapabilities {
        supported_domains: caps_proto
            .supported_domains
            .iter()
            .filter_map(|d| proto_domain_to_domain(*d))
            .collect(),
        supported_statuses: caps_proto
            .supported_statuses
            .iter()
            .filter_map(|s| proto_watch_status_to_domain(*s))
            .collect(),
        supports_pull: caps_proto.supports_pull,
        supports_push: caps_proto.supports_push,
        supports_rewatch_count: caps_proto.supports_rewatch_count,
        supports_notes: caps_proto.supports_notes,
        supports_custom_lists: caps_proto.supports_custom_lists,
        supports_private_flag: caps_proto.supports_private_flag,
        score_max: caps_proto.score_max,
        score_step: caps_proto.score_step,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use suyori_contracts::suyori::common::v1::WatchStatus as ProtoWatchStatus;

    #[test]
    fn remote_clear_date_flags_clear_started_and_completed_at() {
        let now = OffsetDateTime::now_utc();
        let prev = LibraryEntryState {
            status: WatchStatus::Completed,
            progress_count: 12,
            rewatch_count: 0,
            score_normalized: Some(90),
            started_at: Some(now),
            completed_at: Some(now),
            notes: "great".into(),
            is_private: false,
            custom_lists: vec!["fav".into()],
            updated_at: now,
        };
        let caps = TrackerCapabilities {
            supported_domains: std::collections::BTreeSet::new(),
            supported_statuses: std::collections::BTreeSet::new(),
            supports_pull: true,
            supports_push: true,
            supports_rewatch_count: true,
            supports_notes: true,
            supports_custom_lists: true,
            supports_private_flag: true,
            score_max: 100,
            score_step: 1.0,
        };

        // Omitting timestamps without clear flags preserves prior local dates.
        let preserve = RemoteLibraryEntry {
            status: ProtoWatchStatus::WATCH_STATUS_COMPLETED.into(),
            progress_count: 12,
            ..Default::default()
        };
        assert!(validate_entry(&preserve).is_ok());
        let kept = remote_entry_to_state(&preserve, Some(&prev), &caps, now).unwrap();
        assert_eq!(kept.started_at, Some(now));
        assert_eq!(kept.completed_at, Some(now));

        // Explicit clear flags clear started_at and completed_at.
        let clear = RemoteLibraryEntry {
            status: ProtoWatchStatus::WATCH_STATUS_WATCHING.into(),
            progress_count: 6,
            clear_started_at: true,
            clear_completed_at: true,
            ..Default::default()
        };
        assert!(validate_entry(&clear).is_ok());
        let cleared = remote_entry_to_state(&clear, Some(&prev), &caps, now).unwrap();
        assert_eq!(cleared.started_at, None);
        assert_eq!(cleared.completed_at, None);

        // Contradictory clear flag + timestamp is rejected.
        let bad = RemoteLibraryEntry {
            status: ProtoWatchStatus::WATCH_STATUS_WATCHING.into(),
            started_at: MessageField::some(chrono_to_proto_ts(now)),
            clear_started_at: true,
            ..Default::default()
        };
        assert!(validate_entry(&bad).is_err());
    }
}
