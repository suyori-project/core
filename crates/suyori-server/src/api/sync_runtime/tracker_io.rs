//! Tracker reconciliation policy and protocol payload helpers.

use std::collections::BTreeMap;

use suyori_config::TrackerSyncConfig;
use suyori_contracts::buffa::{EnumValue, MessageField};
use suyori_contracts::suyori::common::v1::ExternalId;
use suyori_contracts::suyori::plugin::v1::{LibraryCapabilities, RemoteLibraryEntry};
use suyori_domain::media::CanonicalMedia;
use suyori_domain::sync::{
    ConflictPolicy, LibraryEntryState, SyncReconcilePolicy, SyncRole, TrackerCapabilities,
    UnsupportedStatusStrategy, WatchStatus,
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
    let link = media.external_ids.iter().find(|e| {
        e.domain == media.domain
            && e.provider.eq_ignore_ascii_case(expected_provider)
            && !e.value.is_empty()
    })?;
    Some(ExternalId {
        provider: link.provider.clone(),
        domain: EnumValue::from(to_proto_domain(link.domain)),
        value: link.value.clone(),
        confidence: link.confidence,
        ..Default::default()
    })
}

pub(super) fn remote_entry_to_state(
    rem: &RemoteLibraryEntry,
    now: OffsetDateTime,
) -> LibraryEntryState {
    LibraryEntryState {
        status: proto_watch_status_to_domain(rem.status).unwrap_or(WatchStatus::PlanToWatch),
        progress_count: rem.progress_count,
        rewatch_count: rem.rewatch_count,
        score_normalized: rem.score_normalized.and_then(|v| u8::try_from(v).ok()),
        started_at: rem.started_at.as_option().and_then(proto_ts_to_offset),
        completed_at: rem.completed_at.as_option().and_then(proto_ts_to_offset),
        notes: rem.notes.clone(),
        is_private: rem.is_private,
        custom_lists: rem.custom_lists.clone(),
        updated_at: rem
            .updated_at
            .as_option()
            .and_then(proto_ts_to_offset)
            .unwrap_or(now),
    }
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
