//! Convert between Protobuf and domain records used by Public API services.

mod media;
pub(crate) use media::{
    deterministic_episode_uuid, episode_to_proto, media_to_proto, metadata_contribution,
    proto_episode_to_canonical,
};

use std::collections::BTreeSet;

use suyori_contracts::buffa::{EnumValue, MessageField};
use suyori_contracts::buffa_types::google::protobuf::Timestamp;
use suyori_contracts::suyori::api::v1::{
    LibraryEntry as ProtoLibraryEntry, PlaybackPreferences, PlaybackResumeState,
    Profile as ProtoProfile, StreamSelectionMode, SyncConflict as ProtoSyncConflict,
    TrackerLinkSummary, UserAccount, WatchTogetherRoom as ProtoWatchTogetherRoom,
};
use suyori_contracts::suyori::common::v1::{
    CanonicalRef, EpisodeKind as ProtoEpisodeKind, EpisodeRef, FallbackDecision, FallbackTrace,
    MediaDomain as ProtoMediaDomain, SyncRole as ProtoSyncRole, WatchStatus as ProtoWatchStatus,
};
use suyori_domain::media::{CanonicalMedia, MediaDomain};
use suyori_domain::playback::FallbackTraceRecord;
use suyori_domain::sync::{LibraryEntryState, WatchStatus};
use suyori_domain::watch_together::WatchTogetherRoomState;
use time::OffsetDateTime;
use uuid::Uuid;

use crate::ops::{to_proto_delivery_mode, to_proto_domain};
use crate::registry::chrono_to_proto_ts;
use crate::state::CoreState;
use crate::store::{
    EntryPlaybackProgress, OpenSyncConflict, PlaybackResumeRecord, ProfileRecord, StreamSelection,
};

pub(crate) fn user_to_proto(
    state: &CoreState,
    user_id: Uuid,
    username: &str,
    display_name: &str,
    roles: &BTreeSet<String>,
) -> UserAccount {
    let can_multi = roles.iter().any(|r| {
        state
            .effective_config
            .config
            .identity
            .rbac
            .roles
            .get(r)
            .is_some_and(|cfg| cfg.multi_profile)
    });
    UserAccount {
        user_id: user_id.to_string(),
        username: username.to_owned(),
        display_name: display_name.to_owned(),
        roles: roles.iter().cloned().collect(),
        can_manage_multiple_profiles: can_multi,
        ..Default::default()
    }
}

pub(crate) async fn profile_to_proto(state: &CoreState, rec: &ProfileRecord) -> ProtoProfile {
    let mut tracker_links = Vec::with_capacity(rec.tracker_links.len());
    for link in &rec.tracker_links {
        let cfg_tracker = state
            .effective_config
            .config
            .library_sync
            .trackers
            .iter()
            .find(|t| t.plugin_id == link.plugin_id);
        let sync_role = cfg_tracker
            .map(|t| parse_proto_sync_role(&t.sync_role))
            .unwrap_or(ProtoSyncRole::SYNC_ROLE_BIDIRECTIONAL);
        let domains = cfg_tracker
            .map(|t| {
                t.domains
                    .iter()
                    .filter_map(|d| MediaDomain::parse(d).ok())
                    .map(|d| EnumValue::from(to_proto_domain(d)))
                    .collect()
            })
            .unwrap_or_default();
        let plugin_display_name = state.plugins.display_name(&link.plugin_id).await;

        tracker_links.push(TrackerLinkSummary {
            plugin_id: link.plugin_id.clone(),
            account_handle: link.account_handle.clone(),
            sync_role: EnumValue::from(sync_role),
            domains,
            declaratively_managed: link.declaratively_managed,
            last_synced_at: link
                .last_synced_at
                .map(chrono_to_proto_ts)
                .map(MessageField::some)
                .unwrap_or_default(),
            plugin_display_name,
            ..Default::default()
        });
    }

    ProtoProfile {
        profile_id: rec.profile_id.to_string(),
        user_id: rec.user_id.to_string(),
        name: rec.name.clone(),
        is_default: rec.is_default,
        default_domain: rec
            .default_domain
            .map(|domain| to_proto_domain(domain).into()),
        playback_preferences: MessageField::some(PlaybackPreferences {
            preferred_audio_languages: rec.preferred_audio_languages.clone(),
            preferred_subtitle_languages: rec.preferred_subtitle_languages.clone(),
            auto_skip_intro: rec.auto_skip_intro,
            auto_skip_outro: rec.auto_skip_outro,
            prefer_original_audio: rec.prefer_original_audio,
            stream_selection_mode: Some(
                match rec.stream_selection_mode {
                    StreamSelection::AutoBest => {
                        StreamSelectionMode::STREAM_SELECTION_MODE_AUTO_BEST
                    }
                    StreamSelection::AlwaysChoose => {
                        StreamSelectionMode::STREAM_SELECTION_MODE_ALWAYS_CHOOSE
                    }
                }
                .into(),
            ),
            presence_plugin_id: rec.presence_plugin_id.clone(),
            ..Default::default()
        }),
        tracker_links,
        ..Default::default()
    }
}

pub(crate) fn library_entry_to_proto(
    profile_id: Uuid,
    media: &CanonicalMedia,
    entry: &LibraryEntryState,
) -> ProtoLibraryEntry {
    ProtoLibraryEntry {
        profile_id: profile_id.to_string(),
        media: MessageField::some(CanonicalRef {
            canonical_id: media.canonical_id.to_string(),
            domain: EnumValue::from(to_proto_domain(media.domain)),
            ..Default::default()
        }),
        status: EnumValue::from(watch_status_to_proto(entry.status)),
        progress_count: entry.progress_count,
        watched_episode_ids: Vec::new(),
        rewatch_count: entry.rewatch_count,
        score_normalized: entry.score_normalized.map(u32::from),
        started_at: entry
            .started_at
            .map(chrono_to_proto_ts)
            .map(MessageField::some)
            .unwrap_or_default(),
        completed_at: entry
            .completed_at
            .map(chrono_to_proto_ts)
            .map(MessageField::some)
            .unwrap_or_default(),
        updated_at: MessageField::some(chrono_to_proto_ts(entry.updated_at)),
        notes: entry.notes.clone(),
        is_private: entry.is_private,
        custom_lists: entry.custom_lists.clone(),
        ..Default::default()
    }
}

pub(crate) fn resume_to_proto(rec: &PlaybackResumeRecord) -> PlaybackResumeState {
    PlaybackResumeState {
        canonical_episode_id: rec.canonical_episode_id.map(|id| id.to_string()),
        position_seconds: rec.position_seconds,
        duration_seconds: rec.duration_seconds,
        updated_at: MessageField::some(chrono_to_proto_ts(rec.updated_at)),
        ..Default::default()
    }
}

pub(crate) fn attach_entry_progress(
    entry: &mut ProtoLibraryEntry,
    progress: Option<&EntryPlaybackProgress>,
) {
    let Some(progress) = progress else {
        return;
    };
    entry.watched_episode_ids = progress
        .watched_episode_ids
        .iter()
        .map(Uuid::to_string)
        .collect();
    entry.resume = progress
        .resume
        .as_ref()
        .map(resume_to_proto)
        .map(MessageField::some)
        .unwrap_or_default();
}

pub(crate) fn conflict_to_proto(
    c: &OpenSyncConflict,
    domain: MediaDomain,
    plugin_display_name: String,
) -> ProtoSyncConflict {
    ProtoSyncConflict {
        conflict_id: c.conflict_id.to_string(),
        profile_id: c.profile_id.to_string(),
        media: MessageField::some(CanonicalRef {
            canonical_id: c.canonical_media_id.to_string(),
            domain: EnumValue::from(to_proto_domain(domain)),
            ..Default::default()
        }),
        plugin_id: c.plugin_id.clone(),
        field_name: c.field_name.clone(),
        local_value: c.local_value.clone(),
        remote_value: c.remote_value.clone(),
        detected_at: MessageField::some(chrono_to_proto_ts(c.detected_at)),
        plugin_display_name,
        ..Default::default()
    }
}

pub(crate) fn trace_to_proto(t: &FallbackTraceRecord) -> FallbackTrace {
    FallbackTrace {
        trace_id: t.trace_id.to_string(),
        selected_mode: EnumValue::from(to_proto_delivery_mode(t.selected_mode)),
        selected_source_plugin_id: t.selected_source_plugin_id.clone(),
        transform_worker_plugin_id: t.transform_worker_plugin_id.clone(),
        decisions: t
            .decisions
            .iter()
            .map(|d| FallbackDecision {
                step: d.step.clone(),
                candidate_id: d.candidate_id.clone(),
                outcome: d.outcome.clone(),
                reason: d.reason.clone(),
                ..Default::default()
            })
            .collect(),
        evaluated_at: MessageField::some(chrono_to_proto_ts(t.evaluated_at)),
        ..Default::default()
    }
}

pub(crate) fn room_to_proto(
    room: &WatchTogetherRoomState,
    domain: MediaDomain,
) -> ProtoWatchTogetherRoom {
    ProtoWatchTogetherRoom {
        room_id: room.room_id.to_string(),
        host_profile_id: room.host_profile_id.to_string(),
        media: MessageField::some(CanonicalRef {
            canonical_id: room.canonical_media_id.to_string(),
            domain: EnumValue::from(to_proto_domain(domain)),
            ..Default::default()
        }),
        episode: room
            .canonical_episode_id
            .map(|ep_id| {
                MessageField::some(EpisodeRef {
                    canonical_episode_id: ep_id.to_string(),
                    canonical_media_id: room.canonical_media_id.to_string(),
                    kind: EnumValue::from(ProtoEpisodeKind::EPISODE_KIND_REGULAR),
                    ..Default::default()
                })
            })
            .unwrap_or_default(),
        playing: room.playing,
        position_seconds: room.position_seconds,
        playback_rate: room.playback_rate,
        revision: room.revision,
        state_timestamp: MessageField::some(chrono_to_proto_ts(room.state_timestamp)),
        participant_profile_ids: room.participants.iter().map(Uuid::to_string).collect(),
        ..Default::default()
    }
}

pub(crate) fn proto_ts_to_offset(ts: &Timestamp) -> Option<OffsetDateTime> {
    OffsetDateTime::from_unix_timestamp(ts.seconds)
        .ok()?
        .replace_nanosecond(ts.nanos.try_into().ok()?)
        .ok()
}

pub(crate) fn proto_domain_to_domain(d: EnumValue<ProtoMediaDomain>) -> Option<MediaDomain> {
    match d.as_known()? {
        ProtoMediaDomain::MEDIA_DOMAIN_ANIME => Some(MediaDomain::Anime),
        ProtoMediaDomain::MEDIA_DOMAIN_SHOW => Some(MediaDomain::Show),
        ProtoMediaDomain::MEDIA_DOMAIN_MOVIE => Some(MediaDomain::Movie),
        ProtoMediaDomain::MEDIA_DOMAIN_UNSPECIFIED => None,
    }
}

pub(crate) fn watch_status_to_proto(status: WatchStatus) -> ProtoWatchStatus {
    match status {
        WatchStatus::Watching => ProtoWatchStatus::WATCH_STATUS_WATCHING,
        WatchStatus::Rewatching => ProtoWatchStatus::WATCH_STATUS_REWATCHING,
        WatchStatus::Paused => ProtoWatchStatus::WATCH_STATUS_PAUSED,
        WatchStatus::Completed => ProtoWatchStatus::WATCH_STATUS_COMPLETED,
        WatchStatus::PlanToWatch => ProtoWatchStatus::WATCH_STATUS_PLAN_TO_WATCH,
        WatchStatus::Dropped => ProtoWatchStatus::WATCH_STATUS_DROPPED,
    }
}

pub(crate) fn proto_watch_status_to_domain(
    status: EnumValue<ProtoWatchStatus>,
) -> Option<WatchStatus> {
    match status.as_known()? {
        ProtoWatchStatus::WATCH_STATUS_WATCHING => Some(WatchStatus::Watching),
        ProtoWatchStatus::WATCH_STATUS_REWATCHING => Some(WatchStatus::Rewatching),
        ProtoWatchStatus::WATCH_STATUS_PAUSED => Some(WatchStatus::Paused),
        ProtoWatchStatus::WATCH_STATUS_COMPLETED => Some(WatchStatus::Completed),
        ProtoWatchStatus::WATCH_STATUS_PLAN_TO_WATCH => Some(WatchStatus::PlanToWatch),
        ProtoWatchStatus::WATCH_STATUS_DROPPED => Some(WatchStatus::Dropped),
        ProtoWatchStatus::WATCH_STATUS_UNSPECIFIED => None,
    }
}

fn parse_proto_sync_role(raw: &str) -> ProtoSyncRole {
    match raw {
        "push_only" => ProtoSyncRole::SYNC_ROLE_PUSH_ONLY,
        "pull_only" => ProtoSyncRole::SYNC_ROLE_PULL_ONLY,
        _ => ProtoSyncRole::SYNC_ROLE_BIDIRECTIONAL,
    }
}
