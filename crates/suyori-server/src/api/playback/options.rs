//! Normalize client playback hints and return the ranked, opaque selection list.
use super::discovery::Candidates;
use super::helpers::{normalize_container, safe_label};
use super::source::hdr_profile;
use super::transform::{canonical_codec, hdr_name};
use crate::ops::to_proto_delivery_mode;
use crate::state::CoreState;
use crate::store::ProfileRecord;
use suyori_contracts::buffa::EnumValue;
use suyori_contracts::connectrpc::{ConnectError, RequestContext};
use suyori_contracts::suyori::api::v1::RankedStreamOption;
use suyori_contracts::suyori::common::v1::ClientCapabilities;
use suyori_contracts::suyori::plugin::v1::AvailabilityState;
use suyori_domain::playback::{
    CandidateAvailabilityState, ClientProfile, PlaybackPolicy, RankedCandidate, effective_policy,
    matching_variant,
};

pub(super) fn policy(
    state: &CoreState,
    ctx: &RequestContext,
    profile: &ProfileRecord,
    capabilities: &ClientCapabilities,
) -> Result<PlaybackPolicy, ConnectError> {
    let config = &state.effective_config.config;
    let user_agent = ctx
        .header(http::header::USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    let variant = matching_variant(
        config,
        &capabilities.platform,
        &capabilities.player_engine,
        user_agent,
    );
    effective_policy(config, profile.profile_id, &profile.roles, variant)
        .map_err(|_| ConnectError::permission_denied("no permitted playback protocols"))
}

pub(super) fn profile(client_proto: &ClientCapabilities) -> ClientProfile {
    ClientProfile {
        direct_containers: client_proto
            .direct_containers
            .iter()
            .map(|c| normalize_container(c))
            .collect(),
        video_codecs: client_proto
            .video_codecs
            .iter()
            .map(|name| canonical_codec(name))
            .collect(),
        audio_codecs: client_proto
            .audio_codecs
            .iter()
            .map(|name| canonical_codec(name))
            .collect(),
        subtitle_formats: client_proto.subtitle_formats.clone(),
        hdr_profiles: if client_proto.hdr_profiles.is_empty() {
            vec!["sdr".into()]
        } else {
            client_proto
                .hdr_profiles
                .iter()
                .filter_map(|p| p.as_known())
                .map(|hdr| hdr_name(hdr).to_string())
                .collect()
        },
        max_height: client_proto.max_height,
        supports_direct_redirect: client_proto.supports_direct_redirect,
    }
}

pub(super) fn choices(
    ranked: &[RankedCandidate],
    candidates: &Candidates,
) -> Vec<RankedStreamOption> {
    ranked
        .iter()
        .map(|r| {
            let mut option = RankedStreamOption {
                option_id: r.candidate.candidate_id.clone(),
                release_title: r.candidate.title.clone(),
                total_score: r.total_score,
                badges: r.badges.clone(),
                availability: EnumValue::from(match r.candidate.availability {
                    CandidateAvailabilityState::InstantCached => {
                        AvailabilityState::AVAILABILITY_STATE_INSTANT_CACHED
                    }
                    CandidateAvailabilityState::OnDemandStreamable => {
                        AvailabilityState::AVAILABILITY_STATE_ON_DEMAND_STREAMABLE
                    }
                    CandidateAvailabilityState::UncachedDownloadRequired => {
                        AvailabilityState::AVAILABILITY_STATE_UNCACHED_DOWNLOAD_REQUIRED
                    }
                    CandidateAvailabilityState::Unavailable => {
                        AvailabilityState::AVAILABILITY_STATE_UNAVAILABLE
                    }
                }),
                predicted_mode: EnumValue::from(to_proto_delivery_mode(r.predicted_mode)),
                size_bytes: r.candidate.size_bytes,
                height: r.parsed.height,
                video_codec: r.parsed.video_codec.clone(),
                audio_codec: r.parsed.audio_codec.clone(),
                hdr_profile: (r.parsed.hdr_profile != "sdr"
                    || r.candidate.title.to_ascii_lowercase().contains("sdr"))
                .then(|| hdr_profile(&r.parsed.hdr_profile).into()),
                audio_channels: r.parsed.audio_channels,
                dual_audio: r.parsed.is_dual_audio.then_some(true),
                ..Default::default()
            };
            if let Some(route) = candidates.releases.get(&option.option_id) {
                let release = &route.candidate;
                option
                    .merged_indexer_ids
                    .clone_from(&release.merged_indexer_ids);
                option
                    .content_identity
                    .clone_from(&release.content_identity);
                option.audio_languages = labels(&release.audio_languages);
                option.subtitle_languages = labels(&release.subtitle_languages);
                option.release_group = release
                    .release_group
                    .as_deref()
                    .map(safe_label)
                    .filter(|s| !s.is_empty());
                option.revision_tag = release
                    .revision_tag
                    .as_deref()
                    .map(safe_label)
                    .filter(|s| !s.is_empty());
                option.source_tier = release
                    .source_tier
                    .as_deref()
                    .map(safe_label)
                    .filter(|s| !s.is_empty());
                option.tags = labels(&release.tags);
                option.dolby_vision_profile = release.dolby_vision_profile;
                option.hdr_profile = release.hdr_profile.or(option.hdr_profile);
                option.per_episode_size_bytes = release.per_episode_size_bytes;
                option.is_season_pack = release.is_season_pack;
                option.bit_depth = release.bit_depth;
                option.bitrate_kbps = release.bitrate_kbps;
                option.cache_progress = candidates.progress.get(&option.option_id).cloned().into();
            }
            option
        })
        .collect()
}

fn labels(items: &[String]) -> Vec<String> {
    items
        .iter()
        .map(|s| safe_label(s))
        .filter(|s| !s.is_empty())
        .collect()
}
