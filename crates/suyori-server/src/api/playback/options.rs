//! Normalize client playback hints and return the ranked, opaque selection list.
use super::discovery::Candidates;
use super::helpers::normalize_container;
use super::metadata;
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
        .map_err(|_| ConnectError::permission_denied("playback policy restrictions do not overlap"))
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
        max_bit_depth: client_proto.max_bit_depth,
        max_h264_bit_depth: if super::capabilities::web_video(client_proto) {
            8
        } else {
            0
        },
        max_audio_channels: client_proto.max_audio_channels,
        supports_direct_redirect: false,
        supports_webgpu: client_proto.supports_webgpu,
        supplemental_video_codecs: client_proto
            .supplemental_video_codecs
            .iter()
            .map(|name| canonical_codec(name))
            .collect(),
        supplemental_audio_codecs: client_proto
            .supplemental_audio_codecs
            .iter()
            .map(|name| canonical_codec(name))
            .collect(),
        supported_subtitle_renderers: client_proto
            .supported_subtitle_renderers
            .iter()
            .map(|name| name.trim().to_ascii_lowercase())
            .filter(|name| !name.is_empty())
            .collect(),
        supports_tone_mapping: client_proto.supports_tone_mapping,
    }
}

pub(super) fn choices<'a>(
    ranked: impl IntoIterator<Item = &'a RankedCandidate>,
    candidates: &Candidates,
) -> Vec<RankedStreamOption> {
    ranked
        .into_iter()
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
                hdr_profile: metadata::hdr(&r.parsed),
                dolby_vision_profile: metadata::vision(&r.parsed),
                audio_languages: r.parsed.audio_languages.clone(),
                subtitle_languages: r.parsed.subtitle_languages.clone(),
                release_group: r.parsed.release_group.clone(),
                revision_tag: r.parsed.revision_tag.clone(),
                source_tier: r.parsed.source_tier.clone(),
                tags: r.parsed.tags.clone(),
                per_episode_size_bytes: r.parsed.per_episode_size_bytes,
                is_season_pack: r.parsed.is_season_pack,
                bit_depth: r.parsed.bit_depth,
                bitrate_kbps: r.parsed.bitrate_kbps,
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
                option.cache_progress = candidates.progress.get(&option.option_id).cloned().into();
                option.acquisition_allowed = candidates.async_options.contains(&option.option_id);
            }
            option
        })
        .collect()
}
