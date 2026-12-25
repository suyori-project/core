//! Pure policy-limit resolution, descriptor normalization, and worker output validation.

use suyori_config::DeliveryPolicyConfig;
use suyori_contracts::suyori::common::v1::{
    ClientCapabilities, DeliveryMode as WireMode, HdrProfile,
};
use suyori_contracts::suyori::plugin::v1::{
    MediaStreamDescriptor, StartTransformSessionResponse, TransformPolicyLimits,
};
use suyori_domain::playback::{
    ClientProfile, DeliveryMode, StreamSpec, TransformWorkerSnapshot, delivery_policy_rejection,
    worker_can_video_transcode,
};
use time::OffsetDateTime;

use super::super::helpers::{normalize_container, valid_url};

/// Outcome of intersecting worker capabilities, delivery policy, and known stream facts.
#[derive(Debug, PartialEq)]
pub(super) enum WorkerLimitDecision {
    /// Proceed with `StartTransformSession` under the resolved policy limits.
    Proceed(TransformPolicyLimits),
    /// Only Tier-6 video transcode remains viable; defer until Tier-5 alternatives finish.
    DeferVideoTranscode,
    /// No transform mode is permitted by the active policy or supported by this worker.
    Reject(String),
}

/// Compute effective `TransformPolicyLimits` for one worker attempt, enforcing known
/// stream bit-depth / channel constraints and deferring Tier-6-only candidates during Tier 5.
pub(super) fn resolve_worker_limits(
    worker: &TransformWorkerSnapshot,
    policy: &DeliveryPolicyConfig,
    spec: &StreamSpec,
    profile: &ClientProfile,
    allow_video_transcode_this_pass: bool,
) -> WorkerLimitDecision {
    let mut effective = limits(worker, policy);
    effective.allow_video_transcode &= allow_video_transcode_this_pass;
    // The wire descriptor has no depth or channel fields. Never let a
    // worker copy a known incompatible track on its own probe.
    if spec.exceeds_depth(profile) {
        effective.allow_lossless_remux = false;
        effective.allow_audio_transcode = false;
    }
    if spec.exceeds_channels(profile) {
        effective.allow_lossless_remux = false;
    }
    if !effective.allow_lossless_remux
        && !effective.allow_audio_transcode
        && !effective.allow_video_transcode
    {
        if !allow_video_transcode_this_pass && worker_can_video_transcode(worker, policy) {
            return WorkerLimitDecision::DeferVideoTranscode;
        }
        let reason = delivery_policy_rejection(spec, profile, policy)
            .unwrap_or_else(|| "no transform mode permitted by policy limits".into());
        return WorkerLimitDecision::Reject(reason);
    }
    WorkerLimitDecision::Proceed(effective)
}

pub(super) fn limits(
    worker: &TransformWorkerSnapshot,
    policy: &DeliveryPolicyConfig,
) -> TransformPolicyLimits {
    let supports = |m| worker.supported_modes.contains(&m);
    TransformPolicyLimits {
        allow_lossless_remux: policy.allow_lossless_remux && supports(DeliveryMode::LosslessRemux),
        allow_audio_transcode: policy.allow_audio_transcode
            && supports(DeliveryMode::AudioTranscode),
        allow_video_transcode: policy.allow_video_transcode
            && supports(DeliveryMode::VideoTranscode),
        preserve_ass_subtitles: policy.preserve_ass_subtitles,
        preserve_hdr_metadata: policy.preserve_hdr_metadata,
        max_video_bitrate_kbps: policy.max_video_bitrate_kbps,
        ..Default::default()
    }
}

pub(super) fn mode(mode: WireMode) -> Option<DeliveryMode> {
    Some(match mode {
        WireMode::DELIVERY_MODE_LOSSLESS_REMUX => DeliveryMode::LosslessRemux,
        WireMode::DELIVERY_MODE_AUDIO_TRANSCODE => DeliveryMode::AudioTranscode,
        WireMode::DELIVERY_MODE_VIDEO_TRANSCODE => DeliveryMode::VideoTranscode,
        _ => return None,
    })
}

pub(super) fn validated(
    response: &StartTransformSessionResponse,
    limits: &TransformPolicyLimits,
    source: &MediaStreamDescriptor,
    client: &ClientCapabilities,
) -> Option<(MediaStreamDescriptor, DeliveryMode)> {
    let mode = mode(response.active_mode.as_known()?)?;
    let allowed = match mode {
        DeliveryMode::LosslessRemux => limits.allow_lossless_remux,
        DeliveryMode::AudioTranscode => limits.allow_audio_transcode,
        DeliveryMode::VideoTranscode => limits.allow_video_transcode,
        _ => false,
    };
    let output = response.output_stream.as_option()?;
    let loses_hdr = limits.preserve_hdr_metadata
        && source
            .hdr_profile
            .as_known()
            .is_some_and(|h| hdr_name(h) != "sdr")
        && source.hdr_profile != output.hdr_profile;
    if loses_hdr
        || !allowed
        || output
            .expires_at
            .as_option()
            .is_some_and(|t| t.seconds <= OffsetDateTime::now_utc().unix_timestamp())
        || response.transform_session_id.trim().is_empty()
        || output.session_id != response.transform_session_id
        || output.delivery_mode != response.active_mode
        || output.stream_url != response.playlist_or_stream_url
        || output.required_headers != response.headers
        || output.stream_url == source.stream_url
        || !compatible_output(output, client)
        || !valid_url(&output.stream_url)
        || !client.supports_custom_headers && !output.required_headers.is_empty()
        || output.required_headers.iter().any(|(k, v)| {
            source
                .required_headers
                .iter()
                .any(|(key, val)| key.eq_ignore_ascii_case(k) && val == v)
        })
    {
        return None;
    }
    Some((output.clone(), mode))
}

fn compatible_output(output: &MediaStreamDescriptor, client: &ClientCapabilities) -> bool {
    let matches = |capabilities: &[String], codec: &str| {
        !codec.is_empty()
            && capabilities
                .iter()
                .any(|name| canonical_codec(name) == canonical_codec(codec))
    };
    let matches_any = |native: &[String], supplemental: &[String], codec: &str| {
        matches(native, codec) || matches(supplemental, codec)
    };
    let hdr = output.hdr_profile.as_known().map(hdr_name);
    let hdr_ok = if client.hdr_profiles.is_empty() {
        hdr == Some("sdr") || (client.supports_tone_mapping && hdr.is_some())
    } else {
        hdr.is_some()
            && (client
                .hdr_profiles
                .iter()
                .any(|p| p.as_known().map(hdr_name) == hdr)
                || client.supports_tone_mapping)
    };
    !output.container.is_empty()
        && client
            .direct_containers
            .iter()
            .any(|c| normalize_container(c) == normalize_container(&output.container))
        && matches_any(
            &client.video_codecs,
            &client.supplemental_video_codecs,
            &output.video_codec,
        )
        && matches_any(
            &client.audio_codecs,
            &client.supplemental_audio_codecs,
            &output.audio_codec,
        )
        && (client.max_height == 0 || output.height <= client.max_height)
        && hdr_ok
}

pub(in crate::api::playback) fn canonical_codec(name: &str) -> String {
    let normalized = name.trim().to_ascii_lowercase();
    match normalized.as_str() {
        "mp4a.a5" => return "ac3".into(),
        "mp4a.a6" => return "eac3".into(),
        _ => {}
    }
    let base = normalized.split('.').next().unwrap_or(&normalized);
    match base {
        "h265" | "hev1" | "hvc1" | "x265" | "hevc" => "hevc".into(),
        "avc" | "avc1" | "avc3" | "x264" | "h264" => "h264".into(),
        "av01" | "av1" => "av1".into(),
        "vp09" | "vp9" => "vp9".into(),
        "mp4a" | "aac" => "aac".into(),
        "opus" => "opus".into(),
        "ec-3" | "e-ac-3" | "eac3" => "eac3".into(),
        "ac-3" | "ac3" => "ac3".into(),
        _ => normalized,
    }
}

pub(in crate::api::playback) fn hdr_name(hdr: HdrProfile) -> &'static str {
    match hdr {
        HdrProfile::HDR_PROFILE_HDR10 => "hdr10",
        HdrProfile::HDR_PROFILE_HDR10_PLUS => "hdr10_plus",
        HdrProfile::HDR_PROFILE_DOLBY_VISION => "dolby_vision",
        HdrProfile::HDR_PROFILE_HLG => "hlg",
        HdrProfile::HDR_PROFILE_SDR | HdrProfile::HDR_PROFILE_UNSPECIFIED => "sdr",
    }
}

pub(super) fn stream_spec(plugin: &str, stream: &MediaStreamDescriptor) -> StreamSpec {
    // Only normalized technical descriptors reach diagnostics.
    let clean = |name: &str| {
        if name.len() <= 32
            && name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c))
        {
            name.to_ascii_lowercase()
        } else {
            "unknown".into()
        }
    };
    StreamSpec {
        source_plugin_id: plugin.to_owned(),
        container: normalize_container(&clean(&stream.container)),
        video_codec: canonical_codec(&clean(&stream.video_codec)),
        audio_codec: canonical_codec(&clean(&stream.audio_codec)),
        hdr_profile: stream
            .hdr_profile
            .as_known()
            .map(hdr_name)
            .unwrap_or("unknown")
            .into(),
        height: stream.height,
        bit_depth: None,
        audio_channels: None,
        supports_direct_redirect: stream.delivery_mode == WireMode::DELIVERY_MODE_DIRECT_REDIRECT,
    }
}
