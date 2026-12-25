mod policy;
pub use policy::delivery_policy_rejection;

use suyori_config::DeliveryPolicyConfig;
use time::OffsetDateTime;
use uuid::Uuid;

use super::{
    ClientProfile, DeliveryMode, FallbackDecisionRecord, FallbackTraceRecord, StreamSpec,
    TransformWorkerSnapshot,
};
use crate::DomainError;

impl ClientProfile {
    /// The global sample depth can overstate the capability of an AVC decoder.
    pub fn supports_depth(&self, codec: &str, depth: Option<u32>) -> bool {
        depth.is_none_or(|n| {
            (self.max_bit_depth == 0 || n <= self.max_bit_depth)
                && (!codec.eq_ignore_ascii_case("h264")
                    || self.max_h264_bit_depth == 0
                    || n <= self.max_h264_bit_depth)
        })
    }
}

impl StreamSpec {
    /// Whether copying the original samples would exceed a known client limit.
    pub fn exceeds_depth(&self, client: &ClientProfile) -> bool {
        !client.supports_depth(&self.video_codec, self.bit_depth)
    }

    /// Whether the primary audio track would require downmixing.
    pub fn exceeds_channels(&self, client: &ClientProfile) -> bool {
        client.max_audio_channels != 0
            && self
                .audio_channels
                .is_some_and(|v| v > client.max_audio_channels)
    }
}

pub(super) fn predict_delivery_mode(
    spec: &StreamSpec,
    client: &ClientProfile,
    _policy: &DeliveryPolicyConfig,
) -> DeliveryMode {
    let container_ok = matches_capability(&client.direct_containers, &spec.container);
    let hdr_ok = hdr_compatible(client, &spec.hdr_profile);
    let height_ok = client.max_height == 0 || spec.height <= client.max_height;
    let native_video_ok = matches_capability(&client.video_codecs, &spec.video_codec)
        && !spec.exceeds_depth(client)
        && height_ok
        && hdr_ok;
    let supp_video_ok = matches_capability(&client.supplemental_video_codecs, &spec.video_codec)
        && height_ok
        && hdr_ok;
    let native_audio_ok = matches_capability(&client.audio_codecs, &spec.audio_codec)
        && !spec.exceeds_channels(client);
    let supp_audio_ok = matches_capability(&client.supplemental_audio_codecs, &spec.audio_codec);

    let video_client_ok = native_video_ok || supp_video_ok;
    let audio_client_ok = native_audio_ok || supp_audio_ok;

    // Core always mediates direct play through `/media/` using `DirectStream` (ADR-0011).
    if container_ok && video_client_ok && audio_client_ok {
        DeliveryMode::DirectStream
    } else if native_video_ok && native_audio_ok {
        DeliveryMode::LosslessRemux
    } else if native_video_ok {
        DeliveryMode::AudioTranscode
    } else {
        DeliveryMode::VideoTranscode
    }
}

pub(super) fn hdr_compatible(client: &ClientProfile, hdr_profile: &str) -> bool {
    matches_capability(&client.hdr_profiles, hdr_profile)
        || (client.supports_tone_mapping && !hdr_profile.is_empty() && hdr_profile != "unknown")
}

/// Negotiate the highest-fidelity permitted delivery path for a resolved stream,
/// cascading strictly from:
/// 1. Client-side original-quality playback via `/media/` relay (WebGPU/WebCodecs/native)
/// 2. Client-side demuxing & supplemental decoding (WASM/WGSL) via `/media/` relay
/// 3. Progressive server-side lossless remux via optional `worker-ffmpeg`
/// 4. Progressive server-side audio-only transcode via optional `worker-ffmpeg`
/// 5. (Caller evaluates alternative compatible release candidates before Tier 6)
/// 6. Last-resort progressive server-side video transcode (only when policy & caller allow)
pub fn negotiate_delivery(
    stream: &StreamSpec,
    client: &ClientProfile,
    policy: &DeliveryPolicyConfig,
    worker: Option<&TransformWorkerSnapshot>,
    prior_decisions: Vec<FallbackDecisionRecord>,
    now: OffsetDateTime,
) -> Result<FallbackTraceRecord, DomainError> {
    negotiate_delivery_with_options(
        stream,
        client,
        policy,
        worker,
        prior_decisions,
        now,
        policy.allow_video_transcode,
    )
}

/// Same as [`negotiate_delivery`], allowing callers to defer last-resort video transcoding
/// (Tier 6) until alternative compatible release candidates (Tier 5) have been evaluated.
pub fn negotiate_delivery_with_options(
    stream: &StreamSpec,
    client: &ClientProfile,
    policy: &DeliveryPolicyConfig,
    worker: Option<&TransformWorkerSnapshot>,
    mut prior_decisions: Vec<FallbackDecisionRecord>,
    now: OffsetDateTime,
    allow_video_transcode_this_pass: bool,
) -> Result<FallbackTraceRecord, DomainError> {
    let container_ok = matches_capability(&client.direct_containers, &stream.container);
    let hdr_ok = hdr_compatible(client, &stream.hdr_profile);
    let height_ok = client.max_height == 0 || stream.height <= client.max_height;
    let video_ok = matches_capability(&client.video_codecs, &stream.video_codec)
        && hdr_ok
        && height_ok
        && !stream.exceeds_depth(client);
    let audio_ok = matches_capability(&client.audio_codecs, &stream.audio_codec)
        && !stream.exceeds_channels(client);

    // Tier 1: Client-side original-quality playback via `/media/` relay (WebGPU/WebCodecs/native).
    if container_ok && video_ok && audio_ok {
        let engine_note = if client.supports_webgpu {
            "client supports container, codecs, resolution, and HDR via WebGPU/relay"
        } else {
            "client supports container, codecs, resolution, and HDR via relay"
        };
        prior_decisions.push(FallbackDecisionRecord {
            step: "direct_play".into(),
            candidate_id: stream.source_plugin_id.clone(),
            outcome: "selected".into(),
            reason: engine_note.into(),
        });
        return Ok(FallbackTraceRecord {
            trace_id: Uuid::now_v7(),
            selected_mode: DeliveryMode::DirectStream,
            selected_source_plugin_id: stream.source_plugin_id.clone(),
            transform_worker_plugin_id: String::new(),
            selected_hw_accel: "none".into(),
            decisions: prior_decisions,
            evaluated_at: now,
        });
    }

    prior_decisions.push(FallbackDecisionRecord {
        step: "direct_play".into(),
        candidate_id: stream.source_plugin_id.clone(),
        outcome: "skipped".into(),
        reason: format!(
            "native direct play incompatible (container_ok={container_ok}, video_ok={video_ok}, audio_ok={audio_ok}, hdr_ok={hdr_ok}, height_ok={height_ok})"
        ),
    });

    // Tier 2: Client-side demuxing & supplemental decoding (WASM/WGSL) via `/media/` relay.
    let supp_video_ok = video_ok
        || (matches_capability(&client.supplemental_video_codecs, &stream.video_codec)
            && hdr_ok
            && height_ok);
    let supp_audio_ok =
        audio_ok || matches_capability(&client.supplemental_audio_codecs, &stream.audio_codec);
    if container_ok && supp_video_ok && supp_audio_ok {
        prior_decisions.push(FallbackDecisionRecord {
            step: "client_supplemental_decode".into(),
            candidate_id: stream.source_plugin_id.clone(),
            outcome: "selected".into(),
            reason: format!(
                "client supplemental decoder handles original stream via relay (video_codec={}, audio_codec={}, webgpu={}, tone_map={})",
                stream.video_codec,
                stream.audio_codec,
                client.supports_webgpu,
                client.supports_tone_mapping
            ),
        });
        return Ok(FallbackTraceRecord {
            trace_id: Uuid::now_v7(),
            selected_mode: DeliveryMode::DirectStream,
            selected_source_plugin_id: stream.source_plugin_id.clone(),
            transform_worker_plugin_id: String::new(),
            selected_hw_accel: "none".into(),
            decisions: prior_decisions,
            evaluated_at: now,
        });
    }

    if !client.supplemental_video_codecs.is_empty() || !client.supplemental_audio_codecs.is_empty()
    {
        prior_decisions.push(FallbackDecisionRecord {
            step: "client_supplemental_decode".into(),
            candidate_id: stream.source_plugin_id.clone(),
            outcome: "skipped".into(),
            reason: format!(
                "client supplemental decoders incompatible (container_ok={container_ok}, video_ok={supp_video_ok}, audio_ok={supp_audio_ok})"
            ),
        });
    }

    // Transform steps (Tiers 3, 4, 6) require an active optional worker under concurrency caps.
    let Some(w) = worker else {
        prior_decisions.push(FallbackDecisionRecord {
            step: "transform_worker".into(),
            candidate_id: "none".into(),
            outcome: "rejected".into(),
            reason: "no playback_transform worker plugin configured".into(),
        });
        return Err(DomainError::PlaybackUnavailable(
            "stream requires remux/transcode but no playback_transform worker is configured".into(),
        ));
    };

    let capacity_limit = w
        .max_concurrent_sessions
        .min(policy.max_concurrent_transforms);
    if w.active_sessions >= capacity_limit {
        return Err(DomainError::PlaybackUnavailable(format!(
            "transform worker `{}` at concurrency limit ({}/{})",
            w.plugin_id, w.active_sessions, capacity_limit
        )));
    }

    // Tier 3: Progressive server-side lossless remux.
    // An absent filename hint is never enough to authorize direct playback.
    // A worker can probe actual tracks and must return compliant output.
    let copy_video = video_ok
        || (stream.video_codec.is_empty() && hdr_ok && height_ok && !stream.exceeds_depth(client));
    let copy_audio =
        audio_ok || (stream.audio_codec.is_empty() && !stream.exceeds_channels(client));
    if copy_video && copy_audio {
        if policy.allow_lossless_remux
            && w.supported_modes.contains(&DeliveryMode::LosslessRemux)
            && worker_preserves_fidelity(w, policy, false)
        {
            prior_decisions.push(FallbackDecisionRecord {
                step: "remux".into(),
                candidate_id: w.plugin_id.clone(),
                outcome: "selected".into(),
                reason: "progressive lossless container remux".into(),
            });
            return Ok(FallbackTraceRecord {
                trace_id: Uuid::now_v7(),
                selected_mode: DeliveryMode::LosslessRemux,
                selected_source_plugin_id: stream.source_plugin_id.clone(),
                transform_worker_plugin_id: w.plugin_id.clone(),
                selected_hw_accel: "none".into(),
                decisions: prior_decisions,
                evaluated_at: now,
            });
        }
        prior_decisions.push(FallbackDecisionRecord {
            step: "remux".into(),
            candidate_id: w.plugin_id.clone(),
            outcome: "rejected".into(),
            reason: "lossless remux disallowed by policy or unsupported by worker".into(),
        });
    }

    // Tier 4: Progressive server-side audio-only transcode (video + HDR copied untouched).
    if copy_video {
        if policy.allow_audio_transcode
            && w.supported_modes.contains(&DeliveryMode::AudioTranscode)
            && worker_preserves_fidelity(w, policy, false)
        {
            prior_decisions.push(FallbackDecisionRecord {
                step: "audio_transcode".into(),
                candidate_id: w.plugin_id.clone(),
                outcome: "selected".into(),
                reason: format!(
                    "video stream `{}` copied untouched; audio `{}` transcoded progressively",
                    stream.video_codec, stream.audio_codec
                ),
            });
            return Ok(FallbackTraceRecord {
                trace_id: Uuid::now_v7(),
                selected_mode: DeliveryMode::AudioTranscode,
                selected_source_plugin_id: stream.source_plugin_id.clone(),
                transform_worker_plugin_id: w.plugin_id.clone(),
                selected_hw_accel: "none".into(),
                decisions: prior_decisions,
                evaluated_at: now,
            });
        }
        prior_decisions.push(FallbackDecisionRecord {
            step: "audio_transcode".into(),
            candidate_id: w.plugin_id.clone(),
            outcome: "rejected".into(),
            reason: "audio-only transcode disallowed by policy or unsupported by worker".into(),
        });
    }

    // Tier 6 (after caller checks Tier 5 alternative release candidates):
    // Last-resort progressive server-side video transcode.
    let video_transcode_possible = worker_can_video_transcode(w, policy);
    if video_transcode_possible && !allow_video_transcode_this_pass {
        prior_decisions.push(FallbackDecisionRecord {
            step: "video_transcode".into(),
            candidate_id: w.plugin_id.clone(),
            outcome: "deferred".into(),
            reason:
                "deferring last-resort video transcode until compatible alternatives are evaluated"
                    .into(),
        });
        return Err(DomainError::PlaybackUnavailable(
            "video transcode deferred pending compatible alternative candidates".into(),
        ));
    }
    if allow_video_transcode_this_pass && video_transcode_possible {
        let hw = select_hw_accel(&policy.preferred_hw_accel, &w.hardware_accel);
        prior_decisions.push(FallbackDecisionRecord {
            step: "video_transcode".into(),
            candidate_id: w.plugin_id.clone(),
            outcome: "selected".into(),
            reason: format!("last-resort progressive video transcode using hw_accel `{hw}`"),
        });
        return Ok(FallbackTraceRecord {
            trace_id: Uuid::now_v7(),
            selected_mode: DeliveryMode::VideoTranscode,
            selected_source_plugin_id: stream.source_plugin_id.clone(),
            transform_worker_plugin_id: w.plugin_id.clone(),
            selected_hw_accel: hw,
            decisions: prior_decisions,
            evaluated_at: now,
        });
    }

    Err(DomainError::PlaybackUnavailable(
        "no direct-play or policy-permitted transform path available for client".into(),
    ))
}

/// Whether `worker` has available capacity and satisfies `policy` fidelity constraints
/// to perform last-resort Tier-6 video transcoding.
pub fn worker_can_video_transcode(
    worker: &TransformWorkerSnapshot,
    policy: &DeliveryPolicyConfig,
) -> bool {
    let capacity_limit = worker
        .max_concurrent_sessions
        .min(policy.max_concurrent_transforms);
    policy.allow_video_transcode
        && worker.active_sessions < capacity_limit
        && worker
            .supported_modes
            .contains(&DeliveryMode::VideoTranscode)
        && worker_preserves_fidelity(worker, policy, true)
}

fn worker_preserves_fidelity(
    worker: &TransformWorkerSnapshot,
    policy: &DeliveryPolicyConfig,
    is_video_transcode: bool,
) -> bool {
    if policy.preserve_ass_subtitles && !worker.preserves_ass_subtitles {
        return false;
    }
    if policy.preserve_embedded_fonts && !worker.preserves_embedded_fonts {
        return false;
    }
    if policy.preserve_chapters && !worker.preserves_chapters {
        return false;
    }
    if !is_video_transcode && policy.preserve_hdr_metadata && !worker.preserves_hdr_metadata {
        return false;
    }
    true
}

fn select_hw_accel(preferred: &[String], available: &[String]) -> String {
    for pref in preferred {
        if available.iter().any(|a| a.eq_ignore_ascii_case(pref)) {
            return pref.clone();
        }
    }
    available
        .first()
        .cloned()
        .unwrap_or_else(|| "none".to_string())
}

pub(super) fn matches_capability(supported: &[String], required: &str) -> bool {
    if required.is_empty() || supported.is_empty() {
        return false;
    }
    supported
        .iter()
        .any(|item| item.eq_ignore_ascii_case(required))
}
