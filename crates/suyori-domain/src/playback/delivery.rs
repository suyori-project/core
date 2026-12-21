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
    policy: &DeliveryPolicyConfig,
) -> DeliveryMode {
    let container_ok = matches_capability(&client.direct_containers, &spec.container);
    let video_ok = matches_capability(&client.video_codecs, &spec.video_codec)
        && !spec.exceeds_depth(client)
        && (client.max_height == 0 || spec.height <= client.max_height)
        && matches_capability(&client.hdr_profiles, &spec.hdr_profile);
    let audio_ok = matches_capability(&client.audio_codecs, &spec.audio_codec)
        && !spec.exceeds_channels(client);

    if container_ok && video_ok && audio_ok {
        if policy.prefer_direct_redirect
            && client.supports_direct_redirect
            && spec.supports_direct_redirect
        {
            DeliveryMode::DirectRedirect
        } else {
            DeliveryMode::DirectStream
        }
    } else if video_ok && audio_ok {
        DeliveryMode::LosslessRemux
    } else if video_ok {
        DeliveryMode::AudioTranscode
    } else {
        DeliveryMode::VideoTranscode
    }
}

/// Negotiate the highest-fidelity permitted delivery path for a resolved stream,
/// cascading strictly from Direct Redirect/Stream -> Lossless Remux -> Audio Transcode ->
/// Last-Resort HW Video Transcode (only if policy + optional transform worker allow).
pub fn negotiate_delivery(
    stream: &StreamSpec,
    client: &ClientProfile,
    policy: &DeliveryPolicyConfig,
    worker: Option<&TransformWorkerSnapshot>,
    mut prior_decisions: Vec<FallbackDecisionRecord>,
    now: OffsetDateTime,
) -> Result<FallbackTraceRecord, DomainError> {
    let container_ok = matches_capability(&client.direct_containers, &stream.container);
    let hdr_ok = matches_capability(&client.hdr_profiles, &stream.hdr_profile);
    let height_ok = client.max_height == 0 || stream.height <= client.max_height;
    let video_ok = matches_capability(&client.video_codecs, &stream.video_codec)
        && hdr_ok
        && height_ok
        && !stream.exceeds_depth(client);
    let audio_ok = matches_capability(&client.audio_codecs, &stream.audio_codec)
        && !stream.exceeds_channels(client);

    // Step 1: Direct play (CDN redirect preferred over proxied direct stream).
    if container_ok && video_ok && audio_ok {
        let mode = if policy.prefer_direct_redirect
            && client.supports_direct_redirect
            && stream.supports_direct_redirect
        {
            DeliveryMode::DirectRedirect
        } else {
            DeliveryMode::DirectStream
        };
        prior_decisions.push(FallbackDecisionRecord {
            step: "direct_play".into(),
            candidate_id: stream.source_plugin_id.clone(),
            outcome: "selected".into(),
            reason: "client supports container, codecs, resolution and HDR profile".into(),
        });
        return Ok(FallbackTraceRecord {
            trace_id: Uuid::now_v7(),
            selected_mode: mode,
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
            "direct play incompatible (container_ok={container_ok}, video_ok={video_ok}, audio_ok={audio_ok}, hdr_ok={hdr_ok}, height_ok={height_ok})"
        ),
    });

    // Transform steps require an active optional worker under concurrency caps.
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
                reason: "lossless container remux".into(),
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

    // Step 3: Audio-only transcode (video + HDR copied untouched).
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
                    "video stream `{}` copied untouched; audio `{}` transcoded",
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

    // Step 4: Last-resort HW-accelerated video transcode.
    if policy.allow_video_transcode
        && w.supported_modes.contains(&DeliveryMode::VideoTranscode)
        && worker_preserves_fidelity(w, policy, true)
    {
        let hw = select_hw_accel(&policy.preferred_hw_accel, &w.hardware_accel);
        prior_decisions.push(FallbackDecisionRecord {
            step: "video_transcode".into(),
            candidate_id: w.plugin_id.clone(),
            outcome: "selected".into(),
            reason: format!("last-resort video transcode using hw_accel `{hw}`"),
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

fn matches_capability(supported: &[String], required: &str) -> bool {
    if required.is_empty() || supported.is_empty() {
        return false;
    }
    supported
        .iter()
        .any(|item| item.eq_ignore_ascii_case(required))
}
