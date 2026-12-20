//! Choose direct delivery or open a real transform on a compatible worker.

mod assets;
use assets::assets;
use suyori_config::DeliveryPolicyConfig;
use suyori_contracts::suyori::api::v1::ResolvePlaybackResponse;
use suyori_contracts::suyori::common::v1::{
    ClientCapabilities, DeliveryMode as WireMode, HardwareAccelKind as Accel, HdrProfile,
};
use suyori_contracts::suyori::plugin::v1::{
    GetTransformCapabilitiesRequest, MediaStreamDescriptor, PlaybackTransformPluginServiceClient,
    StartTransformSessionRequest, StartTransformSessionResponse, TransformPolicyLimits,
};
use suyori_domain::playback::{
    ClientProfile, DeliveryMode, FallbackDecisionRecord, FallbackTraceRecord, StreamSpec,
    TransformWorkerSnapshot, negotiate_delivery,
};
use time::OffsetDateTime;

use crate::ops::to_proto_delivery_mode;
use crate::registry::PluginRegistry;
use crate::state::CoreState;
use crate::store::playback_pg::{Handle, Resources};

use super::helpers::{normalize_container, valid_url};

pub(super) struct Delivery<'a> {
    pub state: &'a CoreState,
    pub client: &'a ClientCapabilities,
    pub profile: &'a ClientProfile,
    pub policy: &'a DeliveryPolicyConfig,
    pub plugin: &'a str,
    pub release: &'a suyori_domain::playback::ParsedRelease,
}

impl Delivery<'_> {
    pub fn spec(&self, stream: &MediaStreamDescriptor) -> StreamSpec {
        let mut spec = stream_spec(self.plugin, stream);
        spec.hdr_profile = self
            .release
            .compatible_hdr(&spec.hdr_profile, &self.profile.hdr_profiles)
            .to_owned();
        if !self.client.supports_custom_headers && !stream.required_headers.is_empty() {
            // A player unable to send source headers needs a separate worker URL.
            spec.container.clear();
        }
        spec
    }

    pub async fn deliver(
        &self,
        source: &MediaStreamDescriptor,
        resources: &mut Resources,
        decisions: &mut Vec<FallbackDecisionRecord>,
    ) -> Result<
        (
            MediaStreamDescriptor,
            FallbackTraceRecord,
            ResolvePlaybackResponse,
        ),
        String,
    > {
        let spec = self.spec(source);
        let err = match negotiate_delivery(
            &spec,
            self.profile,
            self.policy,
            None,
            decisions.clone(),
            OffsetDateTime::now_utc(),
        ) {
            Ok(trace) => {
                let mut direct = source.clone();
                direct.delivery_mode = to_proto_delivery_mode(trace.selected_mode).into();
                return Ok((direct, trace, ResolvePlaybackResponse::default()));
            }
            Err(e) => e,
        };
        let workers = self.state.plugins.by_category("playback_transform");
        if workers.is_empty() {
            return Err(err.to_string());
        }

        for entry in workers {
            let plugin = &entry.config.id;
            let reject = |reason: &str| FallbackDecisionRecord {
                step: "transform_worker".into(),
                candidate_id: plugin.clone(),
                outcome: "rejected".into(),
                reason: reason.into(),
            };
            let Ok(worker) = capabilities(self.state, plugin).await else {
                decisions.push(reject("worker capabilities unavailable"));
                continue;
            };
            let mut trace = match negotiate_delivery(
                &spec,
                self.profile,
                self.policy,
                Some(&worker),
                decisions.clone(),
                OffsetDateTime::now_utc(),
            ) {
                Ok(trace) => trace,
                Err(e) => {
                    decisions.push(reject(&e.to_string()));
                    continue;
                }
            };
            let limits = limits(&worker, self.policy);
            let request = StartTransformSessionRequest {
                source_stream: Some(source.clone()).into(),
                client: Some(self.client.clone()).into(),
                limits: Some(limits.clone()).into(),
                ..Default::default()
            };
            let opened = self
                .state
                .plugins
                .execute_guarded(plugin, |cfg| async move {
                    let client = PlaybackTransformPluginServiceClient::new(
                        PluginRegistry::http_client_for(&cfg)?,
                        cfg,
                    );
                    let response = client
                        .start_transform_session(request)
                        .await
                        .map_err(|_| "transform start failed".to_string())?;
                    Ok(response.into_view().to_owned_message())
                })
                .await;
            let Ok(response) = opened else {
                decisions.push(reject("transform startup failed"));
                continue;
            };
            if !response.transform_session_id.trim().is_empty() {
                resources.transform = Some(Handle {
                    plugin: plugin.clone(),
                    id: response.transform_session_id.clone(),
                });
            }
            let Some((stream, mode)) = validated(&response, &limits, source, self.client) else {
                decisions.push(reject("invalid transform output"));
                return Err("worker did not return a policy-compliant output".into());
            };
            // The worker probes the actual tracks. File-name hints can be incomplete.
            if mode != trace.selected_mode {
                if let Some(step) = trace.decisions.last_mut() {
                    step.outcome = "predicted".into();
                }
                trace.selected_mode = mode;
            }
            trace.decisions.push(FallbackDecisionRecord {
                step: "start_transform_session".into(),
                candidate_id: plugin.clone(),
                outcome: "selected".into(),
                reason: format!("worker opened {mode:?} output"),
            });
            let Some(assets) = assets(response, plugin, &stream.stream_url, &source.stream_url)
            else {
                decisions.push(reject("invalid worker assets"));
                return Err("worker returned invalid media assets".into());
            };
            return Ok((stream, trace, assets));
        }
        Err("no configured worker could deliver this stream under the current policy".into())
    }
}

async fn capabilities(state: &CoreState, id: &str) -> Result<TransformWorkerSnapshot, ()> {
    let entry = state.plugins.get(id).map_err(|_| ())?;
    let was_unhealthy = entry.status_record().await.health
        == suyori_contracts::suyori::common::v1::HealthState::HEALTH_STATE_UNHEALTHY;
    let caps = state
        .plugins
        .execute_guarded(id, |cfg| async move {
            let client = PlaybackTransformPluginServiceClient::new(
                PluginRegistry::http_client_for(&cfg)?,
                cfg,
            );
            client
                .get_transform_capabilities(GetTransformCapabilitiesRequest::default())
                .await
                .map_err(|_| "transform capabilities failed".to_string())?
                .into_view()
                .to_owned_message()
                .capabilities
                .into_option()
                .ok_or_else(|| "missing transform capabilities".into())
        })
        .await
        .map_err(|_| ())?;
    if was_unhealthy {
        // Refresh real health after a successful half-open capability probe.
        let _ = state.plugins.probe_plugin(id).await;
    }
    Ok(TransformWorkerSnapshot {
        plugin_id: id.to_owned(),
        supported_modes: caps
            .supported_modes
            .iter()
            .filter_map(|m| mode(m.as_known()?))
            .collect(),
        hardware_accel: caps
            .hardware_accel
            .iter()
            .filter_map(|hw| {
                Some(
                    match hw.as_known()? {
                        Accel::HARDWARE_ACCEL_KIND_QSV => "qsv",
                        Accel::HARDWARE_ACCEL_KIND_VAAPI => "vaapi",
                        Accel::HARDWARE_ACCEL_KIND_NVENC => "nvenc",
                        Accel::HARDWARE_ACCEL_KIND_NONE => "none",
                        _ => return None,
                    }
                    .to_owned(),
                )
            })
            .collect(),
        preserves_ass_subtitles: caps.preserves_ass_subtitles,
        preserves_embedded_fonts: caps.preserves_embedded_fonts,
        preserves_chapters: caps.preserves_chapters,
        preserves_hdr_metadata: caps.preserves_hdr_metadata,
        max_concurrent_sessions: caps.max_concurrent_sessions,
        active_sessions: caps.active_sessions,
    })
}

fn limits(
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
        ..Default::default()
    }
}

fn mode(mode: WireMode) -> Option<DeliveryMode> {
    Some(match mode {
        WireMode::DELIVERY_MODE_LOSSLESS_REMUX => DeliveryMode::LosslessRemux,
        WireMode::DELIVERY_MODE_AUDIO_TRANSCODE => DeliveryMode::AudioTranscode,
        WireMode::DELIVERY_MODE_VIDEO_TRANSCODE => DeliveryMode::VideoTranscode,
        _ => return None,
    })
}

fn validated(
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
    let hdr = output.hdr_profile.as_known().map(hdr_name);
    let hdr_ok = if client.hdr_profiles.is_empty() {
        hdr == Some("sdr")
    } else {
        hdr.is_some()
            && client
                .hdr_profiles
                .iter()
                .any(|p| p.as_known().map(hdr_name) == hdr)
    };
    !output.container.is_empty()
        && client
            .direct_containers
            .iter()
            .any(|c| normalize_container(c) == normalize_container(&output.container))
        && matches(&client.video_codecs, &output.video_codec)
        && matches(&client.audio_codecs, &output.audio_codec)
        && (client.max_height == 0 || output.height <= client.max_height)
        && hdr_ok
}

pub(super) fn canonical_codec(name: &str) -> String {
    match name.trim().to_ascii_lowercase().as_str() {
        "h265" | "hev1" | "hvc1" | "x265" => "hevc".into(),
        "avc" | "avc1" | "x264" => "h264".into(),
        "av01" => "av1".into(),
        "vp09" => "vp9".into(),
        "ec-3" | "e-ac-3" => "eac3".into(),
        "ac-3" => "ac3".into(),
        other => other.to_owned(),
    }
}

pub(super) fn hdr_name(hdr: HdrProfile) -> &'static str {
    match hdr {
        HdrProfile::HDR_PROFILE_HDR10 => "hdr10",
        HdrProfile::HDR_PROFILE_HDR10_PLUS => "hdr10_plus",
        HdrProfile::HDR_PROFILE_DOLBY_VISION => "dolby_vision",
        HdrProfile::HDR_PROFILE_HLG => "hlg",
        HdrProfile::HDR_PROFILE_SDR | HdrProfile::HDR_PROFILE_UNSPECIFIED => "sdr",
    }
}

fn stream_spec(plugin: &str, stream: &MediaStreamDescriptor) -> StreamSpec {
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
        supports_direct_redirect: stream.delivery_mode == WireMode::DELIVERY_MODE_DIRECT_REDIRECT,
    }
}

#[cfg(test)]
mod tests;
