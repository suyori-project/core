//! Choose direct `/media/` relay delivery or open a real transform on a compatible worker.

mod assets;
mod rejection;
mod worker;
use assets::{assets, relay_assets};
pub(super) use rejection::TransformRejection;
use suyori_config::DeliveryPolicyConfig;
use suyori_contracts::suyori::api::v1::ResolvePlaybackResponse;
use suyori_contracts::suyori::common::v1::{
    ClientCapabilities, DeliveryMode as WireMode, HdrProfile,
};
use suyori_contracts::suyori::plugin::v1::{
    MediaStreamDescriptor, StartTransformSessionRequest, StartTransformSessionResponse,
    TransformPolicyLimits,
};
use suyori_domain::playback::{
    ClientProfile, DeliveryMode, FallbackDecisionRecord, FallbackTraceRecord, StreamSpec,
    TransformWorkerSnapshot, delivery_policy_rejection, negotiate_delivery_with_options,
};
use time::OffsetDateTime;
pub(super) use worker::{Worker, capabilities};

use crate::api::conversions::proto_ts_to_offset;
use crate::registry::chrono_to_proto_ts;
use crate::relay::{GrantAudience, GrantRequest, TicketKind, UpstreamTimeoutProfile, issue_grant};
use crate::state::CoreState;

use super::cleanup::PendingPlayback;
use super::helpers::{normalize_container, valid_url};
use super::source::OpenedSource;

/// Reason a candidate could not be delivered during the current pass.
pub(super) enum DeliverError {
    /// Only Tier 6 (last-resort video transcode) is viable, deferred until Tier 5 alternatives run.
    DeferredVideoTranscode,
    /// No permitted direct or transform path succeeded.
    Failed(String),
}

/// Mint a signed `/media/streams/` grant for an upstream descriptor and return a scrubbed copy
/// containing ZERO upstream URLs or upstream headers.
pub(super) async fn mint_stream_grant(
    state: &CoreState,
    pending: &mut PendingPlayback,
    source: &OpenedSource,
    audience: GrantAudience,
) -> Result<MediaStreamDescriptor, String> {
    let minted = issue_grant(
        state,
        GrantRequest {
            session_id: pending.id.id,
            kind: TicketKind::Stream,
            audience,
            upstream_url: source.descriptor.stream_url.clone(),
            upstream_headers: source
                .descriptor
                .required_headers
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
            content_type: container_content_type(&source.descriptor.container),
            content_length: (source.descriptor.size_bytes > 0)
                .then_some(source.descriptor.size_bytes),
            // Forward client Range requests for non-HLS streams even when a source plugin
            // leaves proto3 `supports_byte_range` unset; RFC 9110 upstreams that do not
            // support Range safely ignore it and return 200 OK.
            supports_byte_range: source.descriptor.supports_byte_range
                || !normalize_container(&source.descriptor.container).eq_ignore_ascii_case("hls"),
            upstream_expires_at: source
                .descriptor
                .expires_at
                .as_option()
                .and_then(proto_ts_to_offset),
            session_expires_at: None,
            allow_private_upstream: source.allow_private_upstream,
            timeout_profile: UpstreamTimeoutProfile::Direct,
            renewal: source.renewal.clone(),
        },
    )
    .await?;
    pending.has_relay_grants = true;
    let mut relayed = source.descriptor.clone();
    relayed.stream_url = minted.url;
    relayed.required_headers.clear();
    relayed.delivery_mode = WireMode::DELIVERY_MODE_DIRECT_STREAM.into();
    relayed.expires_at = Some(chrono_to_proto_ts(minted.expires_at)).into();
    if audience == GrantAudience::Internal {
        relayed.session_id.clear();
    }
    Ok(relayed)
}

fn container_content_type(container: &str) -> Option<String> {
    let mime = match normalize_container(container).as_str() {
        "mp4" | "fmp4" => "video/mp4",
        "mkv" => "video/x-matroska",
        "webm" => "video/webm",
        "ts" | "mpegts" => "video/mp2t",
        _ => return None,
    };
    Some(mime.to_owned())
}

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
        spec.bit_depth = self.release.bit_depth;
        spec.audio_channels = self.release.audio_channels;
        spec.hdr_profile = self
            .release
            .compatible_hdr(&spec.hdr_profile, &self.profile.hdr_profiles)
            .to_owned();
        spec
    }

    pub async fn deliver(
        &self,
        source: &OpenedSource,
        worker_input: Option<&MediaStreamDescriptor>,
        pending: &mut PendingPlayback,
        decisions: &mut Vec<FallbackDecisionRecord>,
        allow_video_transcode_this_pass: bool,
    ) -> Result<
        (
            MediaStreamDescriptor,
            FallbackTraceRecord,
            ResolvePlaybackResponse,
        ),
        DeliverError,
    > {
        let spec = self.spec(&source.descriptor);
        let err = match negotiate_delivery_with_options(
            &spec,
            self.profile,
            self.policy,
            None,
            decisions.clone(),
            OffsetDateTime::now_utc(),
            false,
        ) {
            Ok(trace) => {
                let direct = mint_stream_grant(self.state, pending, source, GrantAudience::Public)
                    .await
                    .map_err(DeliverError::Failed)?;
                return Ok((direct, trace, ResolvePlaybackResponse::default()));
            }
            Err(e) => e,
        };
        let workers = self.state.plugins.by_category("playback_transform");
        if workers.is_empty() {
            return Err(DeliverError::Failed(err.to_string()));
        }

        // Short-circuit immediately when verified/known stream facts violate policy so
        // no worker capability RPC, relay grant, or StartTransformSession slot is wasted.
        if let Some(policy_reason) = delivery_policy_rejection(&spec, self.profile, self.policy) {
            tracing::info!(
                source_plugin = %self.plugin,
                reason = %policy_reason,
                "short-circuiting policy-incompatible candidate before transform RPC"
            );
            decisions.push(FallbackDecisionRecord {
                step: "transform_policy".into(),
                candidate_id: self.plugin.to_owned(),
                outcome: "rejected".into(),
                reason: policy_reason.clone(),
            });
            return Err(DeliverError::Failed(policy_reason));
        }

        // Workers fetch exclusively through an authorized internal `/media/` ticket.
        let owned_worker_input;
        let internal_source = match worker_input {
            Some(existing) => existing,
            None => {
                owned_worker_input =
                    mint_stream_grant(self.state, pending, source, GrantAudience::Internal)
                        .await
                        .map_err(DeliverError::Failed)?;
                &owned_worker_input
            }
        };

        let mut saw_deferred_video_transcode = false;
        let mut last_worker_rejection: Option<String> = None;
        for entry in workers {
            let plugin = &entry.config.id;
            let reject = |reason: &str| FallbackDecisionRecord {
                step: "transform_worker".into(),
                candidate_id: plugin.clone(),
                outcome: "rejected".into(),
                reason: reason.into(),
            };
            let Ok(Worker {
                snapshot: worker, ..
            }) = capabilities(self.state, plugin, None).await
            else {
                decisions.push(reject("worker capabilities unavailable"));
                continue;
            };
            let mut trace = match negotiate_delivery_with_options(
                &spec,
                self.profile,
                self.policy,
                Some(&worker),
                decisions.clone(),
                OffsetDateTime::now_utc(),
                allow_video_transcode_this_pass,
            ) {
                Ok(trace) => trace,
                Err(e) => {
                    if !allow_video_transcode_this_pass
                        && self.policy.allow_video_transcode
                        && worker
                            .supported_modes
                            .contains(&DeliveryMode::VideoTranscode)
                    {
                        saw_deferred_video_transcode = true;
                        decisions.push(FallbackDecisionRecord {
                            step: "video_transcode".into(),
                            candidate_id: plugin.clone(),
                            outcome: "deferred".into(),
                            reason: "deferring video transcode until compatible alternatives are checked"
                                .into(),
                        });
                    } else {
                        decisions.push(reject(&e.to_string()));
                    }
                    continue;
                }
            };
            let mut limits = limits(&worker, self.policy);
            limits.allow_video_transcode &= allow_video_transcode_this_pass;
            // The wire descriptor has no depth or channel fields. Never let a
            // worker copy a known incompatible track on its own probe.
            if spec.exceeds_depth(self.profile) {
                limits.allow_lossless_remux = false;
                limits.allow_audio_transcode = false;
            }
            if spec.exceeds_channels(self.profile) {
                limits.allow_lossless_remux = false;
            }
            if !limits.allow_lossless_remux
                && !limits.allow_audio_transcode
                && !limits.allow_video_transcode
            {
                let reason = delivery_policy_rejection(&spec, self.profile, self.policy)
                    .unwrap_or_else(|| "no transform mode permitted by policy limits".into());
                tracing::info!(
                    transform_worker = %plugin,
                    source_plugin = %self.plugin,
                    reason = %reason,
                    "skipping transform worker before StartTransformSession"
                );
                decisions.push(reject(&reason));
                last_worker_rejection = Some(reason);
                continue;
            }
            let request = StartTransformSessionRequest {
                source_stream: Some(internal_source.clone()).into(),
                client: Some(self.client.clone()).into(),
                limits: Some(limits.clone()).into(),
                ..Default::default()
            };
            let response = match pending.start_transform(plugin, request).await {
                Ok(response) => response,
                Err(rejection) => {
                    let reason = rejection.format_reason();
                    tracing::warn!(
                        transform_worker = %plugin,
                        source_plugin = %self.plugin,
                        error_code = %rejection.code,
                        error_detail = %rejection.detail,
                        "transform session startup rejected"
                    );
                    decisions.push(reject(&reason));
                    last_worker_rejection = Some(reason);
                    continue;
                }
            };
            let Some((raw_stream, mode)) =
                validated(&response, &limits, internal_source, self.client)
            else {
                decisions.push(reject("invalid transform output"));
                return Err(DeliverError::Failed(
                    "worker did not return a policy-compliant output".into(),
                ));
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
            let raw_stream_url = raw_stream.stream_url.clone();
            let worker_expires = raw_stream
                .expires_at
                .as_option()
                .and_then(proto_ts_to_offset);
            let Some(validated_assets) = assets(
                response,
                plugin,
                &raw_stream_url,
                &internal_source.stream_url,
            ) else {
                decisions.push(reject("invalid worker assets"));
                return Err(DeliverError::Failed(
                    "worker returned invalid media assets".into(),
                ));
            };
            let minted = issue_grant(
                self.state,
                GrantRequest {
                    session_id: pending.id.id,
                    kind: TicketKind::Stream,
                    audience: GrantAudience::Public,
                    upstream_url: raw_stream_url,
                    upstream_headers: raw_stream
                        .required_headers
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect(),
                    content_type: container_content_type(&raw_stream.container),
                    content_length: (raw_stream.size_bytes > 0).then_some(raw_stream.size_bytes),
                    // Progressive transform outputs accept bounded Range requests while writing
                    // and full byte-range seeks once finalized; forward Range through media-relay.
                    supports_byte_range: raw_stream.supports_byte_range
                        || !normalize_container(&raw_stream.container).eq_ignore_ascii_case("hls"),
                    upstream_expires_at: worker_expires,
                    session_expires_at: None,
                    allow_private_upstream: true,
                    timeout_profile: UpstreamTimeoutProfile::ProgressiveTransform,
                    renewal: None,
                },
            )
            .await
            .map_err(DeliverError::Failed)?;
            pending.has_relay_grants = true;
            let mut relayed_stream = raw_stream;
            relayed_stream.stream_url = minted.url;
            relayed_stream.required_headers.clear();
            relayed_stream.expires_at = Some(chrono_to_proto_ts(minted.expires_at)).into();
            let Some(relayed_assets) = relay_assets(
                self.state,
                pending,
                validated_assets,
                Some(minted.expires_at),
            )
            .await
            else {
                decisions.push(reject("failed relaying worker assets"));
                return Err(DeliverError::Failed(
                    "failed issuing relay grants for worker assets".into(),
                ));
            };
            return Ok((relayed_stream, trace, relayed_assets));
        }
        if saw_deferred_video_transcode {
            return Err(DeliverError::DeferredVideoTranscode);
        }
        let message = match last_worker_rejection {
            Some(reason) => format!(
                "no configured worker could deliver this stream under the current policy: {reason}"
            ),
            None => {
                "no configured worker could deliver this stream under the current policy".into()
            }
        };
        Err(DeliverError::Failed(message))
    }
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
        max_video_bitrate_kbps: policy.max_video_bitrate_kbps,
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
        bit_depth: None,
        audio_channels: None,
        supports_direct_redirect: stream.delivery_mode == WireMode::DELIVERY_MODE_DIRECT_REDIRECT,
    }
}

#[cfg(test)]
mod tests;
