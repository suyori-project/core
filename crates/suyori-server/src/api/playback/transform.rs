//! Choose direct `/media/` relay delivery or open a real transform on a compatible worker.

mod assets;
mod rejection;
mod relay;
mod validate;
mod worker;
use assets::{assets, relay_assets};
pub(super) use rejection::TransformRejection;
use relay::container_content_type;
pub(super) use relay::mint_stream_grant;
use suyori_config::DeliveryPolicyConfig;
use suyori_contracts::suyori::api::v1::ResolvePlaybackResponse;
use suyori_contracts::suyori::common::v1::ClientCapabilities;
#[cfg(test)]
use suyori_contracts::suyori::common::v1::{DeliveryMode as WireMode, HdrProfile};
use suyori_contracts::suyori::plugin::v1::{MediaStreamDescriptor, StartTransformSessionRequest};
#[cfg(test)]
use suyori_contracts::suyori::plugin::v1::{StartTransformSessionResponse, TransformPolicyLimits};
use suyori_domain::playback::{
    ClientProfile, FallbackDecisionRecord, FallbackTraceRecord, StreamSpec,
    TransformWorkerSnapshot, delivery_policy_rejection, negotiate_delivery_with_options,
    worker_can_video_transcode,
};
use time::OffsetDateTime;
use validate::{WorkerLimitDecision, mode, resolve_worker_limits, stream_spec, validated};
pub(super) use validate::{canonical_codec, hdr_name};
pub(super) use worker::{Worker, capabilities};

use crate::api::conversions::proto_ts_to_offset;
use crate::registry::chrono_to_proto_ts;
use crate::relay::{GrantAudience, GrantRequest, TicketKind, UpstreamTimeoutProfile, issue_grant};
use crate::state::CoreState;

use super::cleanup::PendingPlayback;
use super::helpers::normalize_container;
use super::source::OpenedSource;

/// Reason a candidate could not be delivered during the current pass.
pub(super) enum DeliverError {
    /// Only Tier 6 (last-resort video transcode) is viable, deferred until Tier 5 alternatives run.
    DeferredVideoTranscode,
    /// No permitted direct or transform path succeeded.
    Failed(String),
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
            let defer_video_transcode = |reason: &str| FallbackDecisionRecord {
                step: "video_transcode".into(),
                candidate_id: plugin.clone(),
                outcome: "deferred".into(),
                reason: reason.into(),
            };
            let Ok(Worker {
                snapshot: worker, ..
            }) = capabilities(self.state, plugin, None).await
            else {
                decisions.push(reject("worker capabilities unavailable"));
                continue;
            };
            let can_defer_video = !allow_video_transcode_this_pass
                && worker_can_video_transcode(&worker, self.policy);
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
                    if can_defer_video {
                        saw_deferred_video_transcode = true;
                        decisions.push(defer_video_transcode(
                            "deferring video transcode until compatible alternatives are checked",
                        ));
                    } else {
                        decisions.push(reject(&e.to_string()));
                    }
                    continue;
                }
            };
            let limits = match resolve_worker_limits(
                &worker,
                self.policy,
                &spec,
                self.profile,
                allow_video_transcode_this_pass,
            ) {
                WorkerLimitDecision::Proceed(limits) => limits,
                WorkerLimitDecision::DeferVideoTranscode => {
                    saw_deferred_video_transcode = true;
                    tracing::info!(
                        transform_worker = %plugin,
                        source_plugin = %self.plugin,
                        "deferring video-transcode-only candidate before StartTransformSession"
                    );
                    decisions.push(defer_video_transcode(
                        "deferring video transcode until compatible alternatives are checked",
                    ));
                    continue;
                }
                WorkerLimitDecision::Reject(reason) => {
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
            };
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
                    if can_defer_video && rejection.is_video_transcode_disallowed() {
                        saw_deferred_video_transcode = true;
                        tracing::info!(
                            transform_worker = %plugin,
                            source_plugin = %self.plugin,
                            error_code = %rejection.code,
                            error_detail = %rejection.detail,
                            "deferring video-transcode-only candidate to Tier-6 pass"
                        );
                        decisions.push(defer_video_transcode(&format!(
                            "deferring video transcode until compatible alternatives are checked ({reason})"
                        )));
                        continue;
                    }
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

#[cfg(test)]
mod tests;
