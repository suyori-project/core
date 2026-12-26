//! Only one candidate owns open provider resources at a time.

use std::sync::Arc;
use suyori_contracts::suyori::api::v1::ResolvePlaybackResponse;
use suyori_contracts::suyori::common::v1::ClientCapabilities;
use suyori_contracts::suyori::plugin::v1::MediaStreamDescriptor;
use suyori_domain::playback::{
    ClientProfile, DeliveryMode, FallbackDecisionRecord, FallbackTraceRecord, PlaybackPolicy,
    RankedCandidate, StreamSpec,
};

use super::super::cleanup::PendingPlayback;
use super::super::discovery::{Candidates, Refs};
use super::super::inspection;
use super::super::source::{self, OpenedSource};
use super::super::transform::{DeliverError, Delivery};
use crate::state::CoreState;

pub(super) struct Attempt<'a> {
    pub state: &'a Arc<CoreState>,
    pub candidates: &'a Candidates,
    pub refs: &'a Refs,
    pub policy: &'a PlaybackPolicy,
    pub capabilities: &'a ClientCapabilities,
    pub client: &'a ClientProfile,
    pub start_position_seconds: f64,
}

pub(super) struct Opened {
    pub original_size: u64,
    pub stream: MediaStreamDescriptor,
    pub trace: FallbackTraceRecord,
    pub response: ResolvePlaybackResponse,
    pub preview: Option<inspection::PendingPreview>,
}

#[derive(Clone, Copy, PartialEq)]
pub(super) enum Rejection {
    Guardrail,
    Source,
    Delivery,
    DeferredVideoTranscode,
    Cleanup,
}

impl Attempt<'_> {
    pub async fn open(
        &self,
        chosen: &mut RankedCandidate,
        pending: &mut PendingPlayback,
        decisions: &mut Vec<FallbackDecisionRecord>,
        allow_video_transcode_this_pass: bool,
    ) -> Result<Opened, Rejection> {
        let source = source::open(
            self.state,
            self.candidates,
            self.refs,
            chosen,
            &self.policy.ranking,
            &self.policy.delivery,
            &mut pending.resources,
        )
        .await;
        let failure = match self
            .deliver(
                chosen,
                source,
                pending,
                decisions,
                allow_video_transcode_this_pass,
            )
            .await
        {
            Ok(opened) => return Ok(opened),
            Err(failure) => failure,
        };
        let record = |step: &str, outcome: &str, reason: String| FallbackDecisionRecord {
            step: step.into(),
            candidate_id: chosen.candidate.candidate_id.clone(),
            outcome: outcome.into(),
            reason,
        };
        let has_handles =
            pending.resources.source.is_some() || pending.resources.transform.is_some();
        if !pending.rollback().await {
            decisions.push(record(
                "release_session",
                "pending",
                "upstream cleanup pending".into(),
            ));
            return Err(Rejection::Cleanup);
        }
        if has_handles {
            decisions.push(record(
                "release_session",
                "released",
                "released opened provider sessions".into(),
            ));
        }
        Err(failure)
    }

    pub async fn deliver(
        &self,
        chosen: &mut RankedCandidate,
        source: Result<OpenedSource, ()>,
        pending: &mut PendingPlayback,
        decisions: &mut Vec<FallbackDecisionRecord>,
        allow_video_transcode_this_pass: bool,
    ) -> Result<Opened, Rejection> {
        let plugin = chosen.candidate.source_plugin_id.clone();
        let option = chosen.candidate.candidate_id.clone();
        let record = |step: &str, outcome: &str, reason: String| FallbackDecisionRecord {
            step: step.into(),
            candidate_id: option.clone(),
            outcome: outcome.into(),
            reason,
        };
        let failure = match source {
            Err(()) => {
                decisions.push(record(
                    "resolve_stream",
                    "rejected",
                    format!("stream unavailable from {plugin}"),
                ));
                Rejection::Source
            }
            Ok(mut source) => {
                if !inspection::live(&source.descriptor) {
                    return Err(Rejection::Source);
                }
                decisions.push(record(
                    "resolve_stream",
                    "opened",
                    format!("stream opened by {plugin}"),
                ));
                let inspection = inspection::Inspection {
                    state: self.state,
                    candidates: self.candidates,
                    refs: self.refs,
                    policy: self.policy,
                    client: self.client,
                };
                let predicted = chosen.total_score;
                let Ok((worker, worker_input)) =
                    inspection.refine(pending, chosen, &mut source).await
                else {
                    decisions.push(record(
                        "guardrail",
                        "rejected",
                        "inspected stream excluded by the ranking policy".into(),
                    ));
                    return Err(Rejection::Guardrail);
                };
                if !inspection::live(&source.descriptor) {
                    return Err(Rejection::Source);
                }
                if predicted != chosen.total_score {
                    decisions.push(record(
                        "inspection",
                        "updated",
                        format!(
                            "measured score {} (predicted {:?})",
                            chosen.total_score, chosen.predicted_mode
                        ),
                    ));
                }
                let delivery = Delivery {
                    state: self.state,
                    client: self.capabilities,
                    profile: self.client,
                    policy: &self.policy.delivery,
                    plugin: &plugin,
                    release: &chosen.parsed,
                    start_position_seconds: self.start_position_seconds,
                };
                match delivery
                    .deliver(
                        &source,
                        worker_input.as_ref(),
                        pending,
                        decisions,
                        allow_video_transcode_this_pass,
                    )
                    .await
                {
                    Ok((stream, trace, response)) => {
                        if !inspection::live(&stream) {
                            return Err(Rejection::Source);
                        }
                        let preview = if matches!(
                            trace.selected_mode,
                            DeliveryMode::DirectStream | DeliveryMode::DirectRedirect
                        ) {
                            match worker {
                                Some(worker) => {
                                    inspection::start_preview(
                                        self.state,
                                        worker,
                                        &source,
                                        worker_input.as_ref(),
                                        pending,
                                    )
                                    .await
                                }
                                None => None,
                            }
                        } else {
                            None
                        };
                        return Ok(Opened {
                            original_size: source.descriptor.size_bytes,
                            stream,
                            trace,
                            response,
                            preview,
                        });
                    }
                    Err(DeliverError::DeferredVideoTranscode) => Rejection::DeferredVideoTranscode,
                    Err(DeliverError::Failed(reason)) => {
                        record_negotiation_failure(
                            &delivery.spec(&source.descriptor),
                            self.client,
                            decisions,
                            &reason,
                        );
                        Rejection::Delivery
                    }
                }
            }
        };
        Err(failure)
    }
}

pub(super) fn select_candidate_index(
    ranked: &[RankedCandidate],
    preferred_option_id: Option<&str>,
    has_transform_worker: bool,
) -> usize {
    let explicit_pref = preferred_option_id.map(str::trim).filter(|s| !s.is_empty());
    if let Some(pref) = explicit_pref
        && let Some(idx) = ranked.iter().position(|r| r.candidate.candidate_id == pref)
    {
        return idx;
    }

    if !has_transform_worker
        && explicit_pref.is_none()
        && let Some(idx) = ranked.iter().position(|r| {
            matches!(
                r.predicted_mode,
                DeliveryMode::DirectRedirect | DeliveryMode::DirectStream
            )
        })
    {
        return idx;
    }

    if has_transform_worker
        && explicit_pref.is_none()
        && ranked
            .first()
            .is_some_and(|r| r.predicted_mode == DeliveryMode::VideoTranscode)
        && let Some(idx) = ranked
            .iter()
            .position(|r| r.predicted_mode != DeliveryMode::VideoTranscode)
    {
        return idx;
    }

    0
}

pub(super) fn candidate_order(
    ranked: &[RankedCandidate],
    first: usize,
    has_explicit_pref: bool,
) -> Vec<usize> {
    if has_explicit_pref {
        let mut order = Vec::with_capacity(ranked.len());
        order.push(first);
        order.extend(
            (0..ranked.len()).filter(|&i| {
                i != first && ranked[i].predicted_mode != DeliveryMode::VideoTranscode
            }),
        );
        order.extend(
            (0..ranked.len()).filter(|&i| {
                i != first && ranked[i].predicted_mode == DeliveryMode::VideoTranscode
            }),
        );
        return order;
    }
    let mut order = Vec::with_capacity(ranked.len());
    order.push(first);
    order.extend(
        (0..ranked.len())
            .filter(|&i| i != first && ranked[i].predicted_mode != DeliveryMode::VideoTranscode),
    );
    order.extend(
        (0..ranked.len())
            .filter(|&i| i != first && ranked[i].predicted_mode == DeliveryMode::VideoTranscode),
    );
    order
}

/// Whether video transcoding may be used during the Tier-5 pass for `order[pos]`.
///
/// Withholds video transcoding while failover budget remains and either a later
/// candidate may play without video transcoding or a higher-ranked candidate is
/// already deferred for Tier 6, so higher-fidelity and higher-ranked options win.
pub(super) fn allow_video_transcode_for_attempt(
    order: &[usize],
    pos: usize,
    ranked: &[RankedCandidate],
    preferred_first: bool,
    attempts_used: usize,
    max_attempts: usize,
    deferred: &[usize],
) -> bool {
    let Some(&index) = order.get(pos) else {
        return false;
    };
    let is_explicit_pref = preferred_first && pos == 0;
    let has_more_budget = attempts_used + 1 < max_attempts;
    let remaining_higher_fidelity = has_more_budget
        && order
            .get(pos + 1..)
            .unwrap_or_default()
            .iter()
            .any(|&i| ranked[i].predicted_mode != DeliveryMode::VideoTranscode);
    let has_higher_ranked_deferred = has_more_budget && deferred.iter().any(|&d| d < index);
    is_explicit_pref || (!remaining_higher_fidelity && !has_higher_ranked_deferred)
}

pub(super) fn record_negotiation_failure(
    spec: &StreamSpec,
    client: &ClientProfile,
    decisions: &mut Vec<FallbackDecisionRecord>,
    error_reason: &str,
) {
    let container_ok = client
        .direct_containers
        .iter()
        .any(|c| c.eq_ignore_ascii_case(&spec.container));
    let hdr_ok = client
        .hdr_profiles
        .iter()
        .any(|h| h.eq_ignore_ascii_case(&spec.hdr_profile))
        || (client.supports_tone_mapping
            && !spec.hdr_profile.is_empty()
            && spec.hdr_profile != "unknown");
    let height_ok = client.max_height == 0 || spec.height <= client.max_height;
    let video_ok = (client
        .video_codecs
        .iter()
        .any(|v| v.eq_ignore_ascii_case(&spec.video_codec))
        && !spec.exceeds_depth(client)
        || client
            .supplemental_video_codecs
            .iter()
            .any(|v| v.eq_ignore_ascii_case(&spec.video_codec)))
        && hdr_ok
        && height_ok;
    let audio_ok = (client
        .audio_codecs
        .iter()
        .any(|a| a.eq_ignore_ascii_case(&spec.audio_codec))
        && !spec.exceeds_channels(client))
        || client
            .supplemental_audio_codecs
            .iter()
            .any(|a| a.eq_ignore_ascii_case(&spec.audio_codec));

    decisions.push(FallbackDecisionRecord {
        step: "direct_play".into(),
        candidate_id: spec.source_plugin_id.clone(),
        outcome: "skipped".into(),
        reason: format!(
            "incompatible client: container_ok={container_ok}, video_ok={video_ok}, audio_ok={audio_ok}, hdr_ok={hdr_ok}, height_ok={height_ok}"
        ),
    });
    decisions.push(FallbackDecisionRecord {
        step: "negotiation".into(),
        candidate_id: spec.source_plugin_id.clone(),
        outcome: "rejected".into(),
        reason: error_reason.to_owned(),
    });
}
