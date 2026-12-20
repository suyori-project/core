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
use super::super::source;
use super::super::transform::Delivery;
use crate::state::CoreState;

pub(super) struct Attempt<'a> {
    pub state: &'a Arc<CoreState>,
    pub candidates: &'a Candidates,
    pub refs: &'a Refs,
    pub policy: &'a PlaybackPolicy,
    pub capabilities: &'a ClientCapabilities,
    pub client: &'a ClientProfile,
}

pub(super) struct Opened {
    pub original_size: u64,
    pub stream: MediaStreamDescriptor,
    pub trace: FallbackTraceRecord,
    pub response: ResolvePlaybackResponse,
}

#[derive(Clone, Copy, PartialEq)]
pub(super) enum Rejection {
    Source,
    Delivery,
    Cleanup,
}

impl Attempt<'_> {
    pub async fn open(
        &self,
        chosen: &RankedCandidate,
        pending: &mut PendingPlayback,
        decisions: &mut Vec<FallbackDecisionRecord>,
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
        let failure = match self.deliver(chosen, source, pending, decisions).await {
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
        chosen: &RankedCandidate,
        source: Result<MediaStreamDescriptor, ()>,
        pending: &mut PendingPlayback,
        decisions: &mut Vec<FallbackDecisionRecord>,
    ) -> Result<Opened, Rejection> {
        let plugin = &chosen.candidate.source_plugin_id;
        let record = |step: &str, outcome: &str, reason: String| FallbackDecisionRecord {
            step: step.into(),
            candidate_id: chosen.candidate.candidate_id.clone(),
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
            Ok(source) => {
                decisions.push(record(
                    "resolve_stream",
                    "opened",
                    format!("stream opened by {plugin}"),
                ));
                let delivery = Delivery {
                    state: self.state,
                    client: self.capabilities,
                    profile: self.client,
                    policy: &self.policy.delivery,
                    plugin,
                    release: &chosen.parsed,
                };
                match delivery
                    .deliver(&source, &mut pending.resources, decisions)
                    .await
                {
                    Ok((stream, trace, response)) => {
                        return Ok(Opened {
                            original_size: source.size_bytes,
                            stream,
                            trace,
                            response,
                        });
                    }
                    Err(reason) => {
                        record_negotiation_failure(
                            &delivery.spec(&source),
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

    0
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
        .any(|h| h.eq_ignore_ascii_case(&spec.hdr_profile));
    let height_ok = client.max_height == 0 || spec.height <= client.max_height;
    let video_ok = client
        .video_codecs
        .iter()
        .any(|v| v.eq_ignore_ascii_case(&spec.video_codec))
        && hdr_ok
        && height_ok;
    let audio_ok = client
        .audio_codecs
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
