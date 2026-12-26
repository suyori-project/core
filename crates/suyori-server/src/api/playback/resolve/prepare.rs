//! Trace persistence and response preparation for resolved playback sessions.

use suyori_contracts::connectrpc::ConnectError;
use suyori_contracts::suyori::api::v1::ResolvePlaybackResponse;
use suyori_domain::playback::{
    DeliveryMode, FallbackDecisionRecord, FallbackTraceRecord, RankedCandidate,
};
use time::OffsetDateTime;
use uuid::Uuid;

use super::super::super::conversions::{proto_ts_to_offset, trace_to_proto};
use super::super::cleanup::PendingPlayback;
use super::super::enrichment::{self, SelectionHints};
use super::super::options;
use super::failover::{Attempt, Opened};
use crate::state::CoreState;
use crate::store::ProfileRecord;

pub(super) struct Trace<'a> {
    pub state: &'a CoreState,
    pub profile: Uuid,
    pub media: Uuid,
}

impl Trace<'_> {
    pub(super) async fn save(&self, trace: FallbackTraceRecord) -> Result<(), ConnectError> {
        self.state
            .store
            .record_trace(
                Some(self.profile),
                Some(self.media),
                trace,
                &crate::runtime::notices::targets(self.state),
            )
            .await
            .map_err(|_| ConnectError::internal("playback trace persistence failed"))
    }

    pub(super) async fn failure<T>(
        &self,
        mut decisions: Vec<FallbackDecisionRecord>,
        source: &str,
        reason: &'static str,
        error: ConnectError,
    ) -> Result<T, ConnectError> {
        decisions.push(FallbackDecisionRecord {
            step: "resolution".into(),
            candidate_id: String::new(),
            outcome: "rejected".into(),
            reason: reason.into(),
        });
        self.save(FallbackTraceRecord {
            trace_id: Uuid::now_v7(),
            selected_mode: DeliveryMode::Unavailable,
            selected_source_plugin_id: source.to_owned(),
            transform_worker_plugin_id: String::new(),
            selected_hw_accel: "none".into(),
            decisions,
            evaluated_at: OffsetDateTime::now_utc(),
        })
        .await?;
        Err(error)
    }
}

pub(super) struct Prepared {
    pub response: ResolvePlaybackResponse,
    pub trace: FallbackTraceRecord,
    pub expires: OffsetDateTime,
}

impl Attempt<'_> {
    pub(super) async fn prepare(
        &self,
        opened: Opened,
        pending: &mut PendingPlayback,
        profile: &ProfileRecord,
        ranked: &[&RankedCandidate],
        chosen: &RankedCandidate,
    ) -> Prepared {
        let Opened {
            original_size,
            mut stream,
            trace,
            mut response,
            preview,
        } = opened;
        let expires = stream
            .expires_at
            .as_option()
            .and_then(proto_ts_to_offset)
            .unwrap_or_else(|| {
                OffsetDateTime::now_utc()
                    + time::Duration::seconds(crate::relay::DEFAULT_PLAYBACK_SESSION_LEASE_SECS)
            });
        stream.session_id = pending.id.id.to_string();
        response.primary_stream = Some(stream).into();
        response
            .selected_option_id
            .clone_from(&chosen.candidate.candidate_id);
        response.alternative_options = options::choices(ranked.iter().copied(), self.candidates);
        response.fallback_options = response
            .alternative_options
            .iter()
            .filter(|o| o.option_id != response.selected_option_id)
            .cloned()
            .collect();
        response.trace = Some(trace_to_proto(&trace)).into();
        let hints = SelectionHints {
            refs: self.refs,
            candidates: self.candidates,
            chosen,
            original_size,
        };
        enrichment::register_storage_sidecars(self.state, &hints, pending, &mut response).await;
        let (remote_enrichment, ready_preview) = tokio::join!(
            enrichment::fetch_remote(self.state, profile, &hints),
            async {
                match preview {
                    Some(task) => task.wait().await,
                    None => None,
                }
            },
        );
        enrichment::apply_remote(remote_enrichment, pending, &mut response);
        if let Some(ready) = ready_preview {
            response.trickplay = ready.finalize(self.state, pending).await.into();
        }
        Prepared {
            response,
            trace,
            expires,
        }
    }
}

/// Tracks bounded failover attempts and the shared wall-clock resolution deadline.
pub(super) struct FailoverBudget {
    pub max_attempts: usize,
    pub attempts_used: usize,
    pub deadline_ms: u64,
    pub deadline: tokio::time::Instant,
    pub deadline_exceeded: bool,
    pub budget_exceeded: bool,
}

impl FailoverBudget {
    pub(super) fn new(max_attempts: u32, deadline_ms: u64) -> Self {
        Self {
            max_attempts: max_attempts.max(1) as usize,
            attempts_used: 0,
            deadline_ms,
            deadline: tokio::time::Instant::now()
                + std::time::Duration::from_millis(deadline_ms.max(100)),
            deadline_exceeded: false,
            budget_exceeded: false,
        }
    }

    pub(super) fn can_attempt(
        &mut self,
        candidate_id: &str,
        decisions: &mut Vec<FallbackDecisionRecord>,
    ) -> bool {
        if self.attempts_used >= self.max_attempts {
            self.budget_exceeded = true;
            decisions.push(FallbackDecisionRecord {
                step: "failover_budget".into(),
                candidate_id: candidate_id.to_owned(),
                outcome: "rejected".into(),
                reason: format!("reached max_failover_attempts ({})", self.max_attempts),
            });
            return false;
        }
        if tokio::time::Instant::now() >= self.deadline {
            self.deadline_exceeded = true;
            decisions.push(FallbackDecisionRecord {
                step: "resolution_deadline".into(),
                candidate_id: candidate_id.to_owned(),
                outcome: "rejected".into(),
                reason: format!("exceeded resolution_deadline_ms ({})", self.deadline_ms),
            });
            return false;
        }
        true
    }

    pub(super) fn record_timeout(
        &mut self,
        candidate_id: &str,
        prefix: &str,
        decisions: &mut Vec<FallbackDecisionRecord>,
    ) {
        self.deadline_exceeded = true;
        decisions.push(FallbackDecisionRecord {
            step: "resolution_deadline".into(),
            candidate_id: candidate_id.to_owned(),
            outcome: "rejected".into(),
            reason: format!(
                "{prefix} exceeded resolution_deadline_ms ({})",
                self.deadline_ms
            ),
        });
    }
}

pub(super) fn record_initial_selection(
    candidate_id: &str,
    preferred: bool,
    worker: bool,
    decisions: &mut Vec<FallbackDecisionRecord>,
) {
    let (step, reason) = if preferred {
        (
            "preferred_option",
            "try the viewer's preferred option first",
        )
    } else if !worker {
        (
            "direct_play_preference",
            "try a directly playable option before an unavailable transform",
        )
    } else {
        (
            "alternative_candidate",
            "prefer compatible alternative release over last-resort video transcode",
        )
    };
    decisions.push(FallbackDecisionRecord {
        step: step.into(),
        candidate_id: candidate_id.to_owned(),
        outcome: "selected".into(),
        reason: reason.into(),
    });
}

const COMPLETED_RESUME_RATIO: f64 = 0.85;

/// Load the profile's saved resume position in seconds for the target media/episode
/// as a warm-start hint for `StartTransformSessionRequest`, returning `0.0` when no
/// applicable in-progress position exists or the episode/title is already completed.
pub(super) async fn saved_resume_position(
    state: &CoreState,
    profile_id: Uuid,
    media_id: Uuid,
    episode_id: Option<Uuid>,
) -> f64 {
    let Ok(progress) = state.store.load_entry_progress(profile_id, media_id).await else {
        return 0.0;
    };
    if let Some(ep_id) = episode_id
        && progress.watched_episode_ids.contains(&ep_id)
    {
        return 0.0;
    }
    let Some(record) = progress
        .episode_progress
        .iter()
        .find(|rec| rec.canonical_episode_id == episode_id)
    else {
        return 0.0;
    };
    if !record.position_seconds.is_finite() || record.position_seconds <= 0.0 {
        return 0.0;
    }
    if record.duration_seconds.is_finite()
        && record.duration_seconds > 0.0
        && (record.position_seconds >= record.duration_seconds
            || (record.position_seconds / record.duration_seconds) >= COMPLETED_RESUME_RATIO)
    {
        return 0.0;
    }
    record.position_seconds
}

pub(super) fn terminal_error(
    deadline_exceeded: bool,
    recovering: bool,
    last: super::failover::Rejection,
) -> ConnectError {
    use super::failover::Rejection;
    if deadline_exceeded {
        return ConnectError::deadline_exceeded("playback resolution deadline exceeded");
    }
    match last {
        Rejection::Source if recovering => super::recovery::exhausted(),
        Rejection::Guardrail | Rejection::Delivery | Rejection::DeferredVideoTranscode => {
            ConnectError::failed_precondition("no compatible delivery path for ranked options")
        }
        Rejection::Source => ConnectError::unavailable("sources failed to deliver a stream"),
        Rejection::Cleanup => ConnectError::unavailable("upstream session release pending"),
    }
}
