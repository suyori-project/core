//! Discover, rank, open, enrich and commit a playback session.

mod acquisition;
mod failover;
mod recovery;
use super::options;
use crate::store::ProfileRecord;
pub(super) use recovery::report_failure;
use std::collections::BTreeSet;
use suyori_contracts::suyori::common::v1::ClientCapabilities;
use suyori_domain::playback::{PlaybackPolicy, RankedCandidate};
#[cfg(test)]
mod tests;

use std::sync::Arc;
use suyori_contracts::connectrpc::{ConnectError, RequestContext, Response, ServiceResult};
use suyori_contracts::suyori::api::v1::{ResolvePlaybackRequest, ResolvePlaybackResponse};
use suyori_domain::playback::{DeliveryMode, FallbackDecisionRecord, FallbackTraceRecord};
use time::OffsetDateTime;
use uuid::Uuid;

use super::super::conversions::{proto_ts_to_offset, trace_to_proto};
use super::cleanup::PendingPlayback;
use super::enrichment::{SelectionHints, enrich};
use super::selection::{Selection, Target};

use crate::auth_ctx::{require_caller, require_owned_profile};
use crate::state::CoreState;
use crate::store::playback_pg::PlaybackContext;
use failover::{Attempt, Opened, Rejection, select_candidate_index};

struct Trace<'a> {
    state: &'a CoreState,
    profile: Uuid,
    media: Uuid,
}

impl Trace<'_> {
    async fn save(&self, trace: FallbackTraceRecord) -> Result<(), ConnectError> {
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

    async fn failure<T>(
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

pub(super) async fn resolve_playback_impl(
    state: &Arc<CoreState>,
    ctx: RequestContext,
    req: ResolvePlaybackRequest,
) -> ServiceResult<ResolvePlaybackResponse> {
    let caller = require_caller(state, &ctx).await?;
    let profile = require_owned_profile(state, &caller, &req.profile_id).await?;
    let excluded = recovery::validate(&req.exclude_option_ids, req.preferred_option_id.as_deref())?;
    if (req.acquire_uncached || req.acquisition_session_id.is_some())
        && req.client.as_option().is_none()
    {
        return Err(ConnectError::invalid_argument(
            "client is required for acquisition",
        ));
    }
    let target = Target::load(state, &req.canonical_media_id, &req.canonical_episode_id).await?;
    let media_id = target.media.canonical_id;
    let trace_store = Trace {
        state,
        profile: profile.profile_id,
        media: media_id,
    };
    let capabilities = req.client.as_option().cloned().unwrap_or_default();

    let policy = match options::policy(state, &ctx, &profile, &capabilities) {
        Ok(policy) => policy,
        Err(error) => {
            return trace_store
                .failure(Vec::new(), "", "incompatible playback policies", error)
                .await;
        }
    };

    let session = Session {
        state: state.clone(),
        profile,
        target,
        policy,
        capabilities,
        excluded,
    };
    let response = if req.acquire_uncached || req.acquisition_session_id.is_some() {
        session.acquire(req).await?
    } else {
        session.play(req, None).await?
    };
    Ok(Response::new(response))
}

struct Session {
    state: Arc<CoreState>,
    profile: ProfileRecord,
    target: Target,
    policy: PlaybackPolicy,
    capabilities: ClientCapabilities,
    excluded: BTreeSet<String>,
}

impl Session {
    fn trace(&self) -> Trace<'_> {
        Trace {
            state: &self.state,
            profile: self.profile.profile_id,
            media: self.target.media.canonical_id,
        }
    }

    fn context(&self, option: &str) -> PlaybackContext {
        PlaybackContext {
            media: self.target.media.canonical_id,
            episode: self.target.episode.as_ref().map(|e| e.canonical_episode_id),
            variant_id: self.policy.variant_id.clone(),
            client: Some(super::capabilities::summary(&self.capabilities)),
            option: option.to_owned(),
            excluded: self.excluded.clone(),
        }
    }

    async fn play(
        mut self,
        req: ResolvePlaybackRequest,
        failure: Option<FallbackDecisionRecord>,
    ) -> Result<ResolvePlaybackResponse, ConnectError> {
        let state = &self.state;
        let profile = &self.profile;
        let policy = &self.policy;
        let capabilities = &self.capabilities;
        let target = &self.target;
        let trace_store = Trace {
            state,
            profile: profile.profile_id,
            media: target.media.canonical_id,
        };
        state.metrics.playback_resolutions_total.inc();
        let Selection {
            candidates,
            refs,
            client,
            mut ranked,
            mut decisions,
        } = target
            .select(
                state,
                profile,
                capabilities,
                policy,
                req.bypass_discovery_cache,
            )
            .await;
        let recovering = failure.is_some() || !self.excluded.is_empty();
        decisions.splice(0..0, failure);
        ranked.retain(|item| {
            let option = &item.candidate.candidate_id;
            if !self.excluded.contains(option) {
                return true;
            }
            decisions.push(FallbackDecisionRecord {
                step: "exclude_option".into(),
                candidate_id: option.clone(),
                outcome: "skipped".into(),
                reason: "excluded by this playback attempt".into(),
            });
            false
        });
        if ranked.is_empty() && recovering {
            return trace_store
                .failure(
                    decisions,
                    "",
                    "no alternatives remain",
                    recovery::exhausted(),
                )
                .await;
        }
        if ranked.is_empty() {
            return trace_store.failure(decisions, "", "no eligible candidates",
            ConnectError::not_found("no playable media candidates matched ranking guardrails for this title/episode")).await;
        }

        let worker = !state.plugins.by_category("playback_transform").is_empty();
        let preferred = req
            .preferred_option_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let first = select_candidate_index(&ranked, preferred, worker);
        if preferred.is_some_and(|id| ranked[first].candidate.candidate_id != id) {
            return trace_store
                .failure(
                    decisions,
                    "",
                    "preferred option unavailable",
                    ConnectError::not_found("preferred option is not available for this profile"),
                )
                .await;
        }
        if preferred.is_some() || first > 0 {
            let (step, reason) = if preferred.is_some() {
                (
                    "preferred_option",
                    "try the viewer's preferred option first",
                )
            } else {
                (
                    "direct_play_preference",
                    "try a directly playable option before an unavailable transform",
                )
            };
            decisions.push(FallbackDecisionRecord {
                step: step.into(),
                candidate_id: ranked[first].candidate.candidate_id.clone(),
                outcome: "selected".into(),
                reason: reason.into(),
            });
        }
        let attempt = Attempt {
            state,
            candidates: &candidates,
            refs: &refs,
            policy,
            capabilities,
            client: &client,
        };
        let mut withheld = BTreeSet::new();
        let mut last = Rejection::Source;
        let mut last_source = String::new();
        for index in std::iter::once(first).chain((0..ranked.len()).filter(|&i| i != first)) {
            let chosen = &mut ranked[index];
            last_source.clone_from(&chosen.candidate.source_plugin_id);
            if first != index {
                decisions.push(FallbackDecisionRecord {
                    step: "failover".into(),
                    candidate_id: chosen.candidate.candidate_id.clone(),
                    outcome: "attempted".into(),
                    reason: format!("trying next ranked option from {last_source}"),
                });
            }
            let mut pending = PendingPlayback::new(state, profile.user_id, profile.profile_id);
            let opened = match attempt.open(chosen, &mut pending, &mut decisions).await {
                Ok(opened) => opened,
                Err(rejection) => {
                    self.excluded.insert(chosen.candidate.candidate_id.clone());
                    if rejection == Rejection::Guardrail {
                        withheld.insert(index);
                    }
                    last = rejection;
                    if last == Rejection::Cleanup {
                        break;
                    }
                    continue;
                }
            };
            let chosen = &ranked[index];
            // Measurements may change scores or reveal a previously unknown
            // hard exclusion. Never offer that file again as a fallback.
            let mut eligible: Vec<_> = ranked
                .iter()
                .enumerate()
                .filter_map(|(i, item)| (!withheld.contains(&i)).then_some(item))
                .collect();
            eligible.sort_by(|a, b| a.preference_order(b));
            let prepared = attempt
                .prepare(opened, &mut pending, profile, &eligible, chosen)
                .await;
            trace_store.save(prepared.trace).await?;
            pending.resources.context = Some(self.context(&chosen.candidate.candidate_id));
            pending.register(prepared.expires).await?;
            return Ok(prepared.response);
        }
        let error = match last {
            Rejection::Source if recovering => recovery::exhausted(),
            Rejection::Guardrail | Rejection::Delivery => {
                ConnectError::failed_precondition("no compatible delivery path for ranked options")
            }
            Rejection::Source => ConnectError::unavailable("sources failed to deliver a stream"),
            Rejection::Cleanup => ConnectError::unavailable("upstream session release pending"),
        };
        trace_store
            .failure(decisions, &last_source, "no candidate delivered", error)
            .await
    }
}

struct Prepared {
    response: ResolvePlaybackResponse,
    trace: FallbackTraceRecord,
    expires: OffsetDateTime,
}

impl Attempt<'_> {
    async fn prepare(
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
        } = opened;
        let expires = stream
            .expires_at
            .as_option()
            .and_then(proto_ts_to_offset)
            .unwrap_or_else(|| OffsetDateTime::now_utc() + time::Duration::hours(4));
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
        enrich(
            self.state,
            profile,
            SelectionHints {
                refs: self.refs,
                candidates: self.candidates,
                chosen,
                original_size,
            },
            pending,
            &mut response,
        )
        .await;
        Prepared {
            response,
            trace,
            expires,
        }
    }
}
