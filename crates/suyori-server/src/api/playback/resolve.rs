//! Discover, rank, open, enrich and commit a playback session.

mod acquisition;
mod failover;
mod prepare;
mod recovery;
use super::options;
use crate::store::ProfileRecord;
pub(super) use recovery::report_failure;
use std::collections::BTreeSet;
use suyori_contracts::suyori::common::v1::ClientCapabilities;
use suyori_domain::playback::PlaybackPolicy;
#[cfg(test)]
mod tests;

use std::sync::Arc;
use suyori_contracts::connectrpc::{ConnectError, RequestContext, Response, ServiceResult};
use suyori_contracts::suyori::api::v1::{ResolvePlaybackRequest, ResolvePlaybackResponse};
#[cfg(test)]
use suyori_domain::playback::DeliveryMode;
use suyori_domain::playback::{FallbackDecisionRecord, RankedCandidate};
#[cfg(test)]
use time::OffsetDateTime;
#[cfg(test)]
use uuid::Uuid;

use super::cleanup::PendingPlayback;
use super::selection::{Selection, Target};

use crate::auth_ctx::{require_caller, require_owned_profile};
use crate::state::CoreState;
use crate::store::playback_pg::PlaybackContext;
use failover::{
    Attempt, Opened, Rejection, allow_video_transcode_for_attempt, candidate_order,
    select_candidate_index,
};
use prepare::{
    FailoverBudget, Trace, record_initial_selection, saved_resume_position, terminal_error,
};

pub(super) async fn resolve_playback_impl(
    state: &Arc<CoreState>,
    ctx: RequestContext,
    req: ResolvePlaybackRequest,
) -> ServiceResult<ResolvePlaybackResponse> {
    let caller = require_caller(state, &ctx).await?;
    let profile = require_owned_profile(state, &caller, &req.profile_id).await?;
    if state.effective_config.config.media_relay.is_none() || state.relay_signer.is_none() {
        return Err(ConnectError::failed_precondition(
            "media_relay must be configured for server-mediated playback delivery",
        ));
    }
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

    async fn finalize_opened(
        &self,
        attempt: &Attempt<'_>,
        opened: Opened,
        pending: &mut PendingPlayback,
        ranked: &[RankedCandidate],
        withheld: &BTreeSet<usize>,
        index: usize,
    ) -> Result<ResolvePlaybackResponse, ConnectError> {
        let chosen = &ranked[index];
        let mut eligible: Vec<_> = ranked
            .iter()
            .enumerate()
            .filter_map(|(i, item)| (!withheld.contains(&i)).then_some(item))
            .collect();
        eligible.sort_by(|a, b| a.preference_order(b));
        let prepared = attempt
            .prepare(opened, pending, &self.profile, &eligible, chosen)
            .await;
        self.trace().save(prepared.trace).await?;
        pending.resources.context = Some(self.context(&chosen.candidate.candidate_id));
        pending.register(prepared.expires).await?;
        Ok(prepared.response)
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
            record_initial_selection(
                &ranked[first].candidate.candidate_id,
                preferred.is_some(),
                worker,
                &mut decisions,
            );
        }
        let start_position_seconds = saved_resume_position(
            state,
            profile.profile_id,
            target.media.canonical_id,
            target.episode.as_ref().map(|e| e.canonical_episode_id),
        )
        .await;
        let attempt = Attempt {
            state,
            candidates: &candidates,
            refs: &refs,
            policy,
            capabilities,
            client: &client,
            start_position_seconds,
        };
        let order = candidate_order(&ranked, first, preferred.is_some());
        let mut budget = FailoverBudget::new(
            policy.delivery.max_failover_attempts,
            policy.delivery.resolution_deadline_ms,
        );
        let mut deferred_video_transcode: Vec<usize> = Vec::new();
        let mut withheld = BTreeSet::new();
        let mut last = Rejection::Source;
        let mut last_source = String::new();

        for (pos, &index) in order.iter().enumerate() {
            if !budget.can_attempt(&ranked[index].candidate.candidate_id, &mut decisions) {
                break;
            }
            let allow_video_transcode = allow_video_transcode_for_attempt(
                &order,
                pos,
                &ranked,
                preferred.is_some(),
                budget.attempts_used,
                budget.max_attempts,
                &deferred_video_transcode,
            );

            let chosen = &mut ranked[index];
            last_source.clone_from(&chosen.candidate.source_plugin_id);
            if pos > 0 {
                decisions.push(FallbackDecisionRecord {
                    step: "failover".into(),
                    candidate_id: chosen.candidate.candidate_id.clone(),
                    outcome: "attempted".into(),
                    reason: format!("trying next ranked option from {last_source}"),
                });
            }
            budget.attempts_used += 1;
            let mut pending = PendingPlayback::new(state, profile.user_id, profile.profile_id);
            let open_res = tokio::time::timeout_at(
                budget.deadline,
                attempt.open(chosen, &mut pending, &mut decisions, allow_video_transcode),
            )
            .await;
            let opened = match open_res {
                Ok(Ok(opened)) => opened,
                Ok(Err(Rejection::DeferredVideoTranscode)) => {
                    decisions.push(FallbackDecisionRecord {
                        step: "alternative_candidate".into(),
                        candidate_id: chosen.candidate.candidate_id.clone(),
                        outcome: "deferred".into(),
                        reason:
                            "deferring last-resort video transcode until compatible alternatives are tried"
                                .into(),
                    });
                    deferred_video_transcode.push(index);
                    last = Rejection::Delivery;
                    continue;
                }
                Ok(Err(rejection)) => {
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
                Err(_) => {
                    let _ = pending.rollback().await;
                    budget.record_timeout(
                        &chosen.candidate.candidate_id,
                        "candidate attempt",
                        &mut decisions,
                    );
                    break;
                }
            };
            return self
                .finalize_opened(&attempt, opened, &mut pending, &ranked, &withheld, index)
                .await;
        }

        // Tier 6 pass: retry deferred candidates in ranking order if budget and deadline remain.
        if !budget.deadline_exceeded && !budget.budget_exceeded && last != Rejection::Cleanup {
            deferred_video_transcode.sort_unstable();
            for index in deferred_video_transcode {
                if !budget.can_attempt(&ranked[index].candidate.candidate_id, &mut decisions) {
                    break;
                }
                let chosen = &mut ranked[index];
                last_source.clone_from(&chosen.candidate.source_plugin_id);
                decisions.push(FallbackDecisionRecord {
                    step: "failover".into(),
                    candidate_id: chosen.candidate.candidate_id.clone(),
                    outcome: "attempted".into(),
                    reason: "retrying deferred option with last-resort video transcode".into(),
                });
                budget.attempts_used += 1;
                let mut pending = PendingPlayback::new(state, profile.user_id, profile.profile_id);
                let open_res = tokio::time::timeout_at(
                    budget.deadline,
                    attempt.open(chosen, &mut pending, &mut decisions, true),
                )
                .await;
                let opened = match open_res {
                    Ok(Ok(opened)) => opened,
                    Ok(Err(rejection)) => {
                        self.excluded.insert(chosen.candidate.candidate_id.clone());
                        last = rejection;
                        if last == Rejection::Cleanup {
                            break;
                        }
                        continue;
                    }
                    Err(_) => {
                        let _ = pending.rollback().await;
                        budget.record_timeout(
                            &chosen.candidate.candidate_id,
                            "deferred attempt",
                            &mut decisions,
                        );
                        break;
                    }
                };
                return self
                    .finalize_opened(&attempt, opened, &mut pending, &ranked, &withheld, index)
                    .await;
            }
        }

        let error = terminal_error(budget.deadline_exceeded, recovering, last);
        trace_store
            .failure(decisions, &last_source, "no candidate delivered", error)
            .await
    }
}
