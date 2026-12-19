//! Discover, rank, open, enrich and commit a playback session.

mod failover;
mod options;
#[cfg(test)]
mod tests;

use std::sync::Arc;
use suyori_contracts::connectrpc::{ConnectError, RequestContext, Response, ServiceResult};
use suyori_contracts::suyori::api::v1::{ResolvePlaybackRequest, ResolvePlaybackResponse};
use suyori_domain::playback::{
    DeliveryMode, FallbackDecisionRecord, FallbackTraceRecord, effective_policy, matching_variant,
    rank_candidates,
};
use time::OffsetDateTime;
use uuid::Uuid;

use super::super::conversions::{proto_ts_to_offset, trace_to_proto};
use super::cleanup::PendingPlayback;
use super::discovery::{Refs, discover};
use super::enrichment::enrich;
use super::helpers::{parse_uuid, resolve_target_episode};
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
            .record_playback_trace(Some(self.profile), Some(self.media), trace)
            .await
            .map_err(|_| ConnectError::internal("playback trace persistence failed"))
    }

    async fn failure(
        &self,
        mut decisions: Vec<FallbackDecisionRecord>,
        source: &str,
        reason: &'static str,
        error: ConnectError,
    ) -> ServiceResult<ResolvePlaybackResponse> {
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
    let media_id = parse_uuid(&req.canonical_media_id, "canonical_media_id")?;
    let media = state
        .store
        .get_media(media_id)
        .await
        .map_err(|_| ConnectError::internal("media lookup failed"))?
        .ok_or_else(|| ConnectError::not_found("canonical media not found"))?;
    let episodes = state
        .store
        .list_episodes(media_id)
        .await
        .map_err(|_| ConnectError::internal("episode lookup failed"))?;
    let episode = resolve_target_episode(&req.canonical_episode_id, &episodes)?;
    let trace_store = Trace {
        state,
        profile: profile.profile_id,
        media: media_id,
    };
    let capabilities = req.client.into_option().unwrap_or_default();
    let client = options::profile(&capabilities);
    let config = &state.effective_config.config;
    let user_agent = ctx
        .header(http::header::USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    let variant = matching_variant(
        config,
        &capabilities.platform,
        &capabilities.player_engine,
        user_agent,
    );
    let Ok(policy) = effective_policy(config, profile.profile_id, &profile.roles, variant) else {
        return trace_store
            .failure(
                Vec::new(),
                "",
                "incompatible playback policies",
                ConnectError::permission_denied("no permitted playback protocols"),
            )
            .await;
    };

    state.metrics.playback_resolutions_total.inc();
    let refs = Refs::new(&media, episode.as_ref());
    let mut candidates = discover(state, &media, episode.as_ref(), &refs, &policy.ranking).await;
    let (ranked, mut decisions) = rank_candidates(
        &candidates.inputs,
        &candidates.signals,
        &policy.ranking,
        &client,
        &policy.delivery,
    );
    decisions.splice(0..0, std::mem::take(&mut candidates.diagnostics));
    decisions.insert(
        0,
        FallbackDecisionRecord {
            step: "playback_policy".into(),
            candidate_id: String::new(),
            outcome: "applied".into(),
            reason: format!(
                "client_variant={}, cached_only={}, remux={}, audio={}, video={}",
                variant.unwrap_or("none"),
                policy.ranking.cached_only,
                policy.delivery.allow_lossless_remux,
                policy.delivery.allow_audio_transcode,
                policy.delivery.allow_video_transcode
            ),
        },
    );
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
        policy: &policy,
        capabilities: &capabilities,
        client: &client,
    };
    let mut last = Rejection::Source;
    let mut last_source = "";
    for index in std::iter::once(first).chain((0..ranked.len()).filter(|&i| i != first)) {
        let chosen = &ranked[index];
        last_source = &chosen.candidate.source_plugin_id;
        if first != index {
            decisions.push(FallbackDecisionRecord {
                step: "failover".into(),
                candidate_id: chosen.candidate.candidate_id.clone(),
                outcome: "attempted".into(),
                reason: format!("trying next ranked option from {last_source}"),
            });
        }
        let mut pending = PendingPlayback::new(state, caller.user_id, profile.profile_id);
        let Opened {
            mut stream,
            trace,
            mut response,
        } = match attempt.open(chosen, &mut pending, &mut decisions).await {
            Ok(opened) => opened,
            Err(rejection) => {
                last = rejection;
                if last == Rejection::Cleanup {
                    break;
                }
                continue;
            }
        };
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
        response.alternative_options = options::choices(&ranked);
        response.fallback_options = response
            .alternative_options
            .iter()
            .filter(|o| o.option_id != response.selected_option_id)
            .cloned()
            .collect();
        response.trace = Some(trace_to_proto(&trace)).into();
        enrich(
            state,
            &profile,
            &refs,
            &candidates,
            chosen,
            &mut pending,
            &mut response,
        )
        .await;
        trace_store.save(trace).await?;
        if config.prewarm_threshold_percent.is_some()
            && let Some(episode) = &episode
        {
            pending.resources.context = Some(PlaybackContext {
                media: media_id,
                episode: episode.canonical_episode_id,
                variant_id: policy.variant_id,
            });
        }
        pending.register(expires).await?;
        return Ok(Response::new(response));
    }
    let error = match last {
        Rejection::Delivery => {
            ConnectError::failed_precondition("no compatible delivery path for ranked options")
        }
        Rejection::Source => ConnectError::unavailable("sources failed to deliver a stream"),
        Rejection::Cleanup => ConnectError::unavailable("upstream session release pending"),
    };
    trace_store
        .failure(decisions, last_source, "no candidate delivered", error)
        .await
}
