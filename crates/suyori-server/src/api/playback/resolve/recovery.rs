//! A report consumes one live session. Only server-owned coordinates can be retried.
use std::collections::BTreeSet;
use std::sync::Arc;
use suyori_contracts::connectrpc::{ConnectError, RequestContext, Response, ServiceResult};
use suyori_contracts::suyori::api::v1::{
    PlaybackFailureReason, ReportPlaybackFailureRequest, ReportPlaybackFailureResponse,
    ResolvePlaybackRequest,
};
use suyori_domain::playback::{FallbackDecisionRecord, effective_policy};

use super::super::{cleanup, helpers::parse_uuid};
use super::{Session, Target, Trace};
use crate::auth_ctx::{require_caller, require_owned_profile};
use crate::state::CoreState;
use crate::store::playback_pg::{Access, PlaybackId};

pub(super) fn exhausted() -> ConnectError {
    ConnectError::failed_precondition("no compatible alternatives remain")
}

pub(super) fn validate(
    ids: &[String],
    preferred: Option<&str>,
) -> Result<BTreeSet<String>, ConnectError> {
    if ids.len() > 1024
        || ids.iter().any(|id| {
            id.is_empty()
                || id.len() > 128
                || !id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
        })
    {
        return Err(ConnectError::invalid_argument("invalid excluded options"));
    }
    let excluded: BTreeSet<_> = ids.iter().cloned().collect();
    if preferred.is_some_and(|id| excluded.contains(id.trim())) {
        return Err(ConnectError::invalid_argument(
            "preferred option cannot be excluded",
        ));
    }
    Ok(excluded)
}

pub(in crate::api::playback) async fn report_failure(
    state: &Arc<CoreState>,
    ctx: RequestContext,
    req: ReportPlaybackFailureRequest,
) -> ServiceResult<ReportPlaybackFailureResponse> {
    use PlaybackFailureReason::*;
    let caller = require_caller(state, &ctx).await?;
    let profile = require_owned_profile(state, &caller, &req.profile_id).await?;
    let reason = match req.reason.as_known() {
        Some(PLAYBACK_FAILURE_REASON_TRANSPORT) => "media transfer failed",
        Some(PLAYBACK_FAILURE_REASON_DECODE) => "player could not decode media",
        Some(PLAYBACK_FAILURE_REASON_UNSUPPORTED) => "unsupported container or track",
        Some(PLAYBACK_FAILURE_REASON_TIMEOUT) => "player timed out",
        _ => {
            return Err(ConnectError::invalid_argument(
                "a failure reason is required",
            ));
        }
    };
    let mut excluded = validate(&req.exclude_option_ids, None)?;
    let id = PlaybackId {
        user: caller.user_id,
        profile: profile.profile_id,
        id: parse_uuid(&req.playback_session_id, "playback_session_id")?,
    };
    let mut handles = state
        .store
        .playback_resources(id, &state.secrets.cipher, Access::Fail)
        .await
        .map_err(|_| ConnectError::internal("failed to claim playback session"))?
        .ok_or_else(|| ConnectError::not_found("active playback session not found"))?;
    let context = handles.context.take();
    let released = cleanup::finish_claimed(state, id, handles, "failover").await;
    let context = context.ok_or_else(exhausted)?;
    let trace = Trace {
        state,
        profile: id.profile,
        media: context.media,
    };
    let failure = FallbackDecisionRecord {
        step: "client_failure".into(),
        candidate_id: context.option.clone(),
        outcome: "rejected".into(),
        reason: reason.into(),
    };
    if let Err(error) = released {
        return trace
            .failure(vec![failure], "", "upstream release pending", error)
            .await;
    }
    let Some(capabilities) = context.client.filter(|_| !context.option.is_empty()) else {
        return trace
            .failure(vec![failure], "", "missing playback context", exhausted())
            .await;
    };
    let Ok(policy) = effective_policy(
        &state.effective_config.config,
        id.profile,
        &profile.roles,
        context.variant_id.as_deref(),
    ) else {
        return trace
            .failure(
                vec![failure],
                "",
                "incompatible playback policies",
                ConnectError::permission_denied("playback policy no longer permits retry"),
            )
            .await;
    };
    let Ok(target) = Target::load(
        state,
        &context.media.to_string(),
        &context.episode.map(|id| id.to_string()),
    )
    .await
    else {
        return trace
            .failure(
                vec![failure],
                "",
                "playback target unavailable",
                exhausted(),
            )
            .await;
    };
    if target.episode.as_ref().map(|e| e.canonical_episode_id) != context.episode {
        return trace
            .failure(vec![failure], "", "playback target changed", exhausted())
            .await;
    }
    excluded.extend(context.excluded);
    excluded.insert(context.option);
    let session = Session {
        state: state.clone(),
        profile,
        target,
        policy,
        capabilities,
        excluded,
    };
    let playback = session
        .play(ResolvePlaybackRequest::default(), Some(failure))
        .await?;
    Ok(Response::new(ReportPlaybackFailureResponse {
        playback: Some(playback).into(),
        ..Default::default()
    }))
}
