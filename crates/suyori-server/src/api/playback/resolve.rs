//! Discover, rank, open, enrich and commit a playback session.

#[cfg(test)]
mod tests;

use std::sync::Arc;
use suyori_contracts::buffa::{EnumValue, MessageField};
use suyori_contracts::connectrpc::{ConnectError, RequestContext, Response, ServiceResult};
use suyori_contracts::suyori::api::v1::{
    RankedStreamOption, ResolvePlaybackRequest, ResolvePlaybackResponse,
};
use suyori_contracts::suyori::plugin::v1::AvailabilityState;
use suyori_domain::playback::{
    CandidateAvailabilityState, ClientProfile, DeliveryMode, FallbackDecisionRecord,
    FallbackTraceRecord, RankedCandidate, StreamSpec, rank_candidates,
};
use time::OffsetDateTime;
use uuid::Uuid;

use super::super::conversions::{proto_ts_to_offset, trace_to_proto};
use super::cleanup::PendingPlayback;
use super::discovery::{Refs, discover};
use super::enrichment::enrich;
use super::helpers::{normalize_container, parse_uuid, resolve_target_episode};
use super::source;
use super::transform::{Delivery, canonical_codec, hdr_name};
use crate::auth_ctx::{require_caller, require_owned_profile};
use crate::ops::to_proto_delivery_mode;
use crate::state::CoreState;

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
        .map_err(|e| ConnectError::internal(format!("get_media failed: {e}")))?
        .ok_or_else(|| ConnectError::not_found("canonical media not found"))?;

    let episodes = state
        .store
        .list_episodes(media_id)
        .await
        .map_err(|_| ConnectError::internal("episode lookup failed"))?;
    let episode = resolve_target_episode(&req.canonical_episode_id, &episodes)?;

    let client_proto = req.client.into_option().unwrap_or_default();
    let client_profile = ClientProfile {
        direct_containers: client_proto
            .direct_containers
            .iter()
            .map(|c| normalize_container(c))
            .collect(),
        video_codecs: client_proto
            .video_codecs
            .iter()
            .map(|name| canonical_codec(name))
            .collect(),
        audio_codecs: client_proto
            .audio_codecs
            .iter()
            .map(|name| canonical_codec(name))
            .collect(),
        subtitle_formats: client_proto.subtitle_formats.clone(),
        hdr_profiles: if client_proto.hdr_profiles.is_empty() {
            vec!["sdr".into()]
        } else {
            client_proto
                .hdr_profiles
                .iter()
                .filter_map(|p| p.as_known())
                .map(|hdr| hdr_name(hdr).to_string())
                .collect()
        },
        max_height: client_proto.max_height,
        supports_direct_redirect: client_proto.supports_direct_redirect,
    };

    let ranking_profile = state
        .effective_config
        .config
        .ranking_profiles
        .values()
        .next()
        .cloned()
        .unwrap_or_default();
    let delivery_policy = state
        .effective_config
        .config
        .delivery_policies
        .values()
        .next()
        .cloned()
        .unwrap_or_default();

    state.metrics.playback_resolutions_total.inc();

    let refs = Refs::new(&media, episode.as_ref());
    let candidates = discover(state, &media, episode.as_ref(), &refs).await;
    let (ranked, mut prior_decisions) = rank_candidates(
        &candidates.inputs,
        &candidates.signals,
        &ranking_profile,
        &client_profile,
        &delivery_policy,
    );

    if ranked.is_empty() {
        return Err(ConnectError::not_found(
            "no playable media candidates matched ranking guardrails for this title/episode",
        ));
    }

    let has_transform_worker = !state.plugins.by_category("playback_transform").is_empty();
    let preferred_idx = select_candidate_index(
        &ranked,
        req.preferred_option_id.as_deref(),
        has_transform_worker,
    );
    let chosen = &ranked[preferred_idx];
    if !has_transform_worker
        && req
            .preferred_option_id
            .as_deref()
            .is_none_or(|s| s.trim().is_empty())
        && preferred_idx > 0
    {
        prior_decisions.push(FallbackDecisionRecord {
            step: "direct_play_preference".into(),
            candidate_id: chosen.candidate.candidate_id.clone(),
            outcome: "selected".into(),
            reason: format!(
                "preferred direct-playable candidate (predicted {:?}) over higher-scored `{}` (predicted {:?}) because no playback_transform worker is configured",
                chosen.predicted_mode,
                ranked[0].candidate.candidate_id,
                ranked[0].predicted_mode,
            ),
        });
    }

    let mut pending = PendingPlayback::new(state, caller.user_id, profile.profile_id);
    let source = match source::open(
        state,
        &candidates,
        &refs,
        chosen,
        &ranking_profile,
        &delivery_policy,
        &mut pending.resources,
    )
    .await
    {
        Ok(stream) => stream,
        Err(()) => {
            pending.rollback().await;
            prior_decisions.push(FallbackDecisionRecord {
                step: "resolve_stream".into(),
                candidate_id: chosen.candidate.candidate_id.clone(),
                outcome: "rejected".into(),
                reason: "stream unavailable".into(),
            });
            state
                .record_playback_trace(
                    Some(profile.profile_id),
                    Some(media_id),
                    FallbackTraceRecord {
                        trace_id: Uuid::now_v7(),
                        selected_mode: chosen.predicted_mode,
                        selected_source_plugin_id: chosen.candidate.source_plugin_id.clone(),
                        transform_worker_plugin_id: String::new(),
                        selected_hw_accel: "none".into(),
                        decisions: prior_decisions,
                        evaluated_at: OffsetDateTime::now_utc(),
                    },
                )
                .await;
            return Err(ConnectError::unavailable(
                "source failed to deliver a stream",
            ));
        }
    };
    let delivery = Delivery {
        state,
        client: &client_proto,
        profile: &client_profile,
        policy: &delivery_policy,
        plugin: &chosen.candidate.source_plugin_id,
    };
    let (mut stream, trace) = match delivery
        .deliver(&source, &mut pending.resources, &mut prior_decisions)
        .await
    {
        Ok(result) => result,
        Err(reason) => {
            pending.rollback().await;
            let failed = build_negotiation_failure_trace(
                &delivery.spec(&source),
                &client_profile,
                chosen.predicted_mode,
                prior_decisions,
                &reason,
                OffsetDateTime::now_utc(),
            );
            state
                .record_playback_trace(Some(profile.profile_id), Some(media_id), failed)
                .await;
            return Err(ConnectError::failed_precondition(reason));
        }
    };
    let expires = stream
        .expires_at
        .as_option()
        .and_then(proto_ts_to_offset)
        .unwrap_or_else(|| OffsetDateTime::now_utc() + time::Duration::hours(4));
    stream.session_id = pending.id.id.to_string();

    let fallback_options: Vec<RankedStreamOption> = ranked
        .iter()
        .map(|r| RankedStreamOption {
            option_id: r.candidate.candidate_id.clone(),
            release_title: r.candidate.title.clone(),
            total_score: r.total_score,
            badges: r.badges.clone(),
            availability: EnumValue::from(match r.candidate.availability {
                CandidateAvailabilityState::InstantCached => {
                    AvailabilityState::AVAILABILITY_STATE_INSTANT_CACHED
                }
                CandidateAvailabilityState::OnDemandStreamable => {
                    AvailabilityState::AVAILABILITY_STATE_ON_DEMAND_STREAMABLE
                }
                CandidateAvailabilityState::UncachedDownloadRequired => {
                    AvailabilityState::AVAILABILITY_STATE_UNCACHED_DOWNLOAD_REQUIRED
                }
                CandidateAvailabilityState::Unavailable => {
                    AvailabilityState::AVAILABILITY_STATE_UNAVAILABLE
                }
            }),
            predicted_mode: EnumValue::from(to_proto_delivery_mode(r.predicted_mode)),
            size_bytes: r.candidate.size_bytes,
            ..Default::default()
        })
        .collect();

    let mut response = ResolvePlaybackResponse {
        primary_stream: MessageField::some(stream),
        selected_option_id: chosen.candidate.candidate_id.clone(),
        alternative_options: fallback_options.clone(),
        fallback_options: fallback_options
            .into_iter()
            .filter(|o| o.option_id != chosen.candidate.candidate_id)
            .collect(),
        trace: MessageField::some(trace_to_proto(&trace)),
        ..Default::default()
    };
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
    state
        .store
        .record_playback_trace(Some(profile.profile_id), Some(media_id), trace)
        .await
        .map_err(|_| ConnectError::internal("playback trace persistence failed"))?;
    pending.register(expires).await?;
    Ok(Response::new(response))
}

fn select_candidate_index(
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

fn build_negotiation_failure_trace(
    spec: &StreamSpec,
    client: &ClientProfile,
    predicted_mode: DeliveryMode,
    mut decisions: Vec<FallbackDecisionRecord>,
    error_reason: &str,
    now: OffsetDateTime,
) -> FallbackTraceRecord {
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
            "direct play incompatible for {}/{}/{} ({}, {}p): container_ok={container_ok}, video_ok={video_ok}, audio_ok={audio_ok}, hdr_ok={hdr_ok}, height_ok={height_ok}",
            spec.container, spec.video_codec, spec.audio_codec, spec.hdr_profile, spec.height
        ),
    });
    decisions.push(FallbackDecisionRecord {
        step: "negotiation".into(),
        candidate_id: spec.source_plugin_id.clone(),
        outcome: "rejected".into(),
        reason: error_reason.to_owned(),
    });

    FallbackTraceRecord {
        trace_id: Uuid::now_v7(),
        selected_mode: predicted_mode,
        selected_source_plugin_id: spec.source_plugin_id.clone(),
        transform_worker_plugin_id: String::new(),
        selected_hw_accel: "none".into(),
        decisions,
        evaluated_at: now,
    }
}
