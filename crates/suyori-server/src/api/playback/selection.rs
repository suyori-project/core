//! Shared read-only selection. Only resolution can consume a candidate.
use super::discovery::{Candidates, Refs, Search};
use super::helpers::{parse_uuid, resolve_target_episode};
use super::options;
use crate::api::conversions::trace_to_proto;
use crate::auth_ctx::{require_caller, require_owned_profile};
use crate::state::CoreState;
use crate::store::ProfileRecord;
use suyori_contracts::connectrpc::{ConnectError, RequestContext, Response, ServiceResult};
use suyori_contracts::suyori::api::v1::{ListPlaybackOptionsRequest, ListPlaybackOptionsResponse};
use suyori_contracts::suyori::common::v1::ClientCapabilities;
use suyori_domain::media::{CanonicalEpisode, CanonicalMedia, numbering::Numbering};
use suyori_domain::playback::{
    ClientProfile, DeliveryMode, FallbackDecisionRecord, FallbackTraceRecord, PlaybackPolicy,
    RankedCandidate, rank_candidates,
};
use time::OffsetDateTime;
use uuid::Uuid;

pub(super) struct Target {
    pub media: CanonicalMedia,
    pub episode: Option<CanonicalEpisode>,
    episodes: Vec<CanonicalEpisode>,
    numbering: Numbering,
}

pub(super) struct Selection {
    pub candidates: Candidates,
    pub refs: Refs,
    pub client: ClientProfile,
    pub ranked: Vec<RankedCandidate>,
    pub decisions: Vec<FallbackDecisionRecord>,
}

impl Target {
    pub async fn load(
        state: &CoreState,
        media: &str,
        requested: &Option<String>,
    ) -> Result<Self, ConnectError> {
        let id = parse_uuid(media, "canonical_media_id")?;
        let media = state
            .store
            .get_media(id)
            .await
            .map_err(|_| ConnectError::internal("media lookup failed"))?
            .ok_or_else(|| ConnectError::not_found("canonical media not found"))?;
        let episodes = state
            .store
            .list_episodes(id)
            .await
            .map_err(|_| ConnectError::internal("episode lookup failed"))?;
        let episode = resolve_target_episode(requested, &episodes)?;
        let numbering = state.store.numbering(id).await.unwrap_or_default();
        Ok(Self {
            media,
            episode,
            episodes,
            numbering,
        })
    }

    pub fn refs(&self) -> Refs {
        Refs::new(
            &self.media,
            self.episode.as_ref(),
            &self.episodes,
            &self.numbering,
        )
    }

    pub async fn select(
        &self,
        state: &CoreState,
        profile: &ProfileRecord,
        capabilities: &ClientCapabilities,
        policy: &PlaybackPolicy,
        bypass: bool,
    ) -> Selection {
        let refs = self.refs();
        let search = Search {
            profile,
            policy,
            bypass,
        };
        let mut candidates = search
            .discover(
                state,
                &self.media,
                &self.episodes,
                self.episode.as_ref(),
                &refs,
            )
            .await;
        super::inspection::hydrate(state, profile, &refs, &policy.ranking, &mut candidates).await;
        let client = options::profile(capabilities);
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
                    policy.variant_id.as_deref().unwrap_or("none"),
                    policy.ranking.cached_only,
                    policy.delivery.allow_lossless_remux,
                    policy.delivery.allow_audio_transcode,
                    policy.delivery.allow_video_transcode
                ),
            },
        );
        Selection {
            candidates,
            refs,
            client,
            ranked,
            decisions,
        }
    }
}

pub(super) async fn list(
    state: &CoreState,
    ctx: RequestContext,
    req: ListPlaybackOptionsRequest,
) -> ServiceResult<ListPlaybackOptionsResponse> {
    let caller = require_caller(state, &ctx).await?;
    let profile = require_owned_profile(state, &caller, &req.profile_id).await?;
    let capabilities = req
        .client
        .as_option()
        .ok_or_else(|| ConnectError::invalid_argument("client is required"))?;
    let target = Target::load(state, &req.canonical_media_id, &req.canonical_episode_id).await?;
    let policy = options::policy(state, &ctx, &profile, capabilities)?;
    let result = target
        .select(
            state,
            &profile,
            capabilities,
            &policy,
            req.bypass_discovery_cache,
        )
        .await;
    let trace = FallbackTraceRecord {
        trace_id: Uuid::now_v7(),
        selected_mode: DeliveryMode::Unavailable,
        selected_source_plugin_id: String::new(),
        transform_worker_plugin_id: String::new(),
        selected_hw_accel: String::new(),
        decisions: result.decisions,
        evaluated_at: OffsetDateTime::now_utc(),
    };
    Ok(Response::new(ListPlaybackOptionsResponse {
        options: options::choices(&result.ranked, &result.candidates),
        trace: Some(trace_to_proto(&trace)).into(),
        ..Default::default()
    }))
}
