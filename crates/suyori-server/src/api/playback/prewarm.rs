//! Best-effort, session-bound next-episode hints. No signed URL is opened.

use std::sync::Arc;

use suyori_contracts::suyori::api::v1::ReportPlaybackProgressRequest;
use suyori_contracts::suyori::plugin::v1::{PrewarmCandidateRequest, SourcePluginServiceClient};
use suyori_domain::media::{CanonicalEpisode, EpisodeKind};
use suyori_domain::playback::{effective_policy, rank_candidates};
use time::OffsetDateTime;
use uuid::Uuid;

use super::cleanup::PendingPlayback;
use super::discovery::{Refs, remote};
use crate::api::conversions::proto_ts_to_offset;
use crate::registry::PluginRegistry;
use crate::state::CoreState;
use crate::store::playback_pg::{Access, Handle, PlaybackId};

pub(super) fn on_progress(
    state: &Arc<CoreState>,
    user: Uuid,
    profile: Uuid,
    media: Uuid,
    req: &ReportPlaybackProgressRequest,
) {
    let Some(threshold) = state.effective_config.config.prewarm_threshold_percent else {
        return;
    };
    if req.duration_seconds <= 0.0
        || req.position_seconds / req.duration_seconds < f64::from(threshold) / 100.0
    {
        return;
    }
    let Ok(session) = Uuid::parse_str(&req.playback_session_id) else {
        return;
    };
    let Some(episode) = req
        .canonical_episode_id
        .as_deref()
        .and_then(|s| Uuid::parse_str(s).ok())
    else {
        return;
    };
    let Ok(permit) = state.prewarm_slots.clone().try_acquire_owned() else {
        return;
    };
    let state = state.clone();
    tokio::spawn(async move {
        let _permit = permit;
        let id = PlaybackId {
            user,
            profile,
            id: session,
        };
        let _ = prewarm(&state, id, media, episode).await;
    });
}

fn following(episodes: &[CanonicalEpisode], current: Uuid) -> Option<&CanonicalEpisode> {
    let here = episodes
        .iter()
        .find(|e| e.canonical_episode_id == current && e.kind == EpisodeKind::Regular)?;
    let key = |e: &CanonicalEpisode| (e.season_number.unwrap_or(1), e.episode_number);
    episodes
        .iter()
        .filter(|e| e.kind == EpisodeKind::Regular && key(e) > key(here))
        .min_by_key(|e| key(e))
}

async fn prewarm(
    state: &Arc<CoreState>,
    id: PlaybackId,
    media_id: Uuid,
    episode: Uuid,
) -> Option<()> {
    let config = &state.effective_config.config;
    let cipher = &state.secrets.cipher;
    let mut resources = state
        .store
        .playback_resources(id, cipher, Access::Read)
        .await
        .ok()??;
    let context = resources.context.as_ref()?;
    if context.media != media_id || context.episode != Some(episode) {
        return None;
    }
    let capabilities = context.client.as_ref()?;
    let client = super::options::profile(capabilities);
    let profile = state
        .store
        .get_owned_profile(id.profile, id.user)
        .await
        .ok()??;
    let policy = effective_policy(
        config,
        id.profile,
        &profile.roles,
        context.variant_id.as_deref(),
    )
    .ok()?;
    if !state.store.claim_prewarm(id).await.ok()? {
        return None;
    }

    let episodes = state.store.list_episodes(media_id).await.ok()?;
    let next = following(&episodes, episode)?;
    let media = state.store.get_media(media_id).await.ok()??;
    let numbering = state.store.numbering(media_id).await.unwrap_or_default();
    let refs = Refs::new(&media, Some(next), &episodes, &numbering);
    let mut candidates = remote(state, &refs, &policy.ranking, true).await;
    super::inspection::hydrate(state, &profile, &refs, &policy.ranking, &mut candidates).await;
    let (ranked, _) = rank_candidates(
        &candidates.inputs,
        &candidates.signals,
        &policy.ranking,
        &client,
        &policy.delivery,
    );
    let first = ranked
        .iter()
        .find(|c| super::capabilities::compatible(&c.parsed, &client, capabilities))?;
    let route = candidates.releases.get(&first.candidate.candidate_id)?;
    let plugin = &route.source;
    let (candidate, raw_payload) = super::payload::materialize(state, route).await.ok()?;
    let req = PrewarmCandidateRequest {
        candidate: Some(candidate).into(),
        raw_payload,
        episode: refs.episode.into(),
        allow_uncached: !policy.ranking.cached_only
            && candidates.acquisition_sources.contains(plugin),
        ..Default::default()
    };
    // Discovery may have outlived the player or a concurrent stop.
    state
        .store
        .playback_resources(id, cipher, Access::Read)
        .await
        .ok()??;
    let response = state
        .plugins
        .execute_guarded(plugin, |cfg| async move {
            let client =
                SourcePluginServiceClient::new(PluginRegistry::http_client_for(&cfg)?, cfg);
            let result = client
                .prewarm_candidate(req)
                .await
                .map_err(|_| "source hint failed".to_string())?;
            Ok(result.into_view().to_owned_message())
        })
        .await
        .ok()?;

    let reservation = response.session_id.filter(|s| !s.trim().is_empty())?;
    // A source must expire temporary reservations itself. Also release them
    // on an early stop, on malformed responses or when the owner disappears.
    let mut pending = PendingPlayback::new(state, id.user, id.profile);
    pending.resources.prewarm = Some(Handle {
        plugin: plugin.clone(),
        id: reservation,
    });
    if response.accepted
        && response
            .expires_at
            .as_option()
            .and_then(proto_ts_to_offset)
            .is_some_and(|expires| expires > OffsetDateTime::now_utc())
    {
        resources.prewarm = pending.resources.prewarm.clone();
        if matches!(
            state.store.attach_prewarm(id, cipher, &resources).await,
            Ok(true)
        ) {
            pending.resources.prewarm = None;
            return Some(());
        }
    }
    pending.rollback().await;
    None
}
