//! Cache & Play. A retry locates the original operation before any search.
//! Polls must never reopen an indexer payload or create a missing reservation.
mod reply;
use serde::Serialize;
use sha2::{Digest, Sha256};
use suyori_contracts::connectrpc::ConnectError;
use suyori_contracts::suyori::api::v1::{ResolvePlaybackRequest, ResolvePlaybackResponse};
use suyori_contracts::suyori::plugin::v1::{
    GetSourceCapabilitiesRequest, ResolveStreamRequest, SourcePluginServiceClient,
};
use suyori_domain::playback::{CandidateAvailabilityState, rank_candidates};
use time::OffsetDateTime;
use uuid::Uuid;

use super::super::discovery::{Candidates, Refs, ReleaseRoute};
use super::super::{helpers::parse_uuid, options, payload, source};
use super::{Attempt, Session};
use crate::registry::PluginRegistry;
use crate::store::acquisition_pg::{Acquisition, Reservation};
use crate::store::playback_pg::PlaybackId;

type Result<T> = std::result::Result<T, ConnectError>;

fn digest(value: impl Serialize) -> Result<[u8; 32]> {
    let bytes = serde_json::to_vec(&value)
        .map_err(|_| ConnectError::internal("acquisition scope failed"))?;
    Ok(Sha256::digest(&bytes).into())
}

fn storage_error(_: String) -> ConnectError {
    ConnectError::unavailable("cannot persist playback reservation")
}

fn expired() -> ConnectError {
    ConnectError::not_found("playback reservation not found")
}

fn now_ms() -> i64 {
    (OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000) as i64
}

impl Session {
    pub(super) async fn acquire(
        self,
        req: ResolvePlaybackRequest,
    ) -> Result<ResolvePlaybackResponse> {
        if self.policy.ranking.cached_only {
            return Err(ConnectError::permission_denied(
                "this profile requires cached playback",
            ));
        }
        let option = req
            .preferred_option_id
            .as_deref()
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .ok_or_else(|| {
                ConnectError::invalid_argument("acquisition requires a preferred option")
            })?;
        let poll = req
            .acquisition_session_id
            .as_deref()
            .map(|v| parse_uuid(v, "acquisition_session_id"))
            .transpose()?;
        let refs = self.target.refs();
        let scope = digest((
            self.profile.user_id,
            self.profile.profile_id,
            self.target.media.canonical_id,
            self.target.episode.as_ref().map(|e| e.canonical_episode_id),
            option,
            &self.capabilities,
        ))?;
        let policy = digest((
            scope,
            &self.profile.roles,
            &self.policy.variant_id,
            &self.policy.ranking,
            &self.policy.delivery,
            &self.state.effective_config.config.plugins,
            &refs.episode,
        ))?;
        let lookup = || {
            self.state.store.reservation(
                self.profile.user_id,
                self.profile.profile_id,
                &self.state.secrets.cipher,
                &scope,
                poll,
            )
        };
        let (slot, authorized) = match lookup().await.map_err(storage_error)? {
            Some(slot) => (slot, false),
            None if poll.is_some() => return Err(expired()),
            None => {
                let key = self
                    .start(option, scope, policy, req.bypass_discovery_cache)
                    .await?;
                let slot = lookup().await.map_err(storage_error)?.ok_or_else(|| {
                    ConnectError::permission_denied("acquisition no longer permitted")
                })?;
                let authorized = key == slot.operation.key;
                (slot, authorized)
            }
        };
        if slot.operation.policy != policy || slot.operation.input.candidate_id != option {
            return Err(ConnectError::permission_denied(
                "acquisition policy changed",
            ));
        }
        // A client disconnect must not abandon an in-flight provider reply.
        // Complete this bounded transition so a retry can replay it safely.
        tokio::spawn(self.drive(slot, refs, poll.is_some(), authorized))
            .await
            .map_err(|_| ConnectError::internal("acquisition interrupted"))?
    }

    async fn start(
        &self,
        option: &str,
        scope: [u8; 32],
        policy: [u8; 32],
        bypass: bool,
    ) -> Result<Uuid> {
        let mut selection = self
            .target
            .select(
                &self.state,
                &self.profile,
                &self.capabilities,
                &self.policy,
                bypass,
            )
            .await;
        let chosen = selection
            .ranked
            .into_iter()
            .find(|c| c.candidate.candidate_id == option)
            .ok_or_else(|| ConnectError::not_found("requested option unavailable"))?;
        if chosen.candidate.availability != CandidateAvailabilityState::UncachedDownloadRequired
            || !selection.candidates.async_options.contains(option)
        {
            return Err(ConnectError::failed_precondition(
                "option does not permit acquisition",
            ));
        }
        let route = selection
            .candidates
            .releases
            .remove(option)
            .ok_or_else(expired)?;
        let operation = Acquisition {
            policy,
            key: Uuid::now_v7(),
            renewal_payload_uri: route.candidate.payload_uri.clone(),
            candidate: route.candidate,
            indexer: route.indexer,
            matched_file: route.matched_file,
            input: chosen.candidate,
            signals: selection
                .candidates
                .signals
                .into_iter()
                .filter(|signal| signal.candidate_id == option)
                .collect(),
            excluded: self.excluded.clone(),
            reply: None,
            poll_at_ms: 0,
        };
        // Cached discovery is advisory. Never create a row on the strength
        // of a stale asynchronous capability alone.
        self.authorize(&operation).await?;
        let key = operation.key;
        let id = PlaybackId {
            user: self.profile.user_id,
            profile: self.profile.profile_id,
            id: Uuid::now_v7(),
        };
        self.state
            .store
            .reserve(
                id,
                &self.state.secrets.cipher,
                &scope,
                operation,
                &self.profile.roles,
            )
            .await
            .map_err(storage_error)?;
        Ok(key)
    }

    async fn authorize(&self, op: &Acquisition) -> Result<()> {
        let enabled = self
            .state
            .plugins
            .execute_guarded(&op.input.source_plugin_id, |cfg| async move {
                let client =
                    SourcePluginServiceClient::new(PluginRegistry::http_client_for(&cfg)?, cfg);
                let caps = client
                    .get_source_capabilities(GetSourceCapabilitiesRequest::default())
                    .await
                    .map_err(|_| "source capabilities unavailable".to_owned())?
                    .into_view()
                    .to_owned_message();
                Ok(source::can_acquire(&caps.capabilities, &op.candidate))
            })
            .await
            .map_err(|_| ConnectError::unavailable("source capabilities unavailable"))?;
        if !enabled {
            return Err(ConnectError::failed_precondition(
                "source does not permit acquisition",
            ));
        }
        Ok(())
    }

    async fn drive(
        mut self,
        mut slot: Reservation,
        refs: Refs,
        poll: bool,
        authorized: bool,
    ) -> Result<ResolvePlaybackResponse> {
        if !authorized {
            self.authorize(&slot.operation).await?;
        }
        if !slot
            .permitted(&self.profile.roles)
            .await
            .map_err(storage_error)?
        {
            return Err(ConnectError::permission_denied(
                "acquisition no longer permitted",
            ));
        }
        let op = &mut slot.operation;
        if let Some(reply) = &op.reply
            && (!poll || reply.primary_stream.as_option().is_some() || now_ms() < op.poll_at_ms)
        {
            // Replaying a lost response must not advance the provider or open
            // another source, worker or subtitle session.
            return Ok(reply.clone());
        }
        let handle = slot.handles.source.as_ref().map(|h| h.id.clone());
        if poll && handle.is_none() {
            return Err(expired());
        }
        self.excluded.extend(op.excluded.iter().cloned());
        let client = options::profile(&self.capabilities);
        let (ranked, mut decisions) = rank_candidates(
            std::slice::from_ref(&op.input),
            &op.signals,
            &self.policy.ranking,
            &client,
            &self.policy.delivery,
        );
        let Some(chosen) = ranked.first() else {
            return Err(ConnectError::permission_denied(
                "option no longer permitted",
            ));
        };
        let route = ReleaseRoute {
            source: op.input.source_plugin_id.clone(),
            indexer: op.indexer.clone(),
            matched_file: op.matched_file.clone(),
            candidate: op.candidate.clone(),
        };
        let (candidate, raw_payload) = if handle.is_some() {
            (op.candidate.clone(), vec![])
        } else {
            payload::materialize(&self.state, &route)
                .await
                .map_err(|_| ConnectError::unavailable("release payload unavailable"))?
        };
        op.candidate = candidate.clone();
        #[allow(deprecated)]
        let req = ResolveStreamRequest {
            candidate: Some(candidate).into(),
            episode: refs.episode.clone().into(),
            raw_payload,
            allow_uncached: true,
            prefer_direct_redirect: false,
            acquisition_key: Some(op.key.to_string()),
            acquisition_session_id: handle,
            ..Default::default()
        };
        let Some(response) = source::resolve(&self.state, &route.source, req)
            .await
            .map_err(|_| ConnectError::unavailable("acquisition unavailable"))?
        else {
            self.terminate(slot).await?;
            return Err(expired());
        };
        let mut candidates = Candidates::default();
        candidates
            .releases
            .insert(op.input.candidate_id.clone(), route);
        let start_position_seconds = super::prepare::saved_resume_position(
            &self.state,
            self.profile.profile_id,
            self.target.media.canonical_id,
            self.target.episode.as_ref().map(|e| e.canonical_episode_id),
        )
        .await;
        let attempt = Attempt {
            state: &self.state,
            candidates: &candidates,
            refs: &refs,
            policy: &self.policy,
            capabilities: &self.capabilities,
            client: &client,
            start_position_seconds,
        };
        self.observe(slot, response, &attempt, chosen, &mut decisions)
            .await
    }
}
