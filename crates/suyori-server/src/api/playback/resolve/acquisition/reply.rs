//! Validate the source's state transition before publishing any client reply.
use super::{
    Attempt, Reservation, ResolvePlaybackResponse, Result, Session, now_ms, source, storage_error,
};
use crate::api::conversions::proto_ts_to_offset;
use crate::api::playback::{
    cleanup::{self, PendingPlayback},
    discovery::valid_progress,
};
use crate::store::playback_pg::{Handle, Resources};
use suyori_contracts::connectrpc::ConnectError;
use suyori_contracts::suyori::common::v1::CacheState::*;
use suyori_contracts::suyori::plugin::v1::{AvailabilityState, ResolveStreamResponse};
use suyori_domain::playback::{FallbackDecisionRecord, FallbackTraceRecord, RankedCandidate};
use time::OffsetDateTime;

impl Session {
    pub(super) async fn terminate(&self, slot: Reservation) -> Result<()> {
        let id = slot.id;
        let handles = slot
            .terminate(&self.state.secrets.cipher)
            .await
            .map_err(storage_error)?;
        cleanup::finish_claimed(&self.state, id, handles, "session_stopped").await?;
        Ok(())
    }

    async fn commit(
        &self,
        slot: Reservation,
        pending: &mut PendingPlayback,
        expires: OffsetDateTime,
        trace: Option<&FallbackTraceRecord>,
    ) -> Result<()> {
        let id = slot.id;
        let revoked = slot
            .save(
                &self.state.secrets.cipher,
                expires,
                trace,
                &self.profile.roles,
            )
            .await
            .map_err(storage_error)?;
        pending.resources = Resources::default();
        pending.has_relay_grants = false;
        if let Some(handles) = revoked {
            cleanup::finish_claimed(&self.state, id, handles, "session_stopped").await?;
            return Err(ConnectError::permission_denied(
                "acquisition no longer permitted",
            ));
        }
        Ok(())
    }

    pub(super) async fn observe(
        &self,
        mut slot: Reservation,
        response: ResolveStreamResponse,
        attempt: &Attempt<'_>,
        chosen: &RankedCandidate,
        decisions: &mut Vec<FallbackDecisionRecord>,
    ) -> Result<ResolvePlaybackResponse> {
        let plugin = &chosen.candidate.source_plugin_id;
        let option = &chosen.candidate.candidate_id;
        let mut pending = PendingPlayback::new(&self.state, slot.id.user, slot.id.profile);
        pending.id = slot.id;
        let mut reservation = PendingPlayback::new(&self.state, slot.id.user, slot.id.profile);
        let private = response.acquisition_session_id.as_ref();
        let old = slot.handles.source.as_ref().map(|h| &h.id);
        // Even a malformed response can allocate resources. Preserve the
        // prior handle for retry and guard any unexpected new ones separately.
        if let Some(id) = private.filter(|id| !id.trim().is_empty() && Some(*id) != old) {
            reservation.resources.source = Some(Handle {
                plugin: plugin.clone(),
                id: id.clone(),
            });
        }
        let mut stream = response.stream.into_option();
        if let Some(s) = &stream
            && !s.session_id.trim().is_empty()
        {
            pending.resources.source = Some(Handle {
                plugin: plugin.clone(),
                id: s.session_id.clone(),
            });
        }
        let expires = response
            .acquisition_expires_at
            .as_option()
            .and_then(|stamp| {
                let time = proto_ts_to_offset(stamp)?;
                time.replace_nanosecond(stamp.nanos.try_into().ok()?).ok()
            });
        let progress = response.cache_progress.into_option().filter(valid_progress);
        let state = progress.as_ref().and_then(|p| p.state.as_known());
        let terminal = private.is_none() && response.acquisition_expires_at.as_option().is_none();
        let mut reply = ResolvePlaybackResponse {
            selected_option_id: option.clone(),
            cache_progress: progress.into(),
            ..Default::default()
        };

        match state {
            Some(CACHE_STATE_QUEUED | CACHE_STATE_CACHING)
                if stream.is_none()
                    && private.is_some_and(|v| !v.trim().is_empty() && v.len() <= 4096)
                    && (old.is_none() || old == private)
                    && let Some(expires) = expires.filter(|v| *v > OffsetDateTime::now_utc()) =>
            {
                reply.acquisition_session_id = Some(slot.id.id.to_string());
                reply.acquisition_expires_at = response.acquisition_expires_at;
                slot.operation.poll_at_ms =
                    now_ms() + 1000 * i64::from(reply.cache_progress.retry_after_seconds);
                slot.operation.reply = Some(reply.clone());
                if let Some(handle) = &reservation.resources.source {
                    slot.handles.source = Some(handle.clone());
                }
                self.commit(slot, &mut reservation, expires, None).await?;
                Ok(reply)
            }
            Some(CACHE_STATE_FAILED) if terminal && stream.is_none() => {
                self.terminate(slot).await?;
                Ok(reply)
            }
            Some(CACHE_STATE_READY) if terminal && let Some(stream) = stream.take() => {
                // The stream owns the source reservation from this point on.
                let renewal = attempt.candidates.releases.get(option).and_then(|route| {
                    let mut candidate = route.candidate.clone();
                    if candidate.payload_uri.trim().is_empty()
                        && !slot.operation.renewal_payload_uri.trim().is_empty()
                    {
                        candidate
                            .payload_uri
                            .clone_from(&slot.operation.renewal_payload_uri);
                    }
                    crate::relay::source_renewal_recipe(
                        plugin,
                        Some(route.indexer.as_str()),
                        &candidate,
                        &[],
                        attempt.refs.episode.as_ref(),
                        true,
                    )
                });
                let source =
                    source::accept(plugin, stream, &self.policy.ranking, &mut pending.resources)
                        .map(|descriptor| {
                            let allow_private_upstream =
                                crate::relay::upstream_matches_plugin_endpoint(
                                    &self.state,
                                    plugin,
                                    &descriptor.stream_url,
                                );
                            source::OpenedSource {
                                descriptor,
                                renewal,
                                allow_private_upstream,
                            }
                        });
                let mut selected = chosen.clone();
                let opened = attempt
                    .deliver(&mut selected, source, &mut pending, decisions, true)
                    .await;
                let Ok(opened) = opened else {
                    slot.handles = pending.resources.clone();
                    let handles = slot
                        .terminate(&self.state.secrets.cipher)
                        .await
                        .map_err(storage_error)?;
                    pending.resources = Resources::default();
                    pending.has_relay_grants = false;
                    cleanup::finish_claimed(&self.state, pending.id, handles, "session_stopped")
                        .await?;
                    return self
                        .trace()
                        .failure(
                            std::mem::take(decisions),
                            plugin,
                            "acquired stream unavailable",
                            ConnectError::failed_precondition("acquired stream is incompatible"),
                        )
                        .await;
                };
                let mut prepared = attempt
                    .prepare(opened, &mut pending, &self.profile, &[&selected], &selected)
                    .await;
                if let Some(active) = prepared.response.alternative_options.first_mut() {
                    active.availability =
                        AvailabilityState::AVAILABILITY_STATE_INSTANT_CACHED.into();
                    active.cache_progress = reply.cache_progress.clone();
                }
                prepared.response.cache_progress = reply.cache_progress;
                pending.resources.context = Some(self.context(option));
                slot.operation.reply = Some(prepared.response.clone());
                slot.handles = pending.resources.clone();
                self.commit(slot, &mut pending, prepared.expires, Some(&prepared.trace))
                    .await?;
                Ok(prepared.response)
            }
            _ => {
                self.terminate(slot).await?;
                Err(ConnectError::unavailable("invalid acquisition response"))
            }
        }
    }
}
