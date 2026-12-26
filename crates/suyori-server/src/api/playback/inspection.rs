//! Optional inspection is restricted to an authorized, selected original.
//! Discovery only reads previously verified observations from the HA cache.
mod cache;
mod facts;
mod preview;
pub(super) use cache::hydrate;
pub(super) use preview::{PendingPreview, start_preview};

use super::{
    cleanup::PendingPlayback,
    discovery::{Candidates, Refs},
    source::OpenedSource,
    transform::{self, Worker, mint_stream_grant},
};
use crate::{
    api::conversions::proto_ts_to_offset,
    registry::{OptionalFeature, PluginRegistry},
    relay::GrantAudience,
    state::CoreState,
};
use facts::Facts;
use std::time::Duration;
use suyori_contracts::suyori::plugin::v1::{
    MediaStreamDescriptor, PlaybackTransformPluginServiceClient, ProbeMediaRequest,
};
use suyori_domain::playback::{ClientProfile, PlaybackPolicy, RankedCandidate, rank_candidates};
use time::OffsetDateTime;
use tokio::time::timeout;

const INSPECTION_BUDGET: Duration = Duration::from_secs(2);

pub(super) fn live(source: &MediaStreamDescriptor) -> bool {
    source.expires_at.as_option().is_none_or(|stamp| {
        proto_ts_to_offset(stamp).is_some_and(|expires| expires > OffsetDateTime::now_utc())
    })
}

pub(super) struct Inspection<'a> {
    pub state: &'a CoreState,
    pub refs: &'a Refs,
    pub candidates: &'a Candidates,
    pub policy: &'a PlaybackPolicy,
    pub client: &'a ClientProfile,
}

impl Inspection<'_> {
    pub async fn refine(
        &self,
        pending: &mut PendingPlayback,
        chosen: &mut RankedCandidate,
        source: &mut OpenedSource,
    ) -> Result<(Option<Worker>, Option<MediaStreamDescriptor>), ()> {
        if !source.descriptor.supports_byte_range || !live(&source.descriptor) {
            return Ok((None, None));
        }
        let workers = self.state.plugins.by_category("playback_transform");
        if workers.is_empty() {
            return Ok((None, None));
        }
        let grants = async {
            for entry in workers {
                if let Ok(worker) =
                    transform::capabilities(self.state, &entry.config.id, Some(500)).await
                    && (worker.probe || worker.preview)
                {
                    return Some(worker);
                }
            }
            None
        };
        let worker = timeout(Duration::from_millis(700), grants)
            .await
            .ok()
            .flatten();
        let mut worker_input = None;
        if live(&source.descriptor) {
            let key = cache::key(
                self.state,
                pending.id.user,
                pending.id.profile,
                self.refs,
                self.candidates,
                &chosen.candidate,
            );
            let probe_plugin = worker
                .as_ref()
                .filter(|w| w.probe)
                .map(|w| w.snapshot.plugin_id.as_str());
            if probe_plugin.is_some()
                && let Ok(relayed) =
                    mint_stream_grant(self.state, pending, source, GrantAudience::Internal).await
            {
                worker_input = Some(relayed);
            }
            let probe = Probe {
                state: self.state,
                source: worker_input.as_ref().unwrap_or(&source.descriptor),
                plugin: if worker_input.is_some() {
                    probe_plugin
                } else {
                    None
                },
            };
            let ttl = self.policy.ranking.discovery_cache_ttl_seconds;
            if let Ok(Some(facts)) = timeout(INSPECTION_BUDGET, probe.cached(key, ttl)).await {
                let mut input = chosen.candidate.clone();
                let mut parsed = chosen.parsed.clone();
                facts.apply(&mut parsed, &self.policy.ranking.exclude_tags);
                input.parsed = Some(parsed);
                let (ranked, _) = rank_candidates(
                    &[input],
                    &self.candidates.signals,
                    &self.policy.ranking,
                    self.client,
                    &self.policy.delivery,
                );
                *chosen = ranked.into_iter().next().ok_or(())?;
                facts.describe(&mut source.descriptor);
            }
        }
        Ok((worker, worker_input))
    }
}

struct Probe<'a> {
    state: &'a CoreState,
    source: &'a MediaStreamDescriptor,
    plugin: Option<&'a str>,
}

impl Probe<'_> {
    async fn fetch(&self) -> Option<Facts> {
        if !live(self.source) {
            return None;
        }
        let mut original = self.source.clone();
        original.session_id.clear();
        let request = ProbeMediaRequest {
            source_stream: Some(original).into(),
            ..Default::default()
        };
        let raw = self
            .state
            .plugins
            .optional_guarded(
                self.plugin?,
                OptionalFeature::ProbeMedia,
                Some(1600),
                |cfg| async move {
                    let worker = PlaybackTransformPluginServiceClient::new(
                        PluginRegistry::http_client_for(&cfg)?,
                        cfg,
                    );
                    let reply = worker
                        .probe_media(request)
                        .await
                        .map_err(|_| "media inspection failed".to_string())?;
                    Ok(reply.into_view().to_owned_message())
                },
            )
            .await
            .ok()?;
        Facts::read(raw, self.source.size_bytes)
    }
}

#[cfg(test)]
mod tests;
