//! A read-only view of already available storage. No release discovery,
//! URL signing, transforms, playback resources or persisted playback traces.
use super::discovery::{Candidates, Intent};
use super::options;
use super::source::storage_descriptor;
use super::transform::Delivery;
use crate::state::CoreState;
use crate::store::ProfileRecord;
use suyori_contracts::connectrpc::{ConnectError, RequestContext};
use suyori_contracts::suyori::api::v1::{MediaFile, MediaFileInventory};
use suyori_contracts::suyori::common::v1::ClientCapabilities;
use suyori_domain::media::{CanonicalEpisode, CanonicalMedia};
use suyori_domain::playback::{negotiate_delivery, rank_candidates};
use time::OffsetDateTime;

pub(in crate::api) async fn file_inventory(
    state: &CoreState,
    ctx: &RequestContext,
    profile: &ProfileRecord,
    media: &CanonicalMedia,
    episodes: &[CanonicalEpisode],
    capabilities: &ClientCapabilities,
) -> Result<MediaFileInventory, ConnectError> {
    let policy = options::policy(state, ctx, profile, capabilities)?;
    let client = options::profile(capabilities);
    let mut candidates = Candidates::default();
    candidates
        .discover_storage(state, media, episodes, &policy.ranking, Intent::Inventory)
        .await;
    if !candidates.diagnostics.is_empty() {
        return Err(ConnectError::unavailable("storage listing unavailable"));
    }
    let (ranked, _) = rank_candidates(
        &candidates.inputs,
        &[],
        &policy.ranking,
        &client,
        &policy.delivery,
    );
    let mut files = Vec::new();
    for chosen in ranked {
        let id = &chosen.candidate.candidate_id;
        let Some(item) = candidates.storage.get(id) else {
            continue;
        };
        let Ok(stream) = storage_descriptor(item, &chosen) else {
            continue;
        };
        if stream.size_bytes == 0 {
            continue;
        }
        let delivery = Delivery {
            state,
            client: capabilities,
            profile: &client,
            policy: &policy.delivery,
            plugin: &chosen.candidate.source_plugin_id,
            release: &chosen.parsed,
            start_position_seconds: 0.0,
        };
        // The first playback negotiation has no worker. Only direct modes
        // leave the observed container and byte length intact.
        if negotiate_delivery(
            &delivery.spec(&stream),
            &client,
            &policy.delivery,
            None,
            Vec::new(),
            OffsetDateTime::now_utc(),
        )
        .is_err()
        {
            continue;
        }
        files.push(MediaFile {
            option_id: id.clone(),
            canonical_episode_id: item.episode_id.map(|id| id.to_string()),
            container: stream.container,
            size_bytes: stream.size_bytes,
            modified_at: item.video.modified_at.clone(),
            ..Default::default()
        });
    }
    Ok(MediaFileInventory {
        files,
        ..Default::default()
    })
}
