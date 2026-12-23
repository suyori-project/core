//! Only explicit watch coordinates cross numbering schemes. Counts stay counts.
use std::collections::HashSet;

use suyori_contracts::suyori::{
    common::v1::{EpisodeKind as Kind, EpisodeRef, ExternalId},
    plugin::v1::RemoteLibraryEntry,
};
use suyori_domain::media::{
    CanonicalEpisode, CanonicalMedia, EpisodeKind, MediaDomain,
    numbering::{Coordinate, ProviderId},
};
use uuid::Uuid;

use crate::{
    api::conversions::{deterministic_episode_uuid, episode_to_proto},
    state::CoreState,
    store::StoredTrackerLink,
};

pub(super) async fn outgoing(
    state: &CoreState,
    link: &StoredTrackerLink,
    media: &CanonicalMedia,
    ext: &ExternalId,
) -> Result<Vec<EpisodeRef>, String> {
    if media.domain == MediaDomain::Movie {
        return Ok(vec![]);
    }
    let key = ProviderId::new(&ext.provider, &ext.value);
    let numbering = state.store.numbering(media.canonical_id).await?;
    let mut episodes = Vec::new();
    for episode in state
        .store
        .tracker_episodes(link, media.canonical_id)
        .await?
    {
        let mut row = episode_to_proto(&episode)
            .episode_ref
            .into_option()
            .ok_or("invalid episode")?;
        if episode.kind == EpisodeKind::Regular {
            let canonical = Coordinate {
                number: episode.episode_number,
                season: episode.season_number,
            };
            let mapped = numbering
                .from_canonical(&key, canonical)
                .ok_or("cannot map watched episode")?;
            row.episode_number = Some(mapped.number);
            row.season_number = mapped.season;
            if media.domain == MediaDomain::Anime {
                row.absolute_number = Some(mapped.number);
            } else if canonical != mapped {
                // A season-local number is not an absolute episode.
                row.absolute_number = None;
            }
        }
        episodes.push(row);
    }
    Ok(episodes)
}

pub(super) async fn incoming(
    state: &CoreState,
    domain: MediaDomain,
    media: Uuid,
    remote: &RemoteLibraryEntry,
) -> Result<Vec<CanonicalEpisode>, String> {
    if remote.watched_episodes.is_empty()
        || domain == MediaDomain::Movie
        || remote.progress_count == 0
    {
        return Ok(vec![]);
    }
    let ext = remote.external_id.as_option().ok_or("missing tracker ID")?;
    let key = ProviderId::new(&ext.provider, &ext.value);
    let numbering = state.store.numbering(media).await?;
    let mut watched = Vec::new();
    let mut seen = HashSet::new();
    for raw in &remote.watched_episodes {
        let Some(number) = raw.episode_number else {
            continue;
        };
        let mut at = Coordinate {
            number,
            season: raw.season_number,
        };
        let kind = match raw.kind.as_known() {
            Some(Kind::EPISODE_KIND_REGULAR | Kind::EPISODE_KIND_UNSPECIFIED) => {
                let Some(mapped) = numbering.to_canonical(&key, at) else {
                    continue;
                };
                at = mapped;
                if domain == MediaDomain::Anime {
                    at.season = Some(1);
                }
                EpisodeKind::Regular
            }
            Some(Kind::EPISODE_KIND_SPECIAL) => EpisodeKind::Special,
            _ => continue,
        };
        if at.number > i32::MAX as u32
            || at.season.is_some_and(|s| s > i32::MAX as u32)
            || (domain == MediaDomain::Show && at.season.is_none())
            || !seen.insert((kind, at))
        {
            continue;
        }
        watched.push(CanonicalEpisode {
            canonical_media_id: media,
            canonical_episode_id: deterministic_episode_uuid(media, kind, at.season, at.number),
            episode_number: at.number,
            season_number: at.season,
            kind,
            absolute_number: (domain == MediaDomain::Anime && kind == EpisodeKind::Regular)
                .then_some(at.number),
            titles: Vec::new(),
            still_url: None,
            is_filler: None,
            is_recap: None,
            external_ids: Vec::new(),
            aired_at: None,
            runtime_seconds: None,
        });
    }
    Ok(watched)
}
