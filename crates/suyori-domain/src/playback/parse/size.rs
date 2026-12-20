use super::ParsedRelease;
use crate::media::{AnimeFormat, CanonicalEpisode, CanonicalMedia, EpisodeKind, MediaDomain};
use serde::Serialize;
use std::collections::BTreeSet;

/// Canonical facts used to estimate sizes and bitrate, also part of discovery scope.
#[derive(Debug, Clone, Copy, Default, Serialize)]
pub struct EpisodeContext {
    /// Regular episodes for the selected show season or anime entry.
    pub regular_count: Option<u32>,
    /// Season being played, for hierarchical shows.
    pub season: Option<u32>,
    /// Runtime for the selected episode or movie in seconds.
    pub runtime_seconds: Option<u32>,
    /// Standalone films have no season.
    pub film: bool,
}

impl EpisodeContext {
    /// Never divide one show season by the episode count of the whole series.
    pub fn new(
        media: &CanonicalMedia,
        episode: Option<&CanonicalEpisode>,
        episodes: &[CanonicalEpisode],
    ) -> Self {
        let season = (media.domain == MediaDomain::Show)
            .then(|| episode.and_then(|e| e.season_number))
            .flatten();
        let regular = || {
            let numbers = episodes
                .iter()
                .filter(|ep| {
                    ep.canonical_media_id == media.canonical_id
                        && ep.kind == EpisodeKind::Regular
                        && (media.domain != MediaDomain::Show || ep.season_number == season)
                })
                .map(|ep| ep.episode_number)
                .collect::<BTreeSet<_>>();
            let count = u32::try_from(numbers.len()).ok()?;
            // A partial, gapped episode listing is not an episode count.
            (count > 0 && numbers.first() == Some(&1) && numbers.last() == Some(&count))
                .then_some(count)
        };
        let regular_count = match media.domain {
            MediaDomain::Anime => media.total_episodes.filter(|&n| n > 0).or_else(regular),
            MediaDomain::Show => regular(),
            MediaDomain::Movie => None,
        };
        Self {
            regular_count,
            season,
            runtime_seconds: episode
                .and_then(|e| e.runtime_seconds)
                .filter(|&n| n > 0)
                .or(media.runtime_seconds.filter(|&n| n > 0)),
            film: media.domain == MediaDomain::Movie
                || media.anime_format == Some(AnimeFormat::Movie),
        }
    }
}

impl ParsedRelease {
    /// Explicit ranges take precedence over canonical counts. Preserve a provider's
    /// per-episode estimate only when Core cannot determine the pack length.
    pub fn estimate(&mut self, bytes: u64, context: EpisodeContext) {
        if context.film && self.is_season_pack.is_none() {
            self.is_season_pack = Some(false);
        }
        let count = if self.is_season_pack == Some(true) {
            self.episode_count.or_else(|| {
                if self.multi_season || self.season.zip(context.season).is_some_and(|(a, b)| a != b)
                {
                    None
                } else {
                    context.regular_count
                }
            })
        } else if self.is_season_pack.is_none() && self.per_episode_size_bytes.is_some() {
            None
        } else {
            Some(1)
        };
        self.per_episode_size_bytes = match count {
            Some(n) => bytes.checked_div(u64::from(n)).filter(|&n| n > 0),
            None => self.per_episode_size_bytes.filter(|&n| n > 0 && n <= bytes),
        };
        self.bitrate_kbps = self.bitrate_kbps.filter(|&n| n > 0).or_else(|| {
            let bits = u128::from(self.per_episode_size_bytes?) * 8;
            let millis = u128::from(context.runtime_seconds?) * 1000;
            u32::try_from(bits.checked_div(millis)?)
                .ok()
                .filter(|&n| n > 0)
        });
    }
}
