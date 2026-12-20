//! Index canonical episode coordinates once per title. A storage item can
//! identify at most one episode, even across seasons with repeated numbers.
use crate::api::playback::helpers::is_video_path;
use std::collections::{HashMap, HashSet};
use suyori_domain::media::{CanonicalEpisode, CanonicalMedia};
use uuid::Uuid;

pub(super) struct Matcher {
    title: HashSet<String>,
    ids: HashSet<String>,
    coordinates: HashMap<(Option<u32>, u32), Option<Uuid>>,
    unnumbered: Option<Target>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Target {
    Title,
    Episode(Uuid),
}

impl Target {
    pub(super) fn episode(self) -> Option<Uuid> {
        match self {
            Self::Title => None,
            Self::Episode(id) => Some(id),
        }
    }
}

impl Matcher {
    pub(super) fn new(media: &CanonicalMedia, episodes: &[CanonicalEpisode]) -> Self {
        let mut coordinates = HashMap::new();
        for ep in episodes {
            for season in [None, Some(ep.season_number.unwrap_or(1))] {
                coordinates
                    .entry((season, ep.episode_number))
                    .and_modify(|slot| *slot = None)
                    .or_insert(Some(ep.canonical_episode_id));
            }
        }
        Self {
            title: words(&media.primary_title)
                .filter(|w| w.chars().count() >= 3)
                .map(str::to_lowercase)
                .collect(),
            ids: media
                .external_ids
                .iter()
                .filter(|id| id.domain == media.domain && !id.value.is_empty())
                .map(|id| id.value.to_lowercase())
                .collect(),
            coordinates,
            unnumbered: match episodes {
                [] if media.total_episodes.is_none_or(|n| n <= 1) => Some(Target::Title),
                [ep] if media.total_episodes == Some(1) => {
                    Some(Target::Episode(ep.canonical_episode_id))
                }
                _ => None,
            },
        }
    }

    pub(super) fn identify(&self, path: &str) -> Option<Target> {
        if !is_video_path(path) {
            return None;
        }
        let lower = path.to_lowercase();
        let tokens: HashSet<_> = words(&lower).collect();
        let id_match = self.ids.iter().any(|id| tokens.contains(id.as_str()));
        let title_match =
            !self.title.is_empty() && self.title.iter().all(|t| tokens.contains(t.as_str()));
        if !id_match && !title_match {
            return None;
        }

        let mut explicit = tokens
            .iter()
            .filter_map(|token| coordinate(token))
            .peekable();
        if explicit.peek().is_some() {
            return self.unique(explicit);
        }
        let mut bare = tokens
            .iter()
            .filter_map(|&token| {
                if self.ids.contains(token) || self.title.contains(token) {
                    return None;
                }
                let number = token.parse::<u32>().ok()?;
                let key = (None, number);
                (token == format!("{number:02}") && self.coordinates.contains_key(&key))
                    .then_some(key)
            })
            .peekable();
        if bare.peek().is_some() {
            self.unique(bare)
        } else {
            self.unnumbered
        }
    }

    fn unique(&self, matches: impl Iterator<Item = (Option<u32>, u32)>) -> Option<Target> {
        let mut found = None;
        for key in matches {
            let id = (*self.coordinates.get(&key)?)?;
            if found.replace(id).is_some_and(|prior| prior != id) {
                return None;
            }
        }
        found.map(Target::Episode)
    }
}

fn words(text: &str) -> impl Iterator<Item = &str> {
    text.split(|c: char| !c.is_alphanumeric())
        .filter(|t| !t.is_empty())
}

fn coordinate(token: &str) -> Option<(Option<u32>, u32)> {
    if let Some(rest) = token.strip_prefix('s') {
        let (season, episode) = rest.split_once('e')?;
        Some((Some(season.parse().ok()?), episode.parse().ok()?))
    } else {
        let episode = token
            .strip_prefix("episode")
            .or_else(|| token.strip_prefix('e'))?;
        Some((None, episode.parse().ok()?))
    }
}
