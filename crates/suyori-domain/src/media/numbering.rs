//! Translate explicit episode coordinates without changing the canonical domain.
//! A progress count is a cardinality, never a provider episode number.

use serde::{Deserialize, Serialize};

/// Exact external media ID within the owning canonical record's domain.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ProviderId {
    /// Lowercase provider namespace.
    pub provider: String,
    /// Opaque, case-sensitive ID.
    pub value: String,
}

impl ProviderId {
    /// Normalize the namespace without changing the ID.
    pub fn new(provider: &str, value: &str) -> Self {
        Self {
            provider: provider.to_ascii_lowercase(),
            value: value.to_owned(),
        }
    }
}

/// Provider episode coordinate. Season zero remains distinct from an absent season.
#[derive(Debug, Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Coordinate {
    /// Explicit season of a hierarchical series.
    pub season: Option<u32>,
    /// One-based regular episode.
    pub number: u32,
}

impl Coordinate {
    fn shifted(self, delta: i64, season: Option<u32>) -> Option<Self> {
        let number = i64::from(self.number).checked_add(delta)?;
        if !(1..=i64::from(i32::MAX)).contains(&number)
            || season.is_some_and(|s| s > i32::MAX as u32)
        {
            return None;
        }
        Some(Self {
            number: number as u32,
            season,
        })
    }
}

/// An inclusive mapping supplied by a mapping adapter.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct EpisodeOffset {
    /// The adapter that asserted this mapping.
    pub plugin_id: String,
    /// Source entry.
    pub source: ProviderId,
    /// Target entry in the same media domain.
    pub target: ProviderId,
    /// Optional season assigned by the target provider.
    pub target_season: Option<u32>,
    /// First applicable source episode.
    pub start: u32,
    /// Last applicable source episode, or no upper bound.
    pub end: Option<u32>,
    /// Signed difference between target and source episode numbers.
    pub offset: i32,
}

impl EpisodeOffset {
    /// Reject self-maps, inverted ranges and coordinates outside persistence bounds.
    pub fn valid(&self) -> bool {
        self.source != self.target
            && !self.plugin_id.is_empty()
            && self.start > 0
            && self.start <= i32::MAX as u32
            && self.end.is_none_or(|end| end >= self.start)
            && self.target_season.is_none_or(|s| s <= i32::MAX as u32)
    }

    /// Return `true` when source episode `n` falls within `[start, end]`.
    pub fn contains(&self, n: u32) -> bool {
        n >= self.start && self.end.is_none_or(|end| n <= end)
    }

    fn translate(&self, at: Coordinate, forward: bool) -> Option<Coordinate> {
        if forward {
            if !self.contains(at.number) {
                return None;
            }
            at.shifted(i64::from(self.offset), self.target_season.or(at.season))
        } else {
            if self.target_season.is_some() && self.target_season != at.season {
                return None;
            }
            let source = at.shifted(
                -i64::from(self.offset),
                if self.target_season.is_some() {
                    None
                } else {
                    at.season
                },
            )?;
            self.contains(source.number).then_some(source)
        }
    }
}

/// Persisted numbering authority for one canonical entry.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Numbering {
    /// Stable reference for regular episode coordinates.
    pub anchor: Option<ProviderId>,
    /// Provider assertions, including their provenance.
    pub rules: Vec<EpisodeOffset>,
}

impl Numbering {
    /// Translate a regular episode into the canonical numbering scheme.
    pub fn to_canonical(&self, from: &ProviderId, at: Coordinate) -> Option<Coordinate> {
        match &self.anchor {
            Some(anchor) => self.translate(from, anchor, at),
            None => at.shifted(0, at.season),
        }
    }

    /// Translate a regular episode for the selected external entry.
    pub fn from_canonical(&self, to: &ProviderId, at: Coordinate) -> Option<Coordinate> {
        match &self.anchor {
            Some(anchor) => self.translate(anchor, to, at),
            None => at.shifted(0, at.season),
        }
    }

    fn translate(&self, from: &ProviderId, to: &ProviderId, at: Coordinate) -> Option<Coordinate> {
        let at = at.shifted(0, at.season)?;
        if from == to {
            return Some(at);
        }
        let pair = |r: &&EpisodeOffset| {
            (&r.source == from && &r.target == to) || (&r.source == to && &r.target == from)
        };
        let mut relevant = self.rules.iter().filter(pair).peekable();
        if relevant.peek().is_none() {
            return Some(at);
        }
        // A generated inverse lacks a source season. When the original has
        // a season, only the original can safely be used in either direction.
        let constrained = relevant.clone().any(|r| r.target_season.is_some());
        let mut result = None;
        for rule in relevant {
            if !rule.valid() || (constrained && rule.target_season.is_none()) {
                continue;
            }
            if let Some(target) = rule.translate(at, &rule.source == from) {
                if result.is_some_and(|prior| prior != target) {
                    return None;
                }
                result = Some(target);
            }
        }
        result
    }
}
