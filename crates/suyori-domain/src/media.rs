//! Strict 3-domain canonical media model (`Anime` | `Show` | `Movie`) and declarative
//! metadata field precedence merger (ADR-0005).

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::DomainError;

/// Disjoint canonical media domain.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MediaDomain {
    /// Entry-based anime model (AniDB / AniList), including anime movies (`format = Movie`).
    Anime,
    /// Non-anime hierarchical television series.
    Show,
    /// Non-anime standalone film.
    Movie,
}

impl MediaDomain {
    /// Stable wire/SQL representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Anime => "anime",
            Self::Show => "show",
            Self::Movie => "movie",
        }
    }

    /// Parse from canonical lowercase string.
    pub fn parse(raw: &str) -> Result<Self, DomainError> {
        match raw {
            "anime" => Ok(Self::Anime),
            "show" => Ok(Self::Show),
            "movie" => Ok(Self::Movie),
            other => Err(DomainError::DomainViolation(format!(
                "unknown media domain `{other}`"
            ))),
        }
    }
}

/// Entry format valid strictly within [`MediaDomain::Anime`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AnimeFormat {
    /// Television broadcast series.
    Tv,
    /// Theatrical anime film (remains in `Anime`, never `Movie`).
    Movie,
    /// Original Video Animation.
    Ova,
    /// Original Net Animation.
    Ona,
    /// Special episode/release.
    Special,
    /// Music video.
    Music,
}

impl AnimeFormat {
    /// Stable wire/SQL representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Tv => "tv",
            Self::Movie => "movie",
            Self::Ova => "ova",
            Self::Ona => "ona",
            Self::Special => "special",
            Self::Music => "music",
        }
    }
}

/// Canonical release lifecycle status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReleaseStatus {
    /// Unknown or not provided.
    #[default]
    Unknown,
    /// Currently airing or releasing.
    Releasing,
    /// Completed airing/release.
    Finished,
    /// Announced but not yet released.
    NotYetReleased,
    /// Cancelled prior to completion.
    Cancelled,
    /// Temporarily on hiatus.
    Hiatus,
}

impl ReleaseStatus {
    /// Stable wire/SQL representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Unknown => "unknown",
            Self::Releasing => "releasing",
            Self::Finished => "finished",
            Self::NotYetReleased => "not_yet_released",
            Self::Cancelled => "cancelled",
            Self::Hiatus => "hiatus",
        }
    }
}

/// Directed canonical media relationship type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RelationType {
    /// Preceding entry in sequence.
    Prequel,
    /// Direct follow-up entry.
    Sequel,
    /// Side story entry.
    SideStory,
    /// Spin-off work.
    SpinOff,
    /// Adaptation across formats.
    Adaptation,
    /// Parent franchise entry.
    Parent,
    /// Recap/summary entry.
    Summary,
    /// Alternative version/retelling.
    Alternative,
    /// Curated collection grouping.
    Collection,
}

impl RelationType {
    /// Stable wire/SQL representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Prequel => "prequel",
            Self::Sequel => "sequel",
            Self::SideStory => "side_story",
            Self::SpinOff => "spin_off",
            Self::Adaptation => "adaptation",
            Self::Parent => "parent",
            Self::Summary => "summary",
            Self::Alternative => "alternative",
            Self::Collection => "collection",
        }
    }

    /// Parse from canonical lowercase string.
    pub fn parse(raw: &str) -> Result<Self, DomainError> {
        match raw {
            "prequel" => Ok(Self::Prequel),
            "sequel" => Ok(Self::Sequel),
            "side_story" => Ok(Self::SideStory),
            "spin_off" => Ok(Self::SpinOff),
            "adaptation" => Ok(Self::Adaptation),
            "parent" => Ok(Self::Parent),
            "summary" => Ok(Self::Summary),
            "alternative" => Ok(Self::Alternative),
            "collection" => Ok(Self::Collection),
            other => Err(DomainError::InvalidSmartView(format!(
                "unknown relation_type `{other}`"
            ))),
        }
    }
}

/// Episode classification supporting AniDB special/credit/regular semantics.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EpisodeKind {
    /// Main numbered episode.
    Regular,
    /// OVA/bonus/special episode.
    Special,
    /// Opening/ending creditless sequence.
    Credit,
    /// Promotional trailer/PV.
    Trailer,
    /// Parody short.
    Parody,
    /// Uncategorized episode.
    Other,
}

impl EpisodeKind {
    /// Stable wire/SQL representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Regular => "regular",
            Self::Special => "special",
            Self::Credit => "credit",
            Self::Trailer => "trailer",
            Self::Parody => "parody",
            Self::Other => "other",
        }
    }
}

/// External identifier with full provenance.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExternalId {
    /// Provider namespace (e.g., `anidb`, `anilist`, `tmdb`, `tvdb`, `imdb`).
    pub provider: String,
    /// Domain scope of the external identifier.
    pub domain: MediaDomain,
    /// Provider-specific ID value.
    pub value: String,
    /// Mapping confidence in `0.0..=1.0`.
    pub confidence: f32,
    /// Plugin ID that asserted this mapping.
    pub source_plugin_id: String,
}

/// Language-tagged text entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalizedText {
    /// BCP-47 language tag (e.g., `en`, `ja`, `ja-Latn`).
    pub language: String,
    /// Localized string value.
    pub value: String,
}

/// Artwork reference with provenance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Artwork {
    /// Artwork slot (`poster`, `banner`, `backdrop`, `logo`, `thumb`).
    pub kind: String,
    /// HTTPS URL.
    pub url: String,
    /// Optional pixel width.
    pub width: Option<u32>,
    /// Optional pixel height.
    pub height: Option<u32>,
    /// Language tag.
    pub language: String,
    /// Plugin ID providing this artwork.
    pub source_plugin_id: String,
}

/// Directed edge between two canonical media records.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanonicalRelation {
    /// Directed relationship type.
    pub relation_type: RelationType,
    /// Target canonical UUID.
    pub target_id: Uuid,
    /// Plugin ID that reported this relation.
    pub source_plugin_id: String,
}

/// Canonical episode metadata.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CanonicalEpisode {
    /// Immutable UUIDv7 episode identifier.
    pub canonical_episode_id: Uuid,
    /// Owning canonical media UUID.
    pub canonical_media_id: Uuid,
    /// Episode kind.
    pub kind: EpisodeKind,
    /// Season number (used for non-anime `Show`; typically `None` for entry-based `Anime`).
    pub season_number: Option<u32>,
    /// Episode index within the entry/season.
    pub episode_number: u32,
    /// Optional absolute numbering.
    pub absolute_number: Option<u32>,
    /// Localized episode titles.
    pub titles: Vec<LocalizedText>,
    /// Optional air timestamp.
    pub aired_at: Option<OffsetDateTime>,
    /// Optional duration in seconds.
    pub runtime_seconds: Option<u32>,
}

/// Canonical media record owned by Suyori core.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CanonicalMedia {
    /// Immutable internal UUIDv7 identifier.
    pub canonical_id: Uuid,
    /// Disjoint media domain.
    pub domain: MediaDomain,
    /// Anime-specific entry format (`None` for `Show` and `Movie`).
    pub anime_format: Option<AnimeFormat>,
    /// Release lifecycle status.
    pub release_status: ReleaseStatus,
    /// Primary display title.
    pub primary_title: String,
    /// All localized titles.
    pub titles: Vec<LocalizedText>,
    /// All localized synopses.
    pub synopses: Vec<LocalizedText>,
    /// Release year.
    pub release_year: Option<u32>,
    /// Optional start date.
    pub started_at: Option<OffsetDateTime>,
    /// Optional end date.
    pub ended_at: Option<OffsetDateTime>,
    /// Total regular episodes if known.
    pub total_episodes: Option<u32>,
    /// Average episode/film runtime in seconds.
    pub runtime_seconds: Option<u32>,
    /// Genres.
    pub genres: Vec<String>,
    /// Descriptive tags.
    pub tags: Vec<String>,
    /// Studios/networks.
    pub studios: Vec<String>,
    /// Normalized community score (`0.0..=100.0`).
    pub community_score: Option<f32>,
    /// Artwork collection.
    pub artwork: Vec<Artwork>,
    /// Explicit adult content marker.
    pub is_adult: bool,
    /// Optional franchise root UUID for SmartView franchise deduplication.
    pub franchise_root_id: Option<Uuid>,
    /// Verified external identifiers across providers.
    pub external_ids: Vec<ExternalId>,
    /// Directed outgoing canonical relationships.
    pub relations: Vec<CanonicalRelation>,
    /// Last metadata update timestamp.
    pub updated_at: OffsetDateTime,
}

impl CanonicalMedia {
    /// Enforce domain invariants (e.g. `anime_format` is only valid for `Anime`).
    pub fn validate(&self) -> Result<(), DomainError> {
        if self.domain != MediaDomain::Anime && self.anime_format.is_some() {
            return Err(DomainError::DomainViolation(format!(
                "anime_format cannot be set on domain `{}`",
                self.domain.as_str()
            )));
        }
        for ext in &self.external_ids {
            if ext.domain != self.domain {
                return Err(DomainError::DomainViolation(format!(
                    "external id `{}:{}` belongs to domain `{}` instead of `{}`",
                    ext.provider,
                    ext.value,
                    ext.domain.as_str(),
                    self.domain.as_str()
                )));
            }
        }
        Ok(())
    }
}

/// Raw metadata snapshot contributed by a single thin metadata plugin.
#[derive(Debug, Clone)]
pub struct MetadataContribution {
    /// Contributing plugin ID (e.g., `metadata_anidb`, `metadata_anilist`).
    pub plugin_id: String,
    /// Reported media domain (must match target canonical domain).
    pub domain: MediaDomain,
    /// Optional anime format.
    pub anime_format: Option<AnimeFormat>,
    /// Reported release status.
    pub release_status: ReleaseStatus,
    /// Localized titles.
    pub titles: Vec<LocalizedText>,
    /// Localized synopses.
    pub synopses: Vec<LocalizedText>,
    /// Release year.
    pub release_year: Option<u32>,
    /// Start date.
    pub started_at: Option<OffsetDateTime>,
    /// End date.
    pub ended_at: Option<OffsetDateTime>,
    /// Episode count.
    pub total_episodes: Option<u32>,
    /// Average runtime seconds.
    pub runtime_seconds: Option<u32>,
    /// Genres.
    pub genres: Vec<String>,
    /// Tags.
    pub tags: Vec<String>,
    /// Studios.
    pub studios: Vec<String>,
    /// Community score.
    pub community_score: Option<f32>,
    /// Artwork list.
    pub artwork: Vec<Artwork>,
    /// Adult flag.
    pub is_adult: bool,
    /// External identifiers reported by this plugin.
    pub external_ids: Vec<ExternalId>,
    /// Resolved canonical relations reported by this plugin.
    pub relations: Vec<CanonicalRelation>,
}

/// Merge multiple plugin metadata contributions into a single [`CanonicalMedia`]
/// using declarative per-field plugin precedence lists from `ServerConfig.metadata.domain_precedence`.
pub fn merge_metadata(
    canonical_id: Uuid,
    domain: MediaDomain,
    contributions: &[MetadataContribution],
    field_precedence: &BTreeMap<String, Vec<String>>,
    franchise_root_id: Option<Uuid>,
    now: OffsetDateTime,
) -> Result<CanonicalMedia, DomainError> {
    if contributions.is_empty() {
        return Err(DomainError::DomainViolation(
            "cannot build CanonicalMedia from zero metadata contributions".into(),
        ));
    }
    for c in contributions {
        if c.domain != domain {
            return Err(DomainError::DomainViolation(format!(
                "plugin `{}` returned domain `{}` for canonical domain `{}`",
                c.plugin_id,
                c.domain.as_str(),
                domain.as_str()
            )));
        }
    }

    let ordered = |field: &str| -> Vec<&MetadataContribution> {
        let mut out = Vec::with_capacity(contributions.len());
        let mut used = BTreeSet::new();
        if let Some(pref) = field_precedence.get(field) {
            for pid in pref {
                for (idx, c) in contributions.iter().enumerate() {
                    if &c.plugin_id == pid && used.insert(idx) {
                        out.push(c);
                    }
                }
            }
        }
        for (idx, c) in contributions.iter().enumerate() {
            if used.insert(idx) {
                out.push(c);
            }
        }
        out
    };

    let titles = ordered("titles")
        .into_iter()
        .find(|c| !c.titles.is_empty())
        .map(|c| c.titles.clone())
        .unwrap_or_default();
    let primary_title = titles
        .iter()
        .find(|t| t.language == "en")
        .or_else(|| titles.first())
        .map(|t| t.value.clone())
        .unwrap_or_else(|| canonical_id.to_string());

    let synopses = ordered("synopses")
        .into_iter()
        .find(|c| !c.synopses.is_empty())
        .map(|c| c.synopses.clone())
        .unwrap_or_default();

    let artwork = ordered("artwork")
        .into_iter()
        .find(|c| !c.artwork.is_empty())
        .map(|c| c.artwork.clone())
        .unwrap_or_default();

    let anime_format = if domain == MediaDomain::Anime {
        ordered("anime_format")
            .into_iter()
            .find_map(|c| c.anime_format)
    } else {
        None
    };

    let release_status = ordered("release_status")
        .into_iter()
        .find(|c| c.release_status != ReleaseStatus::Unknown)
        .map(|c| c.release_status)
        .unwrap_or(ReleaseStatus::Unknown);

    let release_year = ordered("release_year")
        .into_iter()
        .find_map(|c| c.release_year);
    let started_at = ordered("started_at").into_iter().find_map(|c| c.started_at);
    let ended_at = ordered("ended_at").into_iter().find_map(|c| c.ended_at);
    let total_episodes = ordered("episodes")
        .into_iter()
        .find_map(|c| c.total_episodes);
    let runtime_seconds = ordered("runtime")
        .into_iter()
        .find_map(|c| c.runtime_seconds);
    let community_score = ordered("community_score")
        .into_iter()
        .find_map(|c| c.community_score);

    let genres = ordered("genres")
        .into_iter()
        .find(|c| !c.genres.is_empty())
        .map(|c| c.genres.clone())
        .unwrap_or_default();
    let tags = ordered("tags")
        .into_iter()
        .find(|c| !c.tags.is_empty())
        .map(|c| c.tags.clone())
        .unwrap_or_default();
    let studios = ordered("studios")
        .into_iter()
        .find(|c| !c.studios.is_empty())
        .map(|c| c.studios.clone())
        .unwrap_or_default();

    let is_adult = contributions.iter().any(|c| c.is_adult);

    // Union external IDs, deduplicating by (provider, value) keeping highest confidence.
    let mut ext_map: BTreeMap<(String, String), ExternalId> = BTreeMap::new();
    for c in contributions {
        for ext in &c.external_ids {
            if ext.domain != domain {
                continue;
            }
            let key = (ext.provider.clone(), ext.value.clone());
            match ext_map.get(&key) {
                Some(existing) if existing.confidence >= ext.confidence => {}
                _ => {
                    ext_map.insert(key, ext.clone());
                }
            }
        }
    }

    // Union directed relations, preserving precedence order for source attribution.
    let mut rel_seen: BTreeSet<(RelationType, Uuid)> = BTreeSet::new();
    let mut relations = Vec::new();
    for c in ordered("relations") {
        for rel in &c.relations {
            if rel_seen.insert((rel.relation_type, rel.target_id)) {
                relations.push(rel.clone());
            }
        }
    }

    let media = CanonicalMedia {
        canonical_id,
        domain,
        anime_format,
        release_status,
        primary_title,
        titles,
        synopses,
        release_year,
        started_at,
        ended_at,
        total_episodes,
        runtime_seconds,
        genres,
        tags,
        studios,
        community_score,
        artwork,
        is_adult,
        franchise_root_id,
        external_ids: ext_map.into_values().collect(),
        relations,
        updated_at: now,
    };
    media.validate()?;
    Ok(media)
}
