//! Strict 3-domain canonical media model (`Anime` | `Show` | `Movie`) and declarative
//! metadata field precedence merger (ADR-0005).

pub mod episodes;
mod metadata;
pub use metadata::{MetadataContribution, merge_metadata};

pub mod numbering;

use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::DomainError;

/// Disjoint canonical media domain.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MediaDomain {
    /// Entry-based anime model, including anime movies (`format = Movie`).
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

/// Episode classification supporting regular, special, credit, trailer, parody, and other entries.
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
    /// Provider namespace (normalized lowercase external ID provider key).
    pub provider: String,
    /// Domain scope of the external identifier.
    pub domain: MediaDomain,
    /// Provider-specific ID value.
    pub value: String,
    /// Mapping confidence in `0.0..=1.0`.
    pub confidence: f32,
    /// Plugin ID that asserted this mapping.
    pub source_plugin_id: String,
    /// True when this episode external ID uniquely identifies the episode across the
    /// entire provider namespace rather than only within its parent media entry.
    #[serde(default)]
    pub globally_unique_episode_id: bool,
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
    /// Episode identifiers in the owning title's domain.
    #[serde(default)]
    pub external_ids: Vec<ExternalId>,
    /// Preferred episode image.
    #[serde(default)]
    pub still_url: Option<String>,
    /// None preserves an unknown classification.
    #[serde(default)]
    pub is_filler: Option<bool>,
    /// None preserves an unknown classification.
    #[serde(default)]
    pub is_recap: Option<bool>,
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
    /// Preferred landscape artwork, when supplied.
    #[serde(default)]
    pub backdrop_url: Option<String>,
    /// One-based episode number for the next scheduled airing.
    #[serde(default)]
    pub next_airing_episode: Option<u32>,
    /// Next scheduled premiere, including when the number is unknown.
    #[serde(default)]
    pub next_airing_at: Option<OffsetDateTime>,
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
