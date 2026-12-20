//! Field-specific metadata selection and origin tracking.
use std::collections::{BTreeMap, BTreeSet};

use super::*;

/// Raw metadata snapshot contributed by a single thin metadata plugin.
#[derive(Debug, Clone, Serialize, Deserialize)]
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
    /// Preferred landscape artwork, when supplied.
    #[serde(default)]
    pub backdrop_url: Option<String>,
    /// One-based episode number for the next scheduled airing.
    #[serde(default)]
    pub next_airing_episode: Option<u32>,
    /// Next scheduled premiere, including when the number is unknown.
    #[serde(default)]
    pub next_airing_at: Option<OffsetDateTime>,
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
        .find(|t| t.language.eq_ignore_ascii_case("en"))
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
    let backdrop_url = ordered("artwork")
        .into_iter()
        .find_map(|c| c.backdrop_url.clone());
    // Keep the premiere and its number paired. Another provider may report
    // a different season, or only know an approximate date.
    let next = ordered("episodes")
        .into_iter()
        .filter(|_| domain != MediaDomain::Movie && anime_format != Some(AnimeFormat::Movie))
        .find(|c| c.next_airing_at.is_some());
    let next_airing_at = next.and_then(|c| c.next_airing_at);
    let next_airing_episode = ordered("episodes")
        .into_iter()
        .filter(|c| {
            domain != MediaDomain::Movie
                && anime_format != Some(AnimeFormat::Movie)
                && c.next_airing_at == next_airing_at
        })
        .find_map(|c| c.next_airing_episode);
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
        backdrop_url,
        next_airing_episode,
        next_airing_at,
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
