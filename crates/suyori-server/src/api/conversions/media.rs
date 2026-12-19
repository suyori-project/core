//! Convert between canonical media, Public API records and plugin metadata.
use suyori_contracts::buffa::{EnumValue, MessageField};
use suyori_contracts::suyori::api::v1::CanonicalMedia as ProtoCanonicalMedia;
use suyori_contracts::suyori::common::v1::{
    AnimeFormat as ProtoAnimeFormat, Artwork as ProtoArtwork, CanonicalRef,
    EpisodeKind as ProtoEpisodeKind, EpisodeRef, ExternalId as ProtoExternalId,
    LocalizedText as ProtoLocalizedText, ReleaseStatus as ProtoReleaseStatus,
};
use suyori_contracts::suyori::plugin::v1::{
    EpisodeMetadata as ProtoEpisodeMetadata, MediaMetadata as ProtoMediaMetadata,
};
use suyori_domain::media::{
    AnimeFormat, Artwork, CanonicalEpisode, CanonicalMedia, EpisodeKind, ExternalId, LocalizedText,
    MediaDomain, ReleaseStatus,
};
use suyori_domain::sync::LibraryEntryState;
use time::OffsetDateTime;
use uuid::Uuid;

use super::{library_entry_to_proto, proto_domain_to_domain, proto_ts_to_offset};
use crate::ops::to_proto_domain;
use crate::registry::chrono_to_proto_ts;

pub(crate) fn media_to_proto(
    media: &CanonicalMedia,
    profile_id: Uuid,
    entry: Option<&LibraryEntryState>,
) -> ProtoCanonicalMedia {
    let ext_ids: Vec<ProtoExternalId> = media
        .external_ids
        .iter()
        .map(|e| ProtoExternalId {
            provider: e.provider.clone(),
            domain: EnumValue::from(to_proto_domain(e.domain)),
            value: e.value.clone(),
            confidence: e.confidence,
            ..Default::default()
        })
        .collect();

    let canonical_ref = CanonicalRef {
        canonical_id: media.canonical_id.to_string(),
        domain: EnumValue::from(to_proto_domain(media.domain)),
        external_ids: ext_ids,
        ..Default::default()
    };

    let mut titles: Vec<ProtoLocalizedText> = media
        .titles
        .iter()
        .map(|t| ProtoLocalizedText {
            language: t.language.clone(),
            value: t.value.clone(),
            ..Default::default()
        })
        .collect();
    if titles.is_empty() {
        titles.push(ProtoLocalizedText {
            language: "en".into(),
            value: media.primary_title.clone(),
            ..Default::default()
        });
    }

    let metadata = ProtoMediaMetadata {
        domain: EnumValue::from(to_proto_domain(media.domain)),
        anime_format: EnumValue::from(
            media
                .anime_format
                .map(anime_format_to_proto)
                .unwrap_or(ProtoAnimeFormat::ANIME_FORMAT_UNSPECIFIED),
        ),
        release_status: EnumValue::from(release_status_to_proto(media.release_status)),
        titles,
        synopses: media
            .synopses
            .iter()
            .map(|s| ProtoLocalizedText {
                language: s.language.clone(),
                value: s.value.clone(),
                ..Default::default()
            })
            .collect(),
        release_year: media.release_year,
        started_at: media
            .started_at
            .map(chrono_to_proto_ts)
            .map(MessageField::some)
            .unwrap_or_default(),
        ended_at: media
            .ended_at
            .map(chrono_to_proto_ts)
            .map(MessageField::some)
            .unwrap_or_default(),
        total_episodes: media.total_episodes,
        runtime_seconds: media.runtime_seconds,
        genres: media.genres.clone(),
        tags: media.tags.clone(),
        studios: media.studios.clone(),
        community_score: media.community_score,
        artwork: media
            .artwork
            .iter()
            .map(|a| ProtoArtwork {
                kind: a.kind.clone(),
                url: a.url.clone(),
                language: a.language.clone(),
                width: a.width,
                height: a.height,
                ..Default::default()
            })
            .collect(),
        is_adult: media.is_adult,
        ..Default::default()
    };

    let profile_entry = entry
        .map(|e| library_entry_to_proto(profile_id, media, e))
        .map(MessageField::some)
        .unwrap_or_default();

    ProtoCanonicalMedia {
        r#ref: MessageField::some(canonical_ref),
        metadata: MessageField::some(metadata),
        profile_entry,
        ..Default::default()
    }
}

pub(crate) fn episode_to_proto(ep: &CanonicalEpisode) -> ProtoEpisodeMetadata {
    ProtoEpisodeMetadata {
        episode_ref: MessageField::some(EpisodeRef {
            canonical_episode_id: ep.canonical_episode_id.to_string(),
            canonical_media_id: ep.canonical_media_id.to_string(),
            kind: EnumValue::from(episode_kind_to_proto(ep.kind)),
            season_number: ep.season_number,
            episode_number: ep.episode_number,
            absolute_number: ep.absolute_number,
            ..Default::default()
        }),
        titles: ep
            .titles
            .iter()
            .map(|t| ProtoLocalizedText {
                language: t.language.clone(),
                value: t.value.clone(),
                ..Default::default()
            })
            .collect(),
        aired_at: ep
            .aired_at
            .map(chrono_to_proto_ts)
            .map(MessageField::some)
            .unwrap_or_default(),
        runtime_seconds: ep.runtime_seconds,
        ..Default::default()
    }
}

pub(crate) fn proto_metadata_to_canonical(
    canonical_id: Uuid,
    meta: &ProtoMediaMetadata,
    source_plugin_id: &str,
) -> CanonicalMedia {
    let domain = proto_domain_to_domain(meta.domain).unwrap_or(MediaDomain::Anime);
    let titles: Vec<LocalizedText> = meta
        .titles
        .iter()
        .map(|t| LocalizedText {
            language: t.language.clone(),
            value: t.value.clone(),
        })
        .collect();
    let primary_title = titles
        .iter()
        .find(|t| t.language.eq_ignore_ascii_case("en"))
        .or_else(|| titles.first())
        .map(|t| t.value.clone())
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| format!("Untitled ({canonical_id})"));

    let external_ids: Vec<ExternalId> = meta
        .external_ids
        .iter()
        .filter(|e| !e.provider.trim().is_empty() && !e.value.trim().is_empty())
        .map(|e| ExternalId {
            provider: e.provider.to_ascii_lowercase(),
            domain: proto_domain_to_domain(e.domain).unwrap_or(domain),
            value: e.value.clone(),
            confidence: if e.confidence > 0.0 {
                e.confidence
            } else {
                1.0
            },
            source_plugin_id: source_plugin_id.to_owned(),
        })
        .collect();

    CanonicalMedia {
        canonical_id,
        domain,
        anime_format: proto_anime_format_to_domain(meta.anime_format),
        release_status: proto_release_status_to_domain(meta.release_status),
        primary_title,
        titles,
        synopses: meta
            .synopses
            .iter()
            .map(|s| LocalizedText {
                language: s.language.clone(),
                value: s.value.clone(),
            })
            .collect(),
        release_year: meta.release_year.filter(|&y| y > 0),
        started_at: meta.started_at.as_option().and_then(proto_ts_to_offset),
        ended_at: meta.ended_at.as_option().and_then(proto_ts_to_offset),
        total_episodes: meta.total_episodes,
        runtime_seconds: meta.runtime_seconds,
        genres: meta.genres.clone(),
        tags: meta.tags.clone(),
        studios: meta.studios.clone(),
        community_score: meta.community_score,
        artwork: meta
            .artwork
            .iter()
            .map(|a| Artwork {
                kind: if a.kind.trim().is_empty() {
                    "poster".to_owned()
                } else {
                    a.kind.clone()
                },
                url: a.url.clone(),
                language: a.language.clone(),
                width: a.width,
                height: a.height,
                source_plugin_id: source_plugin_id.to_owned(),
            })
            .collect(),
        is_adult: meta.is_adult,
        franchise_root_id: None,
        external_ids,
        relations: Vec::new(),
        updated_at: OffsetDateTime::now_utc(),
    }
}

pub(crate) fn proto_episode_to_canonical(
    canonical_media_id: Uuid,
    ep: &ProtoEpisodeMetadata,
) -> CanonicalEpisode {
    let ep_ref = ep.episode_ref.as_option();
    let kind = ep_ref
        .and_then(|r| r.kind.as_known())
        .map(proto_episode_kind_to_domain)
        .unwrap_or(EpisodeKind::Regular);
    let episode_number = ep_ref.map(|r| r.episode_number).unwrap_or(1).max(1);
    let season_number = ep_ref.and_then(|r| r.season_number);
    let absolute_number = ep_ref.and_then(|r| r.absolute_number);
    let ep_id = ep_ref
        .and_then(|r| Uuid::parse_str(&r.canonical_episode_id).ok())
        .unwrap_or_else(|| {
            deterministic_episode_uuid(canonical_media_id, kind, season_number, episode_number)
        });

    CanonicalEpisode {
        canonical_episode_id: ep_id,
        canonical_media_id,
        kind,
        season_number,
        episode_number,
        absolute_number,
        titles: ep
            .titles
            .iter()
            .map(|t| LocalizedText {
                language: t.language.clone(),
                value: t.value.clone(),
            })
            .collect(),
        aired_at: ep.aired_at.as_option().and_then(proto_ts_to_offset),
        runtime_seconds: ep.runtime_seconds,
    }
}

/// Deterministic UUID for an episode keyed by `(media_id, kind, season, ep_num)` so re-ingestion stays idempotent.
pub(crate) fn deterministic_episode_uuid(
    media_id: Uuid,
    kind: EpisodeKind,
    season_number: Option<u32>,
    episode_number: u32,
) -> Uuid {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(media_id.as_bytes());
    hasher.update(kind.as_str().as_bytes());
    hasher.update(season_number.unwrap_or(0).to_be_bytes());
    hasher.update(episode_number.to_be_bytes());
    let digest = hasher.finalize();
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    bytes[6] = (bytes[6] & 0x0f) | 0x50;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Uuid::from_bytes(bytes)
}

fn anime_format_to_proto(fmt: AnimeFormat) -> ProtoAnimeFormat {
    match fmt {
        AnimeFormat::Tv => ProtoAnimeFormat::ANIME_FORMAT_TV,
        AnimeFormat::Movie => ProtoAnimeFormat::ANIME_FORMAT_MOVIE,
        AnimeFormat::Ova => ProtoAnimeFormat::ANIME_FORMAT_OVA,
        AnimeFormat::Ona => ProtoAnimeFormat::ANIME_FORMAT_ONA,
        AnimeFormat::Special => ProtoAnimeFormat::ANIME_FORMAT_SPECIAL,
        AnimeFormat::Music => ProtoAnimeFormat::ANIME_FORMAT_MUSIC,
    }
}

fn proto_anime_format_to_domain(fmt: EnumValue<ProtoAnimeFormat>) -> Option<AnimeFormat> {
    match fmt.as_known()? {
        ProtoAnimeFormat::ANIME_FORMAT_TV => Some(AnimeFormat::Tv),
        ProtoAnimeFormat::ANIME_FORMAT_MOVIE => Some(AnimeFormat::Movie),
        ProtoAnimeFormat::ANIME_FORMAT_OVA => Some(AnimeFormat::Ova),
        ProtoAnimeFormat::ANIME_FORMAT_ONA => Some(AnimeFormat::Ona),
        ProtoAnimeFormat::ANIME_FORMAT_SPECIAL => Some(AnimeFormat::Special),
        ProtoAnimeFormat::ANIME_FORMAT_MUSIC => Some(AnimeFormat::Music),
        ProtoAnimeFormat::ANIME_FORMAT_UNSPECIFIED => None,
    }
}

fn release_status_to_proto(status: ReleaseStatus) -> ProtoReleaseStatus {
    match status {
        ReleaseStatus::Finished => ProtoReleaseStatus::RELEASE_STATUS_FINISHED,
        ReleaseStatus::Releasing => ProtoReleaseStatus::RELEASE_STATUS_RELEASING,
        ReleaseStatus::NotYetReleased => ProtoReleaseStatus::RELEASE_STATUS_NOT_YET_RELEASED,
        ReleaseStatus::Cancelled => ProtoReleaseStatus::RELEASE_STATUS_CANCELLED,
        ReleaseStatus::Hiatus => ProtoReleaseStatus::RELEASE_STATUS_HIATUS,
        ReleaseStatus::Unknown => ProtoReleaseStatus::RELEASE_STATUS_UNSPECIFIED,
    }
}

fn proto_release_status_to_domain(status: EnumValue<ProtoReleaseStatus>) -> ReleaseStatus {
    match status.as_known() {
        Some(ProtoReleaseStatus::RELEASE_STATUS_FINISHED) => ReleaseStatus::Finished,
        Some(ProtoReleaseStatus::RELEASE_STATUS_RELEASING) => ReleaseStatus::Releasing,
        Some(ProtoReleaseStatus::RELEASE_STATUS_NOT_YET_RELEASED) => ReleaseStatus::NotYetReleased,
        Some(ProtoReleaseStatus::RELEASE_STATUS_CANCELLED) => ReleaseStatus::Cancelled,
        Some(ProtoReleaseStatus::RELEASE_STATUS_HIATUS) => ReleaseStatus::Hiatus,
        _ => ReleaseStatus::Unknown,
    }
}

fn episode_kind_to_proto(kind: EpisodeKind) -> ProtoEpisodeKind {
    match kind {
        EpisodeKind::Regular => ProtoEpisodeKind::EPISODE_KIND_REGULAR,
        EpisodeKind::Special => ProtoEpisodeKind::EPISODE_KIND_SPECIAL,
        EpisodeKind::Credit => ProtoEpisodeKind::EPISODE_KIND_CREDIT,
        EpisodeKind::Trailer => ProtoEpisodeKind::EPISODE_KIND_TRAILER,
        EpisodeKind::Parody => ProtoEpisodeKind::EPISODE_KIND_PARODY,
        EpisodeKind::Other => ProtoEpisodeKind::EPISODE_KIND_OTHER,
    }
}

fn proto_episode_kind_to_domain(kind: ProtoEpisodeKind) -> EpisodeKind {
    match kind {
        ProtoEpisodeKind::EPISODE_KIND_SPECIAL => EpisodeKind::Special,
        ProtoEpisodeKind::EPISODE_KIND_CREDIT => EpisodeKind::Credit,
        ProtoEpisodeKind::EPISODE_KIND_TRAILER => EpisodeKind::Trailer,
        ProtoEpisodeKind::EPISODE_KIND_PARODY => EpisodeKind::Parody,
        ProtoEpisodeKind::EPISODE_KIND_OTHER => EpisodeKind::Other,
        _ => EpisodeKind::Regular,
    }
}
