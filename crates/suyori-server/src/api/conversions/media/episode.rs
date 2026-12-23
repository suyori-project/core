//! Episode field and identity projection for metadata and public lookups.
use super::*;

pub(crate) fn episode_to_proto(ep: &CanonicalEpisode) -> ProtoEpisodeMetadata {
    ProtoEpisodeMetadata {
        episode_ref: MessageField::some(EpisodeRef {
            canonical_episode_id: ep.canonical_episode_id.to_string(),
            canonical_media_id: ep.canonical_media_id.to_string(),
            kind: EnumValue::from(episode_kind_to_proto(ep.kind)),
            season_number: ep.season_number,
            episode_number: Some(ep.episode_number),
            absolute_number: ep.absolute_number,
            external_ids: ep
                .external_ids
                .iter()
                .map(|e| ProtoExternalId {
                    provider: e.provider.clone(),
                    value: e.value.clone(),
                    domain: to_proto_domain(e.domain).into(),
                    confidence: e.confidence,
                    source_plugin_id: e.source_plugin_id.clone(),
                    globally_unique_episode_id: e.globally_unique_episode_id,
                    ..Default::default()
                })
                .collect(),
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
        still_url: ep.still_url.clone(),
        is_filler: ep.is_filler,
        is_recap: ep.is_recap,
        runtime_seconds: ep.runtime_seconds,
        ..Default::default()
    }
}

pub(crate) fn proto_episode_to_canonical(
    canonical_media_id: Uuid,
    ep: &ProtoEpisodeMetadata,
    domain: MediaDomain,
    source: &str,
) -> CanonicalEpisode {
    let ep_ref = ep.episode_ref.as_option();
    let kind = ep_ref
        .and_then(|r| r.kind.as_known())
        .map(proto_episode_kind_to_domain)
        .unwrap_or(EpisodeKind::Regular);
    let episode_number = ep_ref.and_then(|r| r.episode_number).unwrap_or(1);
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
        still_url: image(ep.still_url.as_deref(), &ep.artwork, "still"),
        is_filler: ep.is_filler,
        is_recap: ep.is_recap,
        external_ids: ep
            .episode_ref
            .external_ids
            .iter()
            .filter(|e| {
                proto_domain_to_domain(e.domain) == Some(domain)
                    && !e.provider.trim().is_empty()
                    && !e.value.trim().is_empty()
            })
            .map(|e| ExternalId {
                provider: e.provider.trim().to_ascii_lowercase(),
                domain,
                value: e.value.trim().to_owned(),
                confidence: if e.confidence > 0.0 {
                    e.confidence.min(1.0)
                } else {
                    1.0
                },
                source_plugin_id: source.to_owned(),
                globally_unique_episode_id: e.globally_unique_episode_id,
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
    match season_number {
        Some(season) => {
            hasher.update([1u8]);
            hasher.update(season.to_be_bytes());
        }
        None => {
            hasher.update([0u8]);
        }
    }
    hasher.update(episode_number.to_be_bytes());
    let digest = hasher.finalize();
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    bytes[6] = (bytes[6] & 0x0f) | 0x50;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Uuid::from_bytes(bytes)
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
