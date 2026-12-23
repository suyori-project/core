//! Domain-scoped provider keys and records for a tracker whose metadata is unavailable.
use super::*;

pub(super) fn is_placeholder_media(media: &CanonicalMedia, provider: &str, value: &str) -> bool {
    if !media.artwork.is_empty() || !media.synopses.is_empty() {
        return false;
    }
    if media
        .primary_title
        .eq_ignore_ascii_case(&format!("{provider}:{value}"))
    {
        return true;
    }
    media.external_ids.iter().any(|e| {
        media
            .primary_title
            .eq_ignore_ascii_case(&format!("{}:{}", e.provider, e.value))
    })
}

pub(super) fn synthesize_regular_episodes(
    canonical_media_id: Uuid,
    total_episodes: u32,
    runtime_seconds: Option<u32>,
) -> Vec<CanonicalEpisode> {
    (1..=total_episodes)
        .map(|n| CanonicalEpisode {
            canonical_episode_id: deterministic_episode_uuid(
                canonical_media_id,
                EpisodeKind::Regular,
                Some(1),
                n,
            ),
            canonical_media_id,
            kind: EpisodeKind::Regular,
            season_number: Some(1),
            episode_number: n,
            absolute_number: Some(n),
            titles: Vec::new(),
            still_url: None,
            is_filler: None,
            is_recap: None,
            external_ids: Vec::new(),
            aired_at: None,
            runtime_seconds,
        })
        .collect()
}

pub(super) fn build_placeholder_media(
    canonical_id: Uuid,
    domain: MediaDomain,
    primary_ext: &ExternalId,
    all_ext_ids: &[ExternalId],
) -> CanonicalMedia {
    CanonicalMedia {
        canonical_id,
        domain,
        anime_format: None,
        release_status: ReleaseStatus::Unknown,
        primary_title: format!("{}:{}", primary_ext.provider, primary_ext.value),
        titles: Vec::new(),
        synopses: Vec::new(),
        release_year: None,
        started_at: None,
        ended_at: None,
        backdrop_url: None,
        next_airing_episode: None,
        next_airing_at: None,
        total_episodes: None,
        runtime_seconds: None,
        genres: Vec::new(),
        tags: Vec::new(),
        studios: Vec::new(),
        community_score: None,
        artwork: Vec::new(),
        is_adult: false,
        franchise_root_id: None,
        external_ids: all_ext_ids
            .iter()
            .map(|e| DomainExternalId {
                provider: e.provider.to_ascii_lowercase(),
                domain,
                value: e.value.clone(),
                confidence: if e.confidence > 0.0 {
                    e.confidence
                } else {
                    1.0
                },
                source_plugin_id: origin(e),
                globally_unique_episode_id: e.globally_unique_episode_id,
            })
            .collect(),
        relations: Vec::new(),
        updated_at: OffsetDateTime::now_utc(),
    }
}

fn origin(id: &ExternalId) -> String {
    if id.source_plugin_id.is_empty() {
        "library_sync".into()
    } else {
        id.source_plugin_id.clone()
    }
}

pub(super) fn merge_proto_external_ids(
    media: &mut CanonicalMedia,
    all_ext_ids: &[ExternalId],
    domain: MediaDomain,
) {
    for ext in all_ext_ids {
        if !media
            .external_ids
            .iter()
            .any(|e| e.provider.eq_ignore_ascii_case(&ext.provider) && e.value == ext.value)
        {
            media.external_ids.push(DomainExternalId {
                provider: ext.provider.to_ascii_lowercase(),
                domain,
                value: ext.value.clone(),
                confidence: if ext.confidence > 0.0 {
                    ext.confidence
                } else {
                    1.0
                },
                source_plugin_id: origin(ext),
                globally_unique_episode_id: ext.globally_unique_episode_id,
            });
        }
    }
}

pub(super) fn merge_stored_external_ids(target: &mut Vec<ExternalId>, media: &CanonicalMedia) {
    for ext in &media.external_ids {
        push_unique_ext_id(
            target,
            ExternalId {
                provider: ext.provider.clone(),
                domain: EnumValue::from(to_proto_domain(ext.domain)),
                value: ext.value.clone(),
                confidence: ext.confidence,
                source_plugin_id: ext.source_plugin_id.clone(),
                ..Default::default()
            },
        );
    }
}

pub(in crate::api::sync_runtime) fn push_unique_ext_id(
    list: &mut Vec<ExternalId>,
    candidate: ExternalId,
) {
    if !list
        .iter()
        .any(|e| e.provider.eq_ignore_ascii_case(&candidate.provider) && e.value == candidate.value)
    {
        list.push(candidate);
    }
}
