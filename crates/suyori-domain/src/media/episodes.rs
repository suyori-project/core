//! Merge only matching canonical slots after provider-specific numbering.
use super::{CanonicalEpisode, EpisodeKind, MediaDomain};
use std::collections::{BTreeMap, HashMap};
use uuid::Uuid;

/// Which provider supplied each optional field of each canonical episode.
pub type EpisodeOrigins = HashMap<Uuid, BTreeMap<String, String>>;

fn slot(domain: MediaDomain, ep: &CanonicalEpisode) -> (EpisodeKind, Option<u32>, u32) {
    let season = if domain == MediaDomain::Anime {
        Some(ep.season_number.unwrap_or(1))
    } else {
        ep.season_number
    };
    (ep.kind, season, ep.episode_number)
}

/// The first responding provider supplies missing slots. Others may fill
/// absent details and add identifiers without replacing canonical IDs.
pub fn merge_episodes(
    domain: MediaDomain,
    media: Uuid,
    episodes: &mut Vec<CanonicalEpisode>,
    origins: &mut EpisodeOrigins,
    order: &[String],
    batches: Vec<(String, Vec<CanonicalEpisode>)>,
) {
    let mut slots: HashMap<_, _> = episodes
        .iter()
        .enumerate()
        .map(|(i, e)| (slot(domain, e), i))
        .collect();
    let rank = |name: &str| order.iter().position(|s| s == name).unwrap_or(usize::MAX);
    for (index, (source, items)) in batches.into_iter().enumerate() {
        for mut incoming in items {
            if incoming.canonical_media_id != media {
                continue;
            }
            incoming.external_ids.retain(|id| id.domain == domain);
            let position = slot(domain, &incoming);
            let Some(&i) = slots.get(&position) else {
                if index == 0 {
                    let mut fields = BTreeMap::new();
                    for (field, known) in [
                        ("titles", !incoming.titles.is_empty()),
                        ("runtime", incoming.runtime_seconds.is_some()),
                        ("aired_at", incoming.aired_at.is_some()),
                        ("still_url", incoming.still_url.is_some()),
                        ("is_filler", incoming.is_filler.is_some()),
                        ("is_recap", incoming.is_recap.is_some()),
                    ] {
                        if known {
                            fields.insert(field.to_owned(), source.clone());
                        }
                    }
                    origins.insert(incoming.canonical_episode_id, fields);
                    slots.insert(position, episodes.len());
                    episodes.push(incoming);
                }
                continue;
            };
            let ep = &mut episodes[i];
            let fields = origins.entry(ep.canonical_episode_id).or_default();
            let mut accept = |field: &str, empty: bool| {
                if empty
                    || field == "runtime" && !fields.contains_key(field)
                    || fields
                        .get(field)
                        .is_some_and(|old| old == &source || rank(&source) < rank(old))
                {
                    fields.insert(field.to_owned(), source.clone());
                    return true;
                }
                false
            };
            // Keep curated titles with no provider attribution.
            if !incoming.titles.is_empty() && accept("titles", ep.titles.is_empty()) {
                ep.titles = incoming.titles;
            }
            if incoming.runtime_seconds.is_some() && accept("runtime", ep.runtime_seconds.is_none())
            {
                ep.runtime_seconds = incoming.runtime_seconds;
            }
            if incoming.aired_at.is_some() && accept("aired_at", ep.aired_at.is_none()) {
                ep.aired_at = incoming.aired_at;
            }
            if incoming.still_url.is_some() && accept("still_url", ep.still_url.is_none()) {
                ep.still_url = incoming.still_url;
            }
            if incoming.is_filler.is_some() && accept("is_filler", ep.is_filler.is_none()) {
                ep.is_filler = incoming.is_filler;
            }
            if incoming.is_recap.is_some() && accept("is_recap", ep.is_recap.is_none()) {
                ep.is_recap = incoming.is_recap;
            }
            for id in incoming.external_ids {
                if let Some(existing) = ep
                    .external_ids
                    .iter_mut()
                    .find(|old| old.provider.eq_ignore_ascii_case(&id.provider))
                {
                    if existing.source_plugin_id == source
                        || rank(&source) < rank(&existing.source_plugin_id)
                    {
                        *existing = id;
                    }
                } else {
                    ep.external_ids.push(id);
                }
            }
        }
    }
    episodes.sort_by_key(|ep| {
        (
            ep.season_number,
            ep.episode_number,
            ep.kind.as_str(),
            ep.canonical_episode_id,
        )
    });
}
