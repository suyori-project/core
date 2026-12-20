//! Gather equivalent releases before any source or intelligence call.
//! Local IDs never establish cross-indexer identity.
use super::super::helpers::{option_id, protocol_name, safe_label};
use super::{Candidates, allows};
use std::collections::{BTreeMap, HashSet};
use suyori_config::RankingProfileConfig;
use suyori_contracts::suyori::plugin::v1::{ReleaseCandidate, ReleaseProtocol};

pub(super) struct Release {
    pub indexer: String,
    pub candidate: ReleaseCandidate,
    pub key: String,
}

impl Release {
    pub fn option(&self, source: &str) -> String {
        option_id("source", source, &self.key)
    }

    fn absorb(&mut self, indexer: &str, mut incoming: ReleaseCandidate) {
        let best = &mut self.candidate;
        // A handle and its local identifier must travel together.
        if best.payload_uri.is_empty() && !incoming.payload_uri.is_empty() {
            self.indexer = indexer.to_owned();
            best.payload_uri = incoming.payload_uri;
            best.candidate_id = incoming.candidate_id;
            best.indexer_name = incoming.indexer_name;
        }
        if safe_label(&incoming.title).len() > safe_label(&best.title).len() {
            best.title = incoming.title;
        }
        best.size_bytes = best.size_bytes.max(incoming.size_bytes);
        best.seeders = best.seeders.max(incoming.seeders);
        best.grabs = best.grabs.max(incoming.grabs);
        best.leechers = best.leechers.max(incoming.leechers);
        if best.published_at.as_option().is_none() {
            best.published_at = incoming.published_at;
        }
        best.release_group = best.release_group.take().or(incoming.release_group);
        best.revision_tag = best.revision_tag.take().or(incoming.revision_tag);
        best.dolby_vision_profile = best.dolby_vision_profile.or(incoming.dolby_vision_profile);
        best.hdr_profile = best.hdr_profile.or(incoming.hdr_profile);
        best.per_episode_size_bytes = best
            .per_episode_size_bytes
            .max(incoming.per_episode_size_bytes);
        best.is_season_pack = best.is_season_pack.max(incoming.is_season_pack);
        best.bit_depth = best.bit_depth.or(incoming.bit_depth);
        best.source_tier = best.source_tier.take().or(incoming.source_tier);
        best.bitrate_kbps = best.bitrate_kbps.max(incoming.bitrate_kbps);
        for (key, value) in incoming.attributes {
            best.attributes.entry(key).or_insert(value);
        }
        for (target, additional) in [
            (&mut best.languages, &mut incoming.languages),
            (&mut best.audio_languages, &mut incoming.audio_languages),
            (
                &mut best.subtitle_languages,
                &mut incoming.subtitle_languages,
            ),
            (&mut best.tags, &mut incoming.tags),
            (
                &mut best.merged_indexer_ids,
                &mut incoming.merged_indexer_ids,
            ),
        ] {
            target.append(additional);
            target.sort();
            target.dedup();
        }
    }
}

fn identity(candidate: &mut ReleaseCandidate) -> Option<String> {
    let protocol = protocol_name(candidate.protocol);
    if protocol == "bittorrent" && !candidate.info_hash.is_empty() {
        let hash = candidate.info_hash.trim().to_ascii_lowercase();
        if (hash.len() == 40 || hash.len() == 68 && hash.starts_with("1220"))
            && hash.bytes().all(|b| b.is_ascii_hexdigit())
        {
            candidate.info_hash = hash.clone();
            return Some(format!("bittorrent:{hash}"));
        }
        return None;
    }
    let value = candidate.content_identity.as_deref()?.trim();
    if value.is_empty()
        || value.len() > 256
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._:-".contains(&b))
    {
        return None;
    }
    // Fingerprints are opaque. Never return a plugin's arbitrary string.
    Some(format!(
        "{protocol}:{}",
        option_id("content", protocol, value)
    ))
}

pub(super) fn merge(
    found: Vec<(String, Vec<ReleaseCandidate>)>,
    ranking: &RankingProfileConfig,
    results: &mut Candidates,
) -> Vec<Release> {
    let mut releases = BTreeMap::<String, Release>::new();
    for (indexer, items) in found {
        let mut seen = HashSet::new();
        for mut item in items.into_iter().take(50) {
            let local = option_id("indexer", &indexer, &item.candidate_id);
            if item.candidate_id.trim().is_empty()
                || !allows(ranking, protocol_name(item.protocol))
                || !seen.insert(item.candidate_id.clone())
            {
                results.reject(
                    "guardrail",
                    &local,
                    "protocol or candidate identity rejected",
                );
                continue;
            }
            item.merged_indexer_ids = vec![indexer.clone()];
            item.content_identity = identity(&mut item);
            let key = item.content_identity.clone().unwrap_or(local);
            if let Some(best) = releases.get_mut(&key) {
                best.absorb(&indexer, item);
            } else {
                releases.insert(
                    key.clone(),
                    Release {
                        indexer: indexer.clone(),
                        candidate: item,
                        key,
                    },
                );
            }
        }
    }
    releases
        .into_values()
        .filter(|release| {
            let size = release.candidate.size_bytes;
            if ranking
                .max_size_bytes
                .is_some_and(|limit| size == 0 || size > limit)
            {
                results.reject(
                    "guardrail",
                    &release.option("indexer"),
                    "unknown or excessive release size",
                );
                return false;
            }
            true
        })
        .collect()
}

/// A plugin may use a local identifier to recognize its own release. Only
/// disambiguate wire collisions here, never in a payload lookup.
pub(super) fn availability(releases: &[Release]) -> Vec<ReleaseCandidate> {
    let mut used = HashSet::new();
    releases
        .iter()
        .map(|release| {
            let mut visible = release.candidate.clone();
            if visible.protocol.as_known() != Some(ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT) {
                visible.payload_uri.clear();
            }
            if !used.insert(visible.candidate_id.clone()) {
                visible.candidate_id = release.option("analysis");
                while !used.insert(visible.candidate_id.clone()) {
                    visible.candidate_id.push('_');
                }
            }
            visible
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn item(id: &str) -> ReleaseCandidate {
        ReleaseCandidate {
            candidate_id: id.into(),
            protocol: ReleaseProtocol::RELEASE_PROTOCOL_BITTORRENT.into(),
            title: "Same display name".into(),
            ..Default::default()
        }
    }

    fn gather(a: ReleaseCandidate, b: ReleaseCandidate) -> Vec<Release> {
        merge(
            vec![("first".into(), vec![a]), ("second".into(), vec![b])],
            &RankingProfileConfig::default(),
            &mut Candidates::default(),
        )
    }

    #[test]
    fn local_ids_and_titles_are_never_cross_indexer_identity() {
        let mut a = item("same");
        for hash in ["", "1234", "not-a-real-hash"] {
            a.info_hash = hash.into();
            let distinct = gather(a.clone(), a.clone());
            assert_eq!(distinct.len(), 2);
            assert_ne!(distinct[0].option("source"), distinct[1].option("source"));
            let batch = availability(&distinct);
            assert_ne!(batch[0].candidate_id, batch[1].candidate_id);
            assert_eq!(distinct[1].candidate.candidate_id, "same");
        }
        a.info_hash.clear();
        a.content_identity = Some("example.invalid/path".into());
        assert_eq!(gather(a.clone(), a.clone()).len(), 2);
        a.content_identity = Some("abc-123".into());
        let mut b = a.clone();
        assert_eq!(gather(a.clone(), b.clone()).len(), 1);
        b.protocol = ReleaseProtocol::RELEASE_PROTOCOL_USENET_NZB.into();
        assert_eq!(gather(a, b).len(), 2);
    }

    #[test]
    fn normalize_v2_and_keep_the_payload_owner_and_local_id() {
        let mut a = item("first-id");
        a.info_hash = format!("1220{}", "AB".repeat(32));
        let mut b = item("second-id");
        b.info_hash = a.info_hash.to_ascii_lowercase();
        b.payload_uri = "private-provider-reference".into();
        let merged = gather(a, b.clone());
        assert_eq!(merged.len(), 1);
        let release = &merged[0];
        assert_eq!(release.indexer, "second");
        assert_eq!(release.candidate.candidate_id, "second-id");
        assert_eq!(release.candidate.info_hash, b.info_hash);
        assert_eq!(release.candidate.payload_uri, b.payload_uri);
        assert!(availability(&merged)[0].payload_uri.is_empty());
        assert_ne!(release.option("a"), release.option("b"));
        let changed = gather(b.clone(), b);
        assert_eq!(release.option("a"), changed[0].option("a"));
    }
}
