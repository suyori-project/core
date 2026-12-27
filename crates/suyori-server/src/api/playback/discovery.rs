//! Storage and source discovery. Signed URLs are requested only for the selected item.
mod batch;
mod cache;
mod matcher;
mod merge;
mod remote;
mod storage;
pub(crate) use cache::DiscoveryCoalescer;
pub(super) use remote::{remote, valid_progress};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
pub(super) use storage::Intent;
use suyori_config::RankingProfileConfig;

use crate::api::conversions::episode_to_proto;
use crate::ops::to_proto_domain;
use crate::state::CoreState;
use suyori_contracts::buffa::EnumValue;
use suyori_contracts::suyori::common::v1::{CacheProgress, CanonicalRef, EpisodeRef, ExternalId};
use suyori_contracts::suyori::plugin::v1::{ReleaseCandidate, StorageItem};
use suyori_domain::media::{CanonicalEpisode, CanonicalMedia, numbering::Numbering};
use suyori_domain::playback::{
    CandidateInput, EpisodeContext, FallbackDecisionRecord, IntelSignal, MatchTarget,
    derive_playback_coordinates,
};

pub(super) struct Refs {
    pub media: CanonicalRef,
    sizing: EpisodeContext,
    pub episode: Option<EpisodeRef>,
    indexer: CanonicalRef,
    pub search_title: String,
    pub match_target: MatchTarget,
}

impl Refs {
    pub fn new(
        media: &CanonicalMedia,
        episode: Option<&CanonicalEpisode>,
        episodes: &[CanonicalEpisode],
        numbering: &Numbering,
    ) -> Self {
        let ext_ids_proto: Vec<ExternalId> = media
            .external_ids
            .iter()
            .filter(|e| e.domain == media.domain)
            .map(|e| ExternalId {
                provider: e.provider.clone(),
                domain: EnumValue::from(to_proto_domain(e.domain)),
                value: e.value.clone(),
                confidence: e.confidence,
                ..Default::default()
            })
            .collect();
        let canonical_ref_proto = CanonicalRef {
            canonical_id: media.canonical_id.to_string(),
            domain: EnumValue::from(to_proto_domain(media.domain)),
            external_ids: ext_ids_proto.clone(),
            ..Default::default()
        };
        let indexer_ref_proto = build_indexer_canonical_ref(media, &ext_ids_proto);
        let match_target = derive_playback_coordinates(media, episode, numbering);
        let episode_ref = episode
            .filter(|e| e.canonical_media_id == media.canonical_id)
            .and_then(|e| episode_to_proto(e).episode_ref.into_option())
            .map(|mut ep| {
                ep.external_ids
                    .retain(|e| e.domain == to_proto_domain(media.domain));
                if ep.season_number.is_none() {
                    ep.season_number = match_target.expected_season;
                }
                ep.absolute_number = match_target.absolute_number;
                ep
            });
        Self {
            media: canonical_ref_proto,
            sizing: EpisodeContext::new(media, episode, episodes),
            indexer: indexer_ref_proto,
            search_title: media.primary_title.trim().to_owned(),
            episode: episode_ref,
            match_target,
        }
    }
}

#[derive(Clone)]
pub(super) struct StorageMatch {
    pub video: StorageItem,
    pub episode_id: Option<uuid::Uuid>,
    pub sidecars: Vec<StorageItem>,
    pub supports_range: bool,
    pub hash_algorithms: Vec<String>,
}

/// The payload handle is scoped to the returning indexer, even if another
/// indexer uses the same local release ID.
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct ReleaseRoute {
    pub source: String,
    pub indexer: String,
    pub candidate: ReleaseCandidate,
    #[serde(default)]
    pub matched_file: Option<crate::store::acquisition_pg::MatchedFile>,
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub(super) struct Candidates {
    #[serde(skip)]
    pub progress: HashMap<String, CacheProgress>,
    pub inputs: Vec<CandidateInput>,
    pub signals: Vec<IntelSignal>,
    pub diagnostics: Vec<FallbackDecisionRecord>,
    pub acquisition_sources: HashSet<String>,
    #[serde(default)]
    pub async_options: HashSet<String>,
    #[serde(skip)]
    pub storage: HashMap<String, StorageMatch>,
    pub releases: HashMap<String, ReleaseRoute>,
}

pub(super) struct Search<'a> {
    pub profile: &'a crate::store::ProfileRecord,
    pub policy: &'a suyori_domain::playback::PlaybackPolicy,
    pub bypass: bool,
}

impl Search<'_> {
    pub async fn discover(
        &self,
        state: &CoreState,
        media: &CanonicalMedia,
        episodes: &[CanonicalEpisode],
        episode: Option<&CanonicalEpisode>,
        refs: &Refs,
    ) -> Candidates {
        // Keep storage live. Deleting a local file must remove its option
        // immediately, independent of remote indexer cache lifetimes.
        let mut local = Candidates::default();
        let (mut results, ()) = tokio::join!(
            cache::discover(state, refs, self),
            local.discover_storage(
                state,
                media,
                episodes,
                &self.policy.ranking,
                Intent::Playback(episode.map(|ep| ep.canonical_episode_id))
            )
        );
        results.storage = local.storage;
        results.inputs.append(&mut local.inputs);
        results.diagnostics.append(&mut local.diagnostics);
        results
    }
}

fn allows(ranking: &RankingProfileConfig, protocol: &str) -> bool {
    protocol != "unknown"
        && (ranking.allowed_protocols.is_empty()
            || ranking
                .allowed_protocols
                .iter()
                .any(|name| name == protocol))
}

pub(super) fn build_indexer_canonical_ref(
    media: &CanonicalMedia,
    ext_ids_proto: &[ExternalId],
) -> CanonicalRef {
    let mut external_ids = ext_ids_proto.to_vec();
    let domain = EnumValue::from(to_proto_domain(media.domain));
    let mut push_title_hint = |provider: &str, raw: &str| {
        let trimmed = raw.trim();
        if !trimmed.is_empty()
            && !external_ids
                .iter()
                .any(|e| e.provider.eq_ignore_ascii_case(provider))
        {
            external_ids.push(ExternalId {
                provider: provider.into(),
                domain,
                value: trimmed.to_owned(),
                confidence: 1.0,
                ..Default::default()
            });
        }
    };
    push_title_hint("title", &media.primary_title);
    if let Some(romaji) = media.titles.iter().find(|t| {
        let lang = t.language.trim();
        lang.eq_ignore_ascii_case("ja-latn") || lang.eq_ignore_ascii_case("romaji")
    }) {
        push_title_hint("romaji", &romaji.value);
    }
    if let Some(english) = media
        .titles
        .iter()
        .find(|t| t.language.trim().eq_ignore_ascii_case("en"))
        .or_else(|| {
            media.titles.iter().find(|t| {
                t.language
                    .trim()
                    .get(..3)
                    .is_some_and(|prefix| prefix.eq_ignore_ascii_case("en-"))
            })
        })
    {
        push_title_hint("english", &english.value);
    }
    CanonicalRef {
        canonical_id: media.canonical_id.to_string(),
        domain,
        external_ids,
        ..Default::default()
    }
}

impl Candidates {
    fn reject(&mut self, step: &str, id: &str, reason: &str) {
        self.diagnostics.push(FallbackDecisionRecord {
            step: step.into(),
            candidate_id: id.to_owned(),
            outcome: "rejected".into(),
            reason: reason.into(),
        });
    }
}
