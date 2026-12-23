use super::*;
use suyori_domain::media::{CanonicalEpisode, EpisodeKind};

pub(super) fn season(id: Uuid, total: u32, aired: u32) -> Vec<CanonicalEpisode> {
    let now = OffsetDateTime::now_utc();
    (1..=total)
        .map(|number| CanonicalEpisode {
            canonical_episode_id: Uuid::now_v7(),
            canonical_media_id: id,
            kind: EpisodeKind::Regular,
            season_number: Some(1),
            episode_number: number,
            absolute_number: Some(number),
            titles: vec![],
            runtime_seconds: None,
            aired_at: Some(
                now + Duration::days(i64::from(number) - i64::from(aired)) - Duration::hours(1),
            ),
            still_url: None,
            is_filler: None,
            is_recap: None,
            external_ids: vec![],
        })
        .collect()
}

fn title(id: Uuid, domain: MediaDomain) -> CanonicalMedia {
    CanonicalMedia {
        canonical_id: id,
        domain,
        anime_format: (domain == MediaDomain::Anime).then_some(AnimeFormat::Tv),
        release_status: ReleaseStatus::Releasing,
        primary_title: "A season".into(),
        titles: vec![],
        synopses: vec![],
        release_year: None,
        started_at: None,
        ended_at: None,
        backdrop_url: None,
        next_airing_episode: None,
        next_airing_at: None,
        total_episodes: Some(24),
        runtime_seconds: None,
        genres: vec![],
        tags: vec![],
        studios: vec![],
        community_score: None,
        artwork: vec![],
        is_adult: false,
        franchise_root_id: None,
        external_ids: vec![],
        relations: vec![],
        updated_at: OffsetDateTime::now_utc(),
    }
}

fn entry(status: WatchStatus, progress_count: u32) -> LibraryEntryState {
    LibraryEntryState {
        status,
        progress_count,
        rewatch_count: 0,
        score_normalized: None,
        started_at: None,
        completed_at: None,
        notes: String::new(),
        is_private: false,
        custom_lists: vec![],
        updated_at: OffsetDateTime::now_utc(),
    }
}

fn selected(
    dataset: &InMemoryDataset,
    profile: Uuid,
    sequels: bool,
) -> Result<BTreeSet<Uuid>, DomainError> {
    let view = SmartViewDefinition {
        id: "airings".into(),
        title: "Airings".into(),
        domain: "mixed".into(),
        uses: vec!["home".into()],
        builtin: sequels.then(|| "sequels_you_missed".into()),
        base_catalog_ref: None,
        base_view_ref: None,
        filter: (!sequels).then(|| Predicate::Field {
            field: "library.has_unwatched_aired_episodes".into(),
            op: "eq".into(),
            value: Some(json!(true)),
        }),
        scoring: vec![],
        sort: vec![],
        deduplicate_by: Default::default(),
        limit: 20,
    };
    let known = BTreeMap::from([(view.id.clone(), view.clone())]);
    compile_smart_view_sql(&view, profile, &known)?;
    Ok(
        evaluate_smart_view_in_memory(&view, dataset, profile, &known)?
            .into_iter()
            .map(|item| item.canonical_id)
            .collect(),
    )
}

#[test]
fn airing_requires_dates_except_for_missing_finished_episodes() -> Result<(), DomainError> {
    let id = Uuid::now_v7();
    let owner = Uuid::now_v7();
    let mut data = InMemoryDataset::default();
    let mut show = title(id, MediaDomain::Show);
    data.media.insert(id, show.clone());
    data.libraries
        .entry(owner)
        .or_default()
        .insert(id, entry(WatchStatus::Watching, 5));
    let mut episodes = season(id, 24, 5);
    let mut special = episodes[0].clone();
    special.kind = EpisodeKind::Special;
    special.canonical_episode_id = Uuid::now_v7();
    episodes.push(special);
    data.episodes.insert(id, episodes.clone());
    assert!(selected(&data, owner, false)?.is_empty());
    episodes[5].aired_at = None;
    data.episodes.insert(id, episodes.clone());
    assert!(selected(&data, owner, false)?.is_empty());
    episodes[5].aired_at = Some(OffsetDateTime::now_utc());
    data.episodes.insert(id, episodes);
    assert_eq!(selected(&data, owner, false)?, BTreeSet::from([id]));
    assert!(selected(&data, Uuid::now_v7(), false)?.is_empty());

    show.release_status = ReleaseStatus::Finished;
    data.media.insert(id, show);
    data.episodes.insert(id, season(id, 24, 5));
    assert!(selected(&data, owner, false)?.is_empty());
    data.episodes.insert(id, season(id, 5, 5));
    assert_eq!(selected(&data, owner, false)?, BTreeSet::from([id]));
    Ok(())
}

#[test]
fn missed_sequels_follow_forward_edges_for_one_owner_and_domain() -> Result<(), DomainError> {
    let [owner, first, missing, plan, seen, other, upcoming, delayed] =
        std::array::from_fn(|_| Uuid::now_v7());
    let mut data = InMemoryDataset::default();
    let mut prior = title(first, MediaDomain::Anime);
    for id in [missing, plan, seen, other, upcoming, delayed] {
        let mut sequel = title(
            id,
            if id == other {
                MediaDomain::Show
            } else {
                MediaDomain::Anime
            },
        );
        if id == upcoming {
            sequel.release_status = ReleaseStatus::NotYetReleased;
        }
        if id == plan {
            sequel.release_status = ReleaseStatus::Finished;
        }
        data.media.insert(id, sequel);
        prior.relations.push(CanonicalRelation {
            relation_type: RelationType::Sequel,
            target_id: id,
            source_plugin_id: "catalog".into(),
        });
    }
    data.media.insert(first, prior);
    data.episodes.insert(delayed, season(delayed, 24, 0));
    let library = data.libraries.entry(owner).or_default();
    library.insert(first, entry(WatchStatus::Completed, 24));
    library.insert(seen, entry(WatchStatus::Completed, 24));
    library.insert(plan, entry(WatchStatus::PlanToWatch, 0));
    let expected = BTreeSet::from([missing, plan]);
    assert_eq!(selected(&data, owner, true)?, expected);
    assert!(selected(&data, Uuid::now_v7(), true)?.is_empty());
    data.libraries
        .entry(owner)
        .or_default()
        .insert(first, entry(WatchStatus::Watching, 23));
    assert!(selected(&data, owner, true)?.is_empty());
    data.libraries
        .entry(owner)
        .or_default()
        .insert(first, entry(WatchStatus::Watching, 24));
    assert_eq!(selected(&data, owner, true)?, expected);
    data.episodes.insert(first, season(first, 24, 23));
    assert!(selected(&data, owner, true)?.is_empty());
    Ok(())
}

#[test]
fn repeated_enrichment_preserves_explicit_false_and_fills_missing_fields() {
    use suyori_domain::media::episodes::{EpisodeOrigins, merge_episodes};
    let id = Uuid::now_v7();
    let mut canonical = season(id, 1, 0);
    canonical[0].aired_at = None;
    canonical[0].titles = vec![LocalizedText {
        language: "en".into(),
        value: "Curated".into(),
    }];
    let slot = canonical[0].canonical_episode_id;
    let mut primary = canonical[0].clone();
    primary.canonical_episode_id = Uuid::now_v7();
    primary.titles[0].value = "Provider".into();
    primary.is_filler = Some(false);
    let mut fallback = primary.clone();
    fallback.is_filler = Some(true);
    fallback.is_recap = Some(false);
    fallback.aired_at = Some(OffsetDateTime::now_utc());
    fallback.still_url = Some("https://example.org/image.png".into());
    fallback.external_ids.push(ExternalId {
        provider: "tvdb".into(),
        value: "1".into(),
        domain: MediaDomain::Movie,
        confidence: 1.0,
        source_plugin_id: "second".into(),
        globally_unique_episode_id: false,
    });
    let mut sources = EpisodeOrigins::new();
    let order: [String; 2] = ["first".into(), "second".into()];
    for inputs in [
        vec![(order[1].clone(), vec![fallback.clone()])],
        vec![
            (order[0].clone(), vec![primary]),
            (order[1].clone(), vec![fallback.clone()]),
        ],
        vec![(order[1].clone(), vec![fallback.clone()])],
    ] {
        merge_episodes(
            MediaDomain::Show,
            id,
            &mut canonical,
            &mut sources,
            &order,
            inputs,
        );
    }
    assert_eq!(canonical.len(), 1);
    let ep = &canonical[0];
    assert_eq!(ep.canonical_episode_id, slot);
    assert_eq!(ep.is_filler, Some(false));
    assert_eq!(ep.is_recap, Some(false));
    assert_eq!(ep.aired_at, fallback.aired_at);
    assert_eq!(ep.still_url, fallback.still_url);
    assert_eq!(ep.titles[0].value, "Curated");
    assert!(ep.external_ids.is_empty());
}
