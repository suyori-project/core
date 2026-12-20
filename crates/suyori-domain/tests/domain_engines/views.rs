use super::*;

#[test]
fn smart_view_missed_sequels_compiles_parameterized_sql_and_evaluates_shelves() {
    let now = OffsetDateTime::now_utc();
    let profile_id = Uuid::now_v7();
    let s1_id = Uuid::now_v7();
    let s2_id = Uuid::now_v7();
    let watching_id = Uuid::now_v7();

    let mut dataset = InMemoryDataset::default();
    let make_anime = |id: Uuid, title: &str, relations: Vec<CanonicalRelation>| CanonicalMedia {
        canonical_id: id,
        domain: MediaDomain::Anime,
        anime_format: Some(AnimeFormat::Tv),
        release_status: ReleaseStatus::Finished,
        primary_title: title.into(),
        titles: vec![],
        synopses: vec![],
        release_year: Some(2024),
        started_at: None,
        ended_at: None,
        backdrop_url: None,
        next_airing_episode: None,
        next_airing_at: None,
        total_episodes: Some(12),
        runtime_seconds: Some(1440),
        genres: vec!["Action".into()],
        tags: vec![],
        studios: vec![],
        community_score: Some(85.0),
        artwork: vec![],
        is_adult: false,
        franchise_root_id: None,
        external_ids: vec![],
        relations,
        updated_at: now,
    };

    dataset
        .media
        .insert(s1_id, make_anime(s1_id, "Season 1", vec![]));
    dataset.media.insert(
        s2_id,
        make_anime(
            s2_id,
            "Season 2",
            vec![CanonicalRelation {
                relation_type: RelationType::Prequel,
                target_id: s1_id,
                source_plugin_id: "metadata_anilist".into(),
            }],
        ),
    );
    dataset
        .media
        .insert(watching_id, make_anime(watching_id, "Active Show", vec![]));

    let mut lib = std::collections::HashMap::new();
    lib.insert(
        s1_id,
        LibraryEntryState {
            status: WatchStatus::Completed,
            progress_count: 12,
            rewatch_count: 0,
            score_normalized: Some(90),
            started_at: None,
            completed_at: Some(now),
            notes: String::new(),
            is_private: false,
            custom_lists: vec![],
            updated_at: now,
        },
    );
    lib.insert(
        watching_id,
        LibraryEntryState {
            status: WatchStatus::Watching,
            progress_count: 3,
            rewatch_count: 0,
            score_normalized: None,
            started_at: Some(now),
            completed_at: None,
            notes: String::new(),
            is_private: false,
            custom_lists: vec![],
            updated_at: now,
        },
    );
    dataset.libraries.insert(profile_id, lib);

    let missed_sequels_view = SmartViewDefinition {
        id: "missed_sequels_anime".into(),
        title: "Missed Sequels".into(),
        domain: "anime".into(),
        uses: vec!["home".into()],
        builtin: None,
        base_catalog_ref: None,
        base_view_ref: None,
        filter: Some(Predicate::All {
            all: vec![
                Predicate::Field {
                    field: "library.status".into(),
                    op: "is_null".into(),
                    value: Some(json!(true)),
                },
                Predicate::RelationExists {
                    relation_exists: RelationPredicate {
                        relation_type: "prequel".into(),
                        max_depth: 1,
                        target_where: Box::new(Predicate::Field {
                            field: "library.status".into(),
                            op: "eq".into(),
                            value: Some(json!("completed")),
                        }),
                    },
                },
            ],
        }),
        scoring: vec![ScoringRule {
            when: Predicate::Field {
                field: "media.community_score".into(),
                op: "gte".into(),
                value: Some(json!(80.0)),
            },
            weight: 10.0,
        }],
        sort: vec![SortRule {
            by: "computed_score".into(),
            direction: "desc".into(),
        }],
        deduplicate_by: suyori_config::DeduplicateBy::CanonicalId,
        limit: 20,
    };

    let mut views = BTreeMap::new();
    views.insert(missed_sequels_view.id.clone(), missed_sequels_view.clone());

    // 1. SQL compiler uses parameterized placeholders and rejects injection/unknown fields
    let compiled = compile_smart_view_sql(&missed_sequels_view, profile_id, &views)
        .expect("SQL compilation succeeds");
    assert!(
        compiled
            .sql
            .contains("EXISTS (SELECT 1 FROM media_relations r")
    );
    assert!(compiled.sql.contains("$1"));
    assert!(!compiled.sql.contains("completed")); // parameter bound, never interpolated!

    // 2. In-memory evaluator finds exactly Season 2
    let evaluated =
        evaluate_smart_view_in_memory(&missed_sequels_view, &dataset, profile_id, &views)
            .expect("in-memory evaluation succeeds");
    assert_eq!(evaluated.len(), 1);
    assert_eq!(evaluated[0].canonical_id, s2_id);
    assert_eq!(evaluated[0].computed_score, 10.0);

    // 3. Layout evaluation enforces cross-shelf exclusions
    let layout = LayoutDefinition {
        placement: "home".into(),
        shelves: vec![
            ShelfDefinition {
                id: "shelf_missed".into(),
                title: "Missed Sequels".into(),
                source: ShelfSource::SmartView {
                    smart_view_ref: "missed_sequels_anime".into(),
                },
                max_items: 10,
                exclude_items_from_shelves: vec![],
                visible_to_roles: vec!["viewer".into()],
                empty_behavior: "hide".into(),
                degraded_behavior: "serve_stale".into(),
            },
            ShelfDefinition {
                id: "shelf_dup".into(),
                title: "Duplicate Excluded".into(),
                source: ShelfSource::SmartView {
                    smart_view_ref: "missed_sequels_anime".into(),
                },
                max_items: 10,
                exclude_items_from_shelves: vec!["shelf_missed".into()],
                visible_to_roles: vec!["viewer".into()],
                empty_behavior: "hide".into(),
                degraded_behavior: "serve_stale".into(),
            },
        ],
    };
    let policy = ShelfPolicy {
        allow_profile_overrides: true,
        locked_shelf_ids: vec![],
    };
    let roles = BTreeSet::from(["viewer".to_string()]);
    let shelves = evaluate_layout(&layout, &policy, &roles, &views, &dataset, profile_id, None)
        .expect("layout evaluation succeeds");
    assert_eq!(shelves.len(), 1);
    assert_eq!(shelves[0].shelf_id, "shelf_missed");
    assert_eq!(shelves[0].items, vec![s2_id]);
}

#[test]
fn smart_view_supports_schema_fields_in_library_score_and_unwatched() {
    let now = OffsetDateTime::now_utc();
    let profile_id = Uuid::now_v7();
    let high_id = Uuid::now_v7();
    let low_id = Uuid::now_v7();
    let outside_id = Uuid::now_v7();

    let mut dataset = InMemoryDataset::default();
    let make_anime =
        |id: Uuid, title: &str, total_eps: u32, status: ReleaseStatus| CanonicalMedia {
            canonical_id: id,
            domain: MediaDomain::Anime,
            anime_format: Some(AnimeFormat::Tv),
            release_status: status,
            primary_title: title.into(),
            titles: vec![],
            synopses: vec![],
            release_year: Some(2025),
            started_at: Some(now - Duration::days(30)),
            ended_at: None,
            backdrop_url: None,
            next_airing_episode: None,
            next_airing_at: None,
            total_episodes: Some(total_eps),
            runtime_seconds: Some(1440),
            genres: vec!["Drama".into()],
            tags: vec![],
            studios: vec![],
            community_score: Some(88.0),
            artwork: vec![],
            is_adult: false,
            franchise_root_id: None,
            external_ids: vec![],
            relations: vec![],
            updated_at: now,
        };

    dataset.media.insert(
        high_id,
        make_anime(high_id, "Alpha", 12, ReleaseStatus::Releasing),
    );
    dataset.media.insert(
        low_id,
        make_anime(low_id, "Beta", 12, ReleaseStatus::Finished),
    );
    dataset.media.insert(
        outside_id,
        make_anime(outside_id, "Gamma", 24, ReleaseStatus::Releasing),
    );

    dataset
        .episodes
        .insert(high_id, airing::season(high_id, 12, 6));
    let mut lib = std::collections::HashMap::new();
    lib.insert(
        high_id,
        LibraryEntryState {
            status: WatchStatus::Watching,
            progress_count: 5,
            rewatch_count: 0,
            score_normalized: Some(95),
            started_at: Some(now - Duration::days(10)),
            completed_at: None,
            notes: String::new(),
            is_private: false,
            custom_lists: vec![],
            updated_at: now - Duration::days(2),
        },
    );
    lib.insert(
        low_id,
        LibraryEntryState {
            status: WatchStatus::Completed,
            progress_count: 12,
            rewatch_count: 0,
            score_normalized: Some(70),
            started_at: Some(now - Duration::days(20)),
            completed_at: Some(now - Duration::days(5)),
            notes: String::new(),
            is_private: false,
            custom_lists: vec![],
            updated_at: now - Duration::days(5),
        },
    );
    dataset.libraries.insert(profile_id, lib);

    let view = SmartViewDefinition {
        id: "high_rated_active".into(),
        title: "High Rated Unwatched".into(),
        domain: "anime".into(),
        uses: vec!["home".into()],
        builtin: None,
        base_catalog_ref: None,
        base_view_ref: None,
        filter: Some(Predicate::All {
            all: vec![
                Predicate::Field {
                    field: "library.in_library".into(),
                    op: "eq".into(),
                    value: Some(json!(true)),
                },
                Predicate::Field {
                    field: "library.score".into(),
                    op: "gte".into(),
                    value: Some(json!(80)),
                },
                Predicate::Field {
                    field: "library.has_unwatched_aired_episodes".into(),
                    op: "eq".into(),
                    value: Some(json!(true)),
                },
                Predicate::Field {
                    field: "media.has_unaired_episodes".into(),
                    op: "eq".into(),
                    value: Some(json!(true)),
                },
            ],
        }),
        scoring: vec![],
        sort: vec![
            SortRule {
                by: "library.score".into(),
                direction: "desc".into(),
            },
            SortRule {
                by: "media.title".into(),
                direction: "asc".into(),
            },
        ],
        deduplicate_by: suyori_config::DeduplicateBy::CanonicalId,
        limit: 10,
    };

    let mut views = BTreeMap::new();
    views.insert(view.id.clone(), view.clone());

    let compiled = compile_smart_view_sql(&view, profile_id, &views).expect("SQL compiles cleanly");
    assert!(compiled.sql.contains("l.score_normalized"));
    assert!(compiled.sql.contains("ORDER BY l.score_normalized DESC"));

    let evaluated = evaluate_smart_view_in_memory(&view, &dataset, profile_id, &views)
        .expect("in-memory evaluation succeeds");
    assert_eq!(evaluated.len(), 1);
    assert_eq!(evaluated[0].canonical_id, high_id);
}
