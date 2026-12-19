use std::collections::{BTreeMap, BTreeSet};

use serde_json::json;
use suyori_config::{
    DeliveryPolicyConfig, LayoutDefinition, Predicate, RankingProfileConfig, RelationPredicate,
    ScoringRule, ShelfDefinition, ShelfPolicy, ShelfSource, SmartViewDefinition, SortRule,
};
use suyori_domain::DomainError;
use suyori_domain::export::{
    ExportBundleInput, ExportScope, read_and_verify_export_archive, write_export_archive,
};
use suyori_domain::media::{
    AnimeFormat, CanonicalMedia, CanonicalRelation, ExternalId, LocalizedText, MediaDomain,
    MetadataContribution, RelationType, ReleaseStatus, merge_metadata,
};
use suyori_domain::playback::{
    CandidateAvailabilityState, CandidateInput, ClientProfile, DeliveryMode, IntelSignal,
    StreamSpec, TransformWorkerSnapshot, negotiate_delivery, parse_release_title, rank_candidates,
};
use suyori_domain::smart_view::{
    InMemoryDataset, compile_smart_view_sql, evaluate_layout, evaluate_smart_view_in_memory,
};
use suyori_domain::sync::{
    ConflictPolicy, LibraryEntryState, SyncReconcilePolicy, SyncRole, TrackerCapabilities,
    UnsupportedStatusStrategy, WatchStatus, reconcile_entry, scale_score_from_normalized,
    scale_score_to_normalized,
};
use suyori_domain::watch_together::{
    DEFAULT_DRIFT_TOLERANCE_SECONDS, LeaveOutcome, WatchTogetherRoomState, needs_seek_correction,
};
use time::{Duration, OffsetDateTime};
use uuid::Uuid;

#[test]
fn metadata_merger_respects_per_field_precedence_and_blocks_cross_domain() {
    let now = OffsetDateTime::now_utc();
    let canonical_id = Uuid::now_v7();
    let anidb = MetadataContribution {
        plugin_id: "metadata_anidb".into(),
        domain: MediaDomain::Anime,
        anime_format: Some(AnimeFormat::Tv),
        release_status: ReleaseStatus::Finished,
        titles: vec![LocalizedText {
            language: "en".into(),
            value: "Frieren (AniDB Title)".into(),
        }],
        synopses: vec![],
        release_year: Some(2023),
        started_at: None,
        ended_at: None,
        total_episodes: Some(28),
        runtime_seconds: Some(1440),
        genres: vec!["Fantasy".into()],
        tags: vec!["Magic".into()],
        studios: vec!["Madhouse".into()],
        community_score: Some(91.0),
        artwork: vec![],
        is_adult: false,
        external_ids: vec![ExternalId {
            provider: "anidb".into(),
            domain: MediaDomain::Anime,
            value: "17617".into(),
            confidence: 1.0,
            source_plugin_id: "metadata_anidb".into(),
        }],
        relations: vec![],
    };
    let anilist = MetadataContribution {
        plugin_id: "metadata_anilist".into(),
        domain: MediaDomain::Anime,
        anime_format: Some(AnimeFormat::Tv),
        release_status: ReleaseStatus::Finished,
        titles: vec![LocalizedText {
            language: "en".into(),
            value: "Frieren: Beyond Journey's End".into(),
        }],
        synopses: vec![LocalizedText {
            language: "en".into(),
            value: "After a ten-year quest...".into(),
        }],
        release_year: Some(2023),
        started_at: None,
        ended_at: None,
        total_episodes: Some(28),
        runtime_seconds: Some(1440),
        genres: vec!["Adventure".into(), "Fantasy".into()],
        tags: vec![],
        studios: vec!["Madhouse".into()],
        community_score: Some(93.0),
        artwork: vec![],
        is_adult: false,
        external_ids: vec![ExternalId {
            provider: "anilist".into(),
            domain: MediaDomain::Anime,
            value: "154587".into(),
            confidence: 1.0,
            source_plugin_id: "metadata_anilist".into(),
        }],
        relations: vec![],
    };

    let mut precedence = BTreeMap::new();
    precedence.insert(
        "titles".into(),
        vec!["metadata_anilist".into(), "metadata_anidb".into()],
    );
    precedence.insert(
        "episodes".into(),
        vec!["metadata_anidb".into(), "metadata_anilist".into()],
    );

    let merged = merge_metadata(
        canonical_id,
        MediaDomain::Anime,
        &[anidb.clone(), anilist],
        &precedence,
        None,
        now,
    )
    .expect("merge should succeed");

    assert_eq!(merged.primary_title, "Frieren: Beyond Journey's End");
    assert_eq!(merged.external_ids.len(), 2);
    assert_eq!(merged.total_episodes, Some(28));

    // Reject cross-domain mix
    let err = merge_metadata(
        canonical_id,
        MediaDomain::Movie,
        &[anidb],
        &precedence,
        None,
        now,
    );
    assert!(matches!(err, Err(DomainError::DomainViolation(_))));
}

#[test]
fn three_way_sync_preserves_paused_status_on_partial_capability_tracker() {
    let now = OffsetDateTime::now_utc();
    // Tracker only supports watching/completed/plan_to_watch/dropped (no `paused`).
    let caps = TrackerCapabilities {
        supported_domains: BTreeSet::from([MediaDomain::Anime]),
        supported_statuses: BTreeSet::from([
            WatchStatus::Watching,
            WatchStatus::Completed,
            WatchStatus::PlanToWatch,
            WatchStatus::Dropped,
        ]),
        supports_pull: true,
        supports_push: true,
        supports_rewatch_count: false,
        supports_notes: false,
        supports_custom_lists: false,
        supports_private_flag: false,
        score_max: 10,
        score_step: 1.0,
    };
    let policy = SyncReconcilePolicy {
        role: SyncRole::Bidirectional,
        conflict_policy: ConflictPolicy::NonRegressiveMerge,
        unsupported_status_strategy: UnsupportedStatusStrategy::SkipStatusPush,
        status_fallback_map: BTreeMap::new(),
    };

    let base = LibraryEntryState {
        status: WatchStatus::Watching,
        progress_count: 4,
        rewatch_count: 0,
        score_normalized: Some(80),
        started_at: None,
        completed_at: None,
        notes: String::new(),
        is_private: false,
        custom_lists: vec![],
        updated_at: now - Duration::hours(2),
    };
    let mut local = base.clone();
    local.status = WatchStatus::Paused;
    local.progress_count = 6;

    // Remote still reports `watching` at ep 5 (echoing degraded status)
    let mut remote = base.clone();
    remote.status = WatchStatus::Watching;
    remote.progress_count = 5;

    let outcome = reconcile_entry(
        Some(&local),
        Some(&remote),
        Some(&base),
        &caps,
        &policy,
        now,
    )
    .expect("reconcile outcome");

    // Local Paused is NEVER overwritten by remote Watching; higher progress (6) wins.
    assert_eq!(outcome.merged_local.status, WatchStatus::Paused);
    assert_eq!(outcome.merged_local.progress_count, 6);
    assert!(outcome.conflicts.is_empty());

    // Push updates episode progress to 6 while omitting unsupported `Paused` status.
    let push = outcome.remote_push.expect("should push progress delta");
    assert_eq!(push.status, None);
    assert_eq!(push.progress_count, 6);

    // Lossless score scaling check.
    assert_eq!(scale_score_to_normalized(7.5, 10), Some(75));
    assert_eq!(scale_score_from_normalized(85, 10, 0.5), Some(8.5));
}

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
fn playback_guardrails_and_delivery_negotiation_cascade_transparently() {
    let parsed =
        parse_release_title("[Judas] Frieren - 01 [1080p][HEVC x265 10bit][Dual-Audio][FLAC].mkv");
    assert_eq!(parsed.release_group.as_deref(), Some("Judas"));
    assert_eq!(parsed.height, Some(1080));
    assert_eq!(parsed.video_codec.as_deref(), Some("hevc"));
    assert_eq!(parsed.audio_codec.as_deref(), Some("flac"));
    assert_eq!(parsed.container.as_deref(), Some("mkv"));
    assert!(parsed.is_10bit);
    assert!(parsed.is_dual_audio);

    let profile = RankingProfileConfig {
        cached_only: true,
        max_size_bytes: Some(5_000_000_000),
        allowed_protocols: vec!["http_direct".into(), "storage_path".into()],
        rule_packs: vec![],
        signal_weights: BTreeMap::from([("preferred_release".into(), 500)]),
    };
    let delivery = DeliveryPolicyConfig {
        prefer_direct_redirect: true,
        allow_lossless_remux: true,
        allow_audio_transcode: true,
        allow_video_transcode: false,
        preserve_ass_subtitles: true,
        preserve_embedded_fonts: true,
        preserve_chapters: true,
        preserve_hdr_metadata: true,
        preferred_hw_accel: vec!["vaapi".into()],
        max_concurrent_transforms: 2,
    };
    let browser_client = ClientProfile {
        direct_containers: vec!["mp4".into(), "webm".into()],
        video_codecs: vec!["h264".into(), "hevc".into()],
        audio_codecs: vec!["aac".into(), "opus".into()],
        subtitle_formats: vec!["ass".into(), "webvtt".into()],
        hdr_profiles: vec!["sdr".into()],
        max_height: 1080,
        supports_direct_redirect: true,
    };

    let candidates = vec![
        CandidateInput {
            candidate_id: "uncached_1".into(),
            title: "[Group] Show - 01 [1080p][H264][AAC].mp4".into(),
            protocol: "http_direct".into(),
            size_bytes: 1_000_000,
            availability: CandidateAvailabilityState::UncachedDownloadRequired,
            source_plugin_id: "source_http".into(),
        },
        CandidateInput {
            candidate_id: "cached_1".into(),
            title: "[Group] Show - 01 [1080p][HEVC][FLAC].mkv".into(),
            protocol: "http_direct".into(),
            size_bytes: 1_500_000,
            availability: CandidateAvailabilityState::InstantCached,
            source_plugin_id: "source_http".into(),
        },
    ];
    let signals = vec![IntelSignal {
        candidate_id: "cached_1".into(),
        signal_key: "preferred_release".into(),
        score_delta_hint: 100,
        badges: vec!["Verified".into()],
    }];

    let (ranked, decisions) =
        rank_candidates(&candidates, &signals, &profile, &browser_client, &delivery);
    assert_eq!(ranked.len(), 1);
    assert_eq!(ranked[0].candidate.candidate_id, "cached_1");
    assert!(ranked[0].badges.contains(&"Verified".to_string()));

    // Negotiate audio-only transcode when browser supports HEVC video but not MKV/FLAC.
    let worker = TransformWorkerSnapshot {
        plugin_id: "worker_ffmpeg".into(),
        supported_modes: vec![
            DeliveryMode::LosslessRemux,
            DeliveryMode::AudioTranscode,
            DeliveryMode::VideoTranscode,
        ],
        hardware_accel: vec!["vaapi".into()],
        preserves_ass_subtitles: true,
        preserves_embedded_fonts: true,
        preserves_chapters: true,
        preserves_hdr_metadata: true,
        max_concurrent_sessions: 4,
        active_sessions: 0,
    };
    let stream = StreamSpec {
        source_plugin_id: "source_http".into(),
        container: "mkv".into(),
        video_codec: "hevc".into(),
        audio_codec: "flac".into(),
        hdr_profile: "sdr".into(),
        height: 1080,
        supports_direct_redirect: true,
    };
    let trace = negotiate_delivery(
        &stream,
        &browser_client,
        &delivery,
        Some(&worker),
        decisions,
        OffsetDateTime::now_utc(),
    )
    .expect("audio transcode fallback succeeds");
    assert_eq!(trace.selected_mode, DeliveryMode::AudioTranscode);
    assert_eq!(trace.transform_worker_plugin_id, "worker_ffmpeg");
}

#[test]
fn watch_together_state_machine_projects_clock_and_enforces_revision() {
    let t0 = OffsetDateTime::now_utc();
    let host = Uuid::now_v7();
    let guest = Uuid::now_v7();
    let media = Uuid::now_v7();

    let mut room = WatchTogetherRoomState::create(host, media, None, t0);
    room.join(guest, t0);
    assert_eq!(room.revision, 2);

    // Non-host cannot mutate playback state
    let err = room.apply_sync(guest, true, 10.0, 1.0, 2, t0);
    assert!(matches!(err, Err(DomainError::Forbidden(_))));

    // Stale revision rejected
    let err = room.apply_sync(host, true, 10.0, 1.0, 1, t0);
    assert!(matches!(err, Err(DomainError::RevisionMismatch { .. })));

    // Valid play transition
    room.apply_sync(host, true, 30.0, 1.0, 2, t0)
        .expect("host sync succeeds");
    let projected = room.projected_position(t0 + Duration::seconds(15));
    assert!((projected - 45.0).abs() < 0.01);
    assert!(needs_seek_correction(
        40.0,
        projected,
        DEFAULT_DRIFT_TOLERANCE_SECONDS
    ));
    assert!(!needs_seek_correction(
        44.7,
        projected,
        DEFAULT_DRIFT_TOLERANCE_SECONDS
    ));

    let third = Uuid::now_v7();
    room.join(third, t0 + Duration::seconds(15));
    assert_eq!(room.position_seconds, 45.0);
    let revision = room.revision;
    room.join(third, t0 + Duration::seconds(16));
    room.leave(Uuid::now_v7(), t0 + Duration::seconds(16));
    assert_eq!(room.revision, revision);
    room.leave(third, t0 + Duration::seconds(20));
    assert_eq!(room.position_seconds, 50.0);

    // Host departure cleanly promotes guest
    assert_eq!(
        room.leave(host, t0 + Duration::seconds(21)),
        LeaveOutcome::RemainsOpen
    );
    assert_eq!(room.position_seconds, 51.0);
    assert_eq!(room.host_profile_id, guest);
    assert_eq!(room.leave(guest, t0), LeaveOutcome::ClosedEmpty);
}

#[test]
fn export_archive_round_trips_and_rejects_tampering() {
    let input = ExportBundleInput {
        server_version: "0.1.0".into(),
        scope: ExportScope::Profile,
        exported_at: OffsetDateTime::now_utc(),
        profiles: vec![json!({"profile_id": Uuid::now_v7(), "name": "Owner"})],
        canonical_media_refs: vec![json!({"canonical_id": Uuid::now_v7(), "domain": "anime"})],
        library_entries: vec![json!({"status": "paused", "progress_count": 6})],
        watched_episodes: vec![],
        custom_lists: vec![json!({"name": "Favorites"})],
        playback_preferences: vec![json!({"prefer_original_audio": true})],
    };

    let archive = write_export_archive(&input).expect("archive creation succeeds");
    let verified = read_and_verify_export_archive(&archive).expect("verification succeeds");
    assert!(!verified.manifest.includes_secrets);
    assert_eq!(verified.records_by_type["library_entries"].len(), 1);
    assert_eq!(
        verified.records_by_type["library_entries"][0]["status"],
        "paused"
    );

    // Corrupting archive bytes fails verification cleanly
    let mut corrupted = archive.clone();
    let mid = corrupted.len() / 2;
    corrupted[mid] ^= 0xff;
    assert!(read_and_verify_export_archive(&corrupted).is_err());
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

#[test]
fn three_way_sync_handles_remote_and_local_deletions_without_resurrection() {
    let now = OffsetDateTime::now_utc();
    let caps = TrackerCapabilities {
        supported_domains: BTreeSet::from([MediaDomain::Anime]),
        supported_statuses: BTreeSet::from([
            WatchStatus::Watching,
            WatchStatus::Paused,
            WatchStatus::Completed,
            WatchStatus::PlanToWatch,
            WatchStatus::Dropped,
        ]),
        supports_pull: true,
        supports_push: true,
        supports_rewatch_count: true,
        supports_notes: true,
        supports_custom_lists: true,
        supports_private_flag: true,
        score_max: 100,
        score_step: 1.0,
    };
    let policy = SyncReconcilePolicy {
        role: SyncRole::Bidirectional,
        conflict_policy: ConflictPolicy::NonRegressiveMerge,
        unsupported_status_strategy: UnsupportedStatusStrategy::SkipStatusPush,
        status_fallback_map: BTreeMap::new(),
    };
    let base = LibraryEntryState {
        status: WatchStatus::Watching,
        progress_count: 5,
        rewatch_count: 0,
        score_normalized: Some(80),
        started_at: None,
        completed_at: None,
        notes: "good".into(),
        is_private: false,
        custom_lists: vec![],
        updated_at: now - Duration::hours(1),
    };

    // 1. Deleted remotely while local is unchanged since base -> delete locally (no resurrection!).
    let remote_deleted = reconcile_entry(Some(&base), None, Some(&base), &caps, &policy, now)
        .expect("reconcile remote delete");
    assert!(remote_deleted.should_delete_local);
    assert!(!remote_deleted.should_delete_remote);
    assert!(remote_deleted.remote_push.is_none());

    // 2. Deleted locally while remote is unchanged since base -> delete remotely.
    let local_deleted = reconcile_entry(None, Some(&base), Some(&base), &caps, &policy, now)
        .expect("reconcile local delete");
    assert!(local_deleted.should_delete_remote);
    assert!(!local_deleted.should_delete_local);

    // 3. Deleted remotely while local advanced progress -> preserve local & emit explicit conflict.
    let mut local_advanced = base.clone();
    local_advanced.progress_count = 8;
    let concurrent = reconcile_entry(
        Some(&local_advanced),
        None,
        Some(&base),
        &caps,
        &policy,
        now,
    )
    .expect("reconcile concurrent edit vs remote delete");
    assert!(!concurrent.should_delete_local);
    assert!(concurrent.remote_push.is_none());
    assert_eq!(concurrent.merged_local.progress_count, 8);
    assert_eq!(concurrent.conflicts.len(), 1);
    assert_eq!(concurrent.conflicts[0].field_name, "entry");
    assert_eq!(concurrent.conflicts[0].remote_value, "deleted");

    // 4. With PreferLocal policy, concurrent edit vs remote delete pushes local back cleanly.
    let prefer_local_policy = SyncReconcilePolicy {
        conflict_policy: ConflictPolicy::PreferLocal,
        ..policy
    };
    let prefer_local = reconcile_entry(
        Some(&local_advanced),
        None,
        Some(&base),
        &caps,
        &prefer_local_policy,
        now,
    )
    .expect("reconcile prefer-local");
    assert!(!prefer_local.should_delete_local);
    assert!(prefer_local.remote_push.is_some());
    assert!(prefer_local.conflicts.is_empty());
}
