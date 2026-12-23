use super::*;

#[tokio::test]
async fn batch_ingest_falls_back_to_get_media_metadata_when_batch_is_unimplemented() {
    let mock_meta = Arc::new(MockMetadataPlugin {
        fail_batch_with_rate_limit: AtomicBool::new(false),
        batch_unimplemented: true,
        batch_calls: AtomicUsize::new(0),
        single_calls: AtomicUsize::new(0),
        episode_calls: AtomicUsize::new(0),
        catalog: vec![
            ("201".into(), "Bocchi the Rock!".into(), 12),
            ("202".into(), "Ping Pong the Animation".into(), 11),
        ],
    });

    let router = MetadataPluginServiceExt::register(mock_meta.clone(), Router::new());
    let (addr, tx, task) = spawn_router(router).await;

    let plugins_yaml = format!(
        r#"  - id: mock_identity
    endpoint: "http://{addr}"
    categories: ["identity"]
    timeout_ms: 2000
    max_concurrency: 4
    circuit_breaker:
      failure_threshold: 1
      cooldown_seconds: 60
  - id: metadata_unimpl
    endpoint: "http://{addr}"
    categories: ["metadata"]
    timeout_ms: 2000
    max_concurrency: 4
    circuit_breaker:
      failure_threshold: 1
      cooldown_seconds: 60"#
    );
    let cfg = build_test_config(&plugins_yaml, "    []");
    let state =
        CoreState::new_in_memory(cfg, LoadedPresentation::default(), CoreSecrets::default())
            .expect("CoreState initializes");

    let ext_ids = vec![
        ExternalId {
            provider: "anilist".into(),
            domain: EnumValue::from(ProtoMediaDomain::MEDIA_DOMAIN_ANIME),
            value: "201".into(),
            confidence: 1.0,
            ..Default::default()
        },
        ExternalId {
            provider: "anilist".into(),
            domain: EnumValue::from(ProtoMediaDomain::MEDIA_DOMAIN_ANIME),
            value: "202".into(),
            confidence: 1.0,
            ..Default::default()
        },
    ];

    let resolved = resolve_or_ingest_media_batch(&state, MediaDomain::Anime, &ext_ids)
        .await
        .expect("batch ingest with unimplemented fallback succeeds");

    assert_eq!(resolved.len(), 2);
    assert_eq!(mock_meta.batch_calls.load(Ordering::SeqCst), 1);
    assert_eq!(mock_meta.single_calls.load(Ordering::SeqCst), 2);
    assert_eq!(mock_meta.episode_calls.load(Ordering::SeqCst), 0);

    let id_201 = resolved[&("anilist".into(), "201".into())];
    let media_201 = state.store.get_media(id_201).await.unwrap().unwrap();
    assert_eq!(media_201.primary_title, "Bocchi the Rock!");
    assert_eq!(state.store.list_episodes(id_201).await.unwrap().len(), 12);

    let _ = tx.send(());
    let _ = task.await;
}

#[tokio::test]
async fn batch_ingest_chunks_over_50_and_preserves_existing_episodes() {
    let catalog: Vec<(String, String, u32)> = (1..=55)
        .map(|n| (n.to_string(), format!("Anime Title {n}"), 12))
        .collect();
    let mock_meta = Arc::new(MockMetadataPlugin {
        fail_batch_with_rate_limit: AtomicBool::new(false),
        batch_unimplemented: false,
        batch_calls: AtomicUsize::new(0),
        single_calls: AtomicUsize::new(0),
        episode_calls: AtomicUsize::new(0),
        catalog,
    });

    let router = MetadataPluginServiceExt::register(mock_meta.clone(), Router::new());
    let (addr, tx, task) = spawn_router(router).await;

    let plugins_yaml = format!(
        r#"  - id: mock_identity
    endpoint: "http://{addr}"
    categories: ["identity"]
    timeout_ms: 2000
    max_concurrency: 4
  - id: metadata_mock
    endpoint: "http://{addr}"
    categories: ["metadata"]
    timeout_ms: 2000
    max_concurrency: 4"#
    );
    let cfg = build_test_config(&plugins_yaml, "    []");
    let state =
        CoreState::new_in_memory(cfg, LoadedPresentation::default(), CoreSecrets::default())
            .expect("CoreState initializes");

    // Pre-seed item "1" as a placeholder with a custom rich episode so healing must preserve it.
    let existing_id = Uuid::now_v7();
    let custom_ep_id = Uuid::now_v7();
    state
        .upsert_canonical_media(
            CanonicalMedia {
                canonical_id: existing_id,
                domain: MediaDomain::Anime,
                anime_format: None,
                release_status: ReleaseStatus::Unknown,
                primary_title: "anilist:1".into(),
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
                external_ids: vec![suyori_domain::media::ExternalId {
                    provider: "anilist".into(),
                    domain: MediaDomain::Anime,
                    value: "1".into(),
                    confidence: 1.0,
                    source_plugin_id: "library_sync".into(),
                    globally_unique_episode_id: false,
                }],
                relations: Vec::new(),
                updated_at: OffsetDateTime::now_utc(),
            },
            vec![suyori_domain::media::CanonicalEpisode {
                canonical_episode_id: custom_ep_id,
                canonical_media_id: existing_id,
                kind: EpisodeKind::Regular,
                season_number: Some(1),
                episode_number: 1,
                absolute_number: Some(1),
                titles: vec![suyori_domain::media::LocalizedText {
                    language: "en".into(),
                    value: "Rich Existing Episode Title".into(),
                }],
                still_url: None,
                is_filler: None,
                is_recap: None,
                external_ids: Vec::new(),
                aired_at: None,
                runtime_seconds: Some(1500),
            }],
        )
        .await
        .unwrap();

    let ext_ids: Vec<ExternalId> = (1..=55)
        .map(|n| ExternalId {
            provider: "anilist".into(),
            domain: EnumValue::from(ProtoMediaDomain::MEDIA_DOMAIN_ANIME),
            value: n.to_string(),
            confidence: 1.0,
            ..Default::default()
        })
        .collect();

    let resolved = resolve_or_ingest_media_batch(&state, MediaDomain::Anime, &ext_ids)
        .await
        .expect("55-item batch ingest succeeds");

    assert_eq!(resolved.len(), 55);
    assert_eq!(
        mock_meta.batch_calls.load(Ordering::SeqCst),
        2,
        "55 items must be split into two chunks of 50 and 5"
    );
    assert_eq!(mock_meta.single_calls.load(Ordering::SeqCst), 0);
    assert_eq!(mock_meta.episode_calls.load(Ordering::SeqCst), 0);

    // Healed item 1 kept its canonical_id and its existing rich episode list untouched.
    assert_eq!(resolved[&("anilist".into(), "1".into())], existing_id);
    let healed_1 = state.store.get_media(existing_id).await.unwrap().unwrap();
    assert_eq!(healed_1.primary_title, "Anime Title 1");
    let eps_1 = state.store.list_episodes(existing_id).await.unwrap();
    assert_eq!(eps_1.len(), 1);
    assert_eq!(eps_1[0].canonical_episode_id, custom_ep_id);
    assert_eq!(eps_1[0].titles[0].value, "Rich Existing Episode Title");

    // Newly ingested item 55 got 12 synthesized regular episodes.
    let id_55 = resolved[&("anilist".into(), "55".into())];
    assert_eq!(state.store.list_episodes(id_55).await.unwrap().len(), 12);

    let _ = tx.send(());
    let _ = task.await;
}
