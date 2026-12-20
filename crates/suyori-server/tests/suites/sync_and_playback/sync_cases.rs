use super::*;

#[tokio::test]
async fn sync_batches_metadata_heals_placeholders_and_synthesizes_episodes() {
    let remote_entries = vec![
        ("101", "ep-101", 4),
        ("102", "ep-102", 12),
        ("103", "ep-103", 1),
    ]
    .into_iter()
    .map(|(val, rem_id, prog)| RemoteLibraryEntry {
        external_id: MessageField::some(ExternalId {
            provider: "anilist".into(),
            domain: EnumValue::from(ProtoMediaDomain::MEDIA_DOMAIN_ANIME),
            value: val.into(),
            confidence: 1.0,
            ..Default::default()
        }),
        status: EnumValue::from(ProtoWatchStatus::WATCH_STATUS_WATCHING),
        progress_count: prog,
        remote_entry_id: rem_id.into(),
        ..Default::default()
    })
    .collect();

    let mock_meta = Arc::new(MockMetadataPlugin {
        fail_batch_with_rate_limit: AtomicBool::new(true),
        batch_unimplemented: false,
        batch_calls: AtomicUsize::new(0),
        single_calls: AtomicUsize::new(0),
        episode_calls: AtomicUsize::new(0),
        catalog: vec![
            ("101".into(), "Frieren: Beyond Journey's End".into(), 28),
            ("102".into(), "Dungeon Meshi".into(), 24),
            ("103".into(), "Mushishi".into(), 26),
        ],
    });
    let mock_lib = Arc::new(MockLibraryPlugin {
        entries: remote_entries,
    });

    let router = PluginServiceExt::register(Arc::new(MockAuthPlugin), Router::new());
    let router = IdentityPluginServiceExt::register(Arc::new(MockAuthPlugin), router);
    let router = LibraryPluginServiceExt::register(mock_lib, router);
    let router = MetadataPluginServiceExt::register(mock_meta.clone(), router);
    let (addr, tx, task) = spawn_router(router).await;

    let plugins_yaml = format!(
        r#"  - id: mock_identity
    endpoint: "http://{addr}"
    categories: ["identity"]
    timeout_ms: 2000
    max_concurrency: 4
    circuit_breaker:
      failure_threshold: 5
      cooldown_seconds: 60
  - id: library_mock
    endpoint: "http://{addr}"
    categories: ["library"]
    timeout_ms: 2000
    max_concurrency: 4
    circuit_breaker:
      failure_threshold: 5
      cooldown_seconds: 60
  - id: metadata_mock
    endpoint: "http://{addr}"
    categories: ["metadata"]
    timeout_ms: 2000
    max_concurrency: 4
    circuit_breaker:
      failure_threshold: 5
      cooldown_seconds: 60"#
    );
    let trackers_yaml = r#"    - plugin_id: library_mock
      domains: ["anime"]
      sync_role: pull_only"#;

    let cfg = build_test_config(&plugins_yaml, trackers_yaml);
    let state =
        CoreState::new_in_memory(cfg, LoadedPresentation::default(), CoreSecrets::default())
            .expect("CoreState initializes");
    let transport =
        ServiceTransport::new(ConnectRpcService::new(build_public_router(state.clone())));
    let base_uri: Uri = "http://localhost".parse().unwrap();
    let (owner_cfg, profile_id) = login_owner(&transport, &base_uri).await;

    // Link mock tracker with AEAD-encrypted token.
    let aad = format!("tracker:{profile_id}:library_mock");
    let raw_secret = serde_json::to_vec(&TrackerTokenSecret {
        redirect_uri: "https://player.example.org/callback".into(),
        access_token: "tracker-access".into(),
        refresh_token: None,
        expires_at_unix: None,
    })
    .unwrap();
    let (ct, nonce) = state
        .secrets
        .cipher
        .encrypt(&raw_secret, aad.as_bytes())
        .unwrap();
    state
        .store
        .upsert_tracker_link(StoredTrackerLink {
            profile_id,
            plugin_id: "library_mock".into(),
            account_handle: "owner".into(),
            encrypted_tokens_aead: ct,
            aead_nonce: nonce,
            declaratively_managed: false,
            last_watermark: None,
            last_synced_at: None,
        })
        .await
        .unwrap();

    let lib_client = LibraryServiceClient::new(transport.clone(), owner_cfg);

    // 1. First sync while metadata plugin is rate-limited: imports all 3 entries as placeholders.
    let first_sync = lib_client
        .trigger_library_sync(TriggerLibrarySyncRequest {
            profile_id: profile_id.to_string(),
            pull_remote: true,
            push_local: false,
            ..Default::default()
        })
        .await
        .expect("first TriggerLibrarySync succeeds with placeholder fallback")
        .into_view()
        .to_owned_message();
    assert_eq!(first_sync.imported_entries, 3);
    assert_eq!(mock_meta.batch_calls.load(Ordering::SeqCst), 1);
    assert_eq!(mock_meta.single_calls.load(Ordering::SeqCst), 0);
    assert_eq!(mock_meta.episode_calls.load(Ordering::SeqCst), 0);

    let id_101 = state
        .store
        .find_media_by_external_id("anilist", MediaDomain::Anime, "101")
        .await
        .unwrap()
        .expect("placeholder 101 stored");
    let placeholder_101 = state.store.get_media(id_101).await.unwrap().unwrap();
    assert_eq!(placeholder_101.primary_title, "anilist:101");
    assert!(placeholder_101.artwork.is_empty());
    assert!(placeholder_101.synopses.is_empty());

    // 2. Metadata plugin recovers; second sync heals all 3 placeholders in ONE BatchGetMediaMetadata RPC.
    mock_meta
        .fail_batch_with_rate_limit
        .store(false, Ordering::SeqCst);
    lib_client
        .trigger_library_sync(TriggerLibrarySyncRequest {
            profile_id: profile_id.to_string(),
            pull_remote: true,
            push_local: false,
            ..Default::default()
        })
        .await
        .expect("second TriggerLibrarySync heals placeholders");

    assert_eq!(mock_meta.batch_calls.load(Ordering::SeqCst), 2);
    assert_eq!(mock_meta.single_calls.load(Ordering::SeqCst), 0);
    assert_eq!(mock_meta.episode_calls.load(Ordering::SeqCst), 0);

    let healed_id_101 = state
        .store
        .find_media_by_external_id("anilist", MediaDomain::Anime, "101")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        healed_id_101, id_101,
        "placeholder healing must preserve existing canonical_id"
    );
    let healed_101 = state.store.get_media(id_101).await.unwrap().unwrap();
    assert_eq!(healed_101.primary_title, "Frieren: Beyond Journey's End");
    assert_eq!(healed_101.artwork.len(), 1);
    assert_eq!(healed_101.synopses.len(), 1);

    let eps_101 = state.store.list_episodes(id_101).await.unwrap();
    assert_eq!(eps_101.len(), 28);
    assert_eq!(eps_101[0].kind, EpisodeKind::Regular);
    assert_eq!(eps_101[0].season_number, Some(1));
    assert_eq!(eps_101[0].episode_number, 1);
    assert_eq!(eps_101[0].absolute_number, Some(1));
    assert_eq!(eps_101[27].episode_number, 28);
    assert_eq!(eps_101[27].absolute_number, Some(28));

    // 3. Third sync skips all 3 healed titles completely (zero additional metadata calls).
    lib_client
        .trigger_library_sync(TriggerLibrarySyncRequest {
            profile_id: profile_id.to_string(),
            pull_remote: true,
            push_local: false,
            ..Default::default()
        })
        .await
        .expect("third TriggerLibrarySync succeeds");
    assert_eq!(mock_meta.batch_calls.load(Ordering::SeqCst), 2);
    assert_eq!(mock_meta.single_calls.load(Ordering::SeqCst), 0);
    assert_eq!(mock_meta.episode_calls.load(Ordering::SeqCst), 0);

    let _ = tx.send(());
    let _ = task.await;
}
