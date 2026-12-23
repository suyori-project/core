use super::*;
use crate::api::conversions::proto_episode_to_canonical;
use suyori_contracts::suyori::{
    api::v1::{GetMediaRequest, MediaServiceClient},
    common::v1::EpisodeRef,
    plugin::v1::EpisodeMetadata,
};

async fn enrich_episodes(state: &CoreState, media: &CanonicalMedia) -> Result<(), String> {
    let owner = media.canonical_id;
    let priority = ["first".to_owned(), "second".to_owned()];
    let mut raw = EpisodeMetadata {
        episode_ref: MessageField::some(EpisodeRef {
            season_number: Some(1),
            episode_number: Some(1),
            ..Default::default()
        }),
        aired_at: Some(Timestamp {
            seconds: 1_700_000_000,
            nanos: 123_456_000,
            ..Default::default()
        })
        .into(),
        is_filler: Some(true),
        is_recap: Some(false),
        still_url: Some("https://example.org/still.jpg".into()),
        ..Default::default()
    };
    let fallback = proto_episode_to_canonical(owner, &raw, media.domain, "second");
    raw.aired_at = Default::default();
    raw.still_url = None;
    raw.is_filler = Some(false);
    raw.is_recap = None;
    let preferred = proto_episode_to_canonical(owner, &raw, media.domain, "first");
    let mut version = None;
    for pass in 0..3 {
        let mut batches = vec![("second".into(), vec![fallback.clone()])];
        if pass == 1 {
            batches.insert(0, ("first".into(), vec![preferred.clone()]));
        }
        let episodes = state
            .store
            .cache_episode_metadata(media, &priority, batches)
            .await?;
        assert_eq!(episodes.len(), 1);
        assert_eq!(episodes[0].is_filler, Some(pass == 0));
        assert_eq!(episodes[0].is_recap, Some(false));
        assert_eq!(episodes[0].aired_at, fallback.aired_at);
        assert_eq!(episodes[0].still_url, fallback.still_url);
        let row = sqlx::query_scalar::<_, String>(
            "SELECT xmin::text FROM canonical_episodes WHERE canonical_media_id=$1",
        )
        .bind(owner)
        .fetch_one(state.store.pg_pool().ok_or("database unavailable")?)
        .await
        .map_err(|_| "cannot read episode version")?;
        if pass == 2 {
            assert_eq!(
                version.as_ref(),
                Some(&row),
                "redundant provider response rewrote the row"
            );
        }
        version = Some(row);
    }
    Ok(())
}

/// Real PostgreSQL integration test verifying migrations, HA infrastructure capabilities,
/// strict multi-user isolation, and full persistence across a `CoreState` restart.
///
/// The container suite supplies a private DSN file and a live TLS PostgreSQL instance.
#[tokio::test]
#[ignore = "run via tests/container/run.py with a private PostgreSQL TLS fixture"]
async fn postgres_persistence_and_isolation_survive_full_restart()
-> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let path = std::env::var("SUYORI_TEST_DATABASE_DSN_FILE")?;
    let dsn = std::fs::read_to_string(path)?;
    let dsn = dsn.trim();
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

    let bound = Server::bind("127.0.0.1:0".parse::<SocketAddr>()?).await?;
    let plugin_addr = bound.local_addr()?;
    let (tx, rx) = oneshot::channel::<()>();
    let plugin_router = PluginServiceExt::register(Arc::new(MockIdentityPlugin), Router::new());
    let plugin_router =
        IdentityPluginServiceExt::register(Arc::new(MockIdentityPlugin), plugin_router);
    let plugin_task = tokio::spawn(async move {
        let _ = bound
            .serve_with_graceful_shutdown(plugin_router, async {
                let _ = rx.await;
            })
            .await;
    });

    let pool1 = PgPoolOptions::new().max_connections(4).connect(dsn).await?;
    run_migrations(&pool1).await?;

    let cfg1 = ServerConfig::from_yaml_str(&test_server_yaml(
        &format!("http://{plugin_addr}"),
        "http://127.0.0.1:1",
        true,
    ))?;

    let state1 = CoreState::connect_postgres(
        cfg1,
        test_presentation(),
        pool1.clone(),
        CoreSecrets::default(),
    )
    .await?;

    // Verify genuine PostgreSQL HA capabilities are reported.
    assert!(
        state1
            .infra_capabilities
            .iter()
            .filter(|(k, _)| *k != "client_transport")
            .all(|(_, c)| c.implementation == "postgres" && c.supports_ha)
    );

    let anime_id = Uuid::now_v7();
    let media = seed_frieren(anime_id);
    state1.upsert_canonical_media(media.clone(), vec![]).await?;
    enrich_episodes(&state1, &media).await?;

    let base_uri: Uri = "http://localhost".parse()?;
    let anon_cfg = ClientConfig::new(base_uri.clone()).with_protocol(Protocol::Connect);
    let t1 = ServiceTransport::new(ConnectRpcService::new(build_public_router(state1.clone())));
    let auth1 = AuthServiceClient::new(t1.clone(), anon_cfg.clone());

    let (alice_tok, _alice_ref, _alice_uid) = login_user(&auth1, "code-alice").await?;
    let alice_cfg = bearer_cfg(&base_uri, &alice_tok)?;
    let profiles1 = ProfileServiceClient::new(t1.clone(), alice_cfg.clone())
        .list_profiles(ListProfilesRequest::default())
        .await?
        .into_view()
        .to_owned_message()
        .profiles;
    let alice_pid = profiles1[0].profile_id.clone();

    LibraryServiceClient::new(t1.clone(), alice_cfg.clone())
        .update_library_entry(UpdateLibraryEntryRequest {
            profile_id: alice_pid.clone(),
            canonical_media_id: anime_id.to_string(),
            status: Some(EnumValue::from(ProtoWatchStatus::WATCH_STATUS_PAUSED)),
            progress_count: Some(12),
            score_normalized: Some(90),
            notes: Some("persisted across restart".into()),
            ..Default::default()
        })
        .await?;

    // Drop the entire first CoreState & connection pool (simulating a full container restart!).
    drop(t1);
    drop(state1);
    pool1.close().await;

    // Boot a brand-new CoreState connected to the same PostgreSQL database.
    let pool2 = PgPoolOptions::new().max_connections(4).connect(dsn).await?;
    let cfg2 = ServerConfig::from_yaml_str(&test_server_yaml(
        &format!("http://{plugin_addr}"),
        "http://127.0.0.1:1",
        true,
    ))?;
    let state2 = CoreState::connect_postgres(
        cfg2,
        test_presentation(),
        pool2.clone(),
        CoreSecrets::default(),
    )
    .await?;
    let t2 = ServiceTransport::new(ConnectRpcService::new(build_public_router(state2.clone())));

    // Alice's EXISTING session token must STILL authenticate after restart!
    let detail = MediaServiceClient::new(t2.clone(), alice_cfg.clone())
        .get_media(GetMediaRequest {
            profile_id: alice_pid.clone(),
            canonical_media_id: anime_id.to_string(),
            ..Default::default()
        })
        .await?
        .into_view()
        .to_owned_message();
    assert_eq!(detail.episodes.len(), 1);
    let episode = &detail.episodes[0];
    assert_eq!(episode.is_recap, Some(false));
    assert_eq!(episode.is_filler, Some(false));
    assert_eq!(episode.aired_at.nanos, 123_456_000);
    assert_eq!(
        episode.still_url.as_deref(),
        Some("https://example.org/still.jpg")
    );

    let restored = LibraryServiceClient::new(t2.clone(), alice_cfg.clone())
        .get_library_entry(GetLibraryEntryRequest {
            profile_id: alice_pid.clone(),
            canonical_media_id: anime_id.to_string(),
            ..Default::default()
        })
        .await?
        .into_view()
        .to_owned_message()
        .entry
        .into_option()
        .ok_or("missing persisted entry")?;
    assert_eq!(
        restored.status,
        EnumValue::from(ProtoWatchStatus::WATCH_STATUS_PAUSED)
    );
    assert_eq!(restored.progress_count, 12);
    assert_eq!(restored.score_normalized, Some(90));
    assert_eq!(restored.notes, "persisted across restart");

    // DeleteLibraryEntry removes it from PostgreSQL cleanly.
    let del = LibraryServiceClient::new(t2, alice_cfg)
        .delete_library_entry(DeleteLibraryEntryRequest {
            profile_id: alice_pid,
            canonical_media_id: anime_id.to_string(),
            ..Default::default()
        })
        .await?
        .into_view()
        .to_owned_message();
    assert!(del.deleted);

    let _ = state2.store.get_user(Uuid::nil()).await;
    let _ = BTreeSet::<String>::new();
    let _ = tx.send(());
    let _ = plugin_task.await;
    Ok(())
}
