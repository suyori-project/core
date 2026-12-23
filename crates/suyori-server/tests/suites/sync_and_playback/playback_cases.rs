use super::*;

fn seed_anime(media_id: Uuid) -> CanonicalMedia {
    CanonicalMedia {
        canonical_id: media_id,
        domain: MediaDomain::Anime,
        anime_format: Some(AnimeFormat::Tv),
        release_status: ReleaseStatus::Finished,
        primary_title: "Frieren: Beyond Journey's End".into(),
        titles: Vec::new(),
        synopses: Vec::new(),
        release_year: Some(2023),
        started_at: None,
        ended_at: None,
        backdrop_url: None,
        next_airing_episode: None,
        next_airing_at: None,
        total_episodes: Some(28),
        runtime_seconds: Some(1440),
        genres: vec!["Fantasy".into()],
        tags: Vec::new(),
        studios: vec!["Madhouse".into()],
        community_score: Some(93.0),
        artwork: Vec::new(),
        is_adult: false,
        franchise_root_id: None,
        external_ids: Vec::new(),
        relations: Vec::new(),
        updated_at: OffsetDateTime::now_utc(),
    }
}

#[tokio::test]
async fn playback_prefers_direct_playable_candidate_without_transform_worker() {
    // Candidate 1 scores higher via BluRay + 1080p + H264 + AAC, but is MKV (needs LosslessRemux
    // on a web browser that only supports mp4/webm). Wait: rank_candidates gives DirectRedirect
    // +150 vs LosslessRemux +40 (110 pt gap), so give the MKV BluRay Remux a higher resolution
    // and BluRay bonus, or disable prefer_direct_redirect so 1080p BluRay MKV beats 480p MP4!
    // Check scores:
    // - 2160p BluRay Remux MKV: InstantCached(300) + 2160p(120) + Remux(40) + LosslessRemux(40) = 500
    // - 480p MP4 H264 AAC (no redirect): InstantCached(300) + 480p(20) + DirectStream(120) = 440
    let indexer = Arc::new(MockIndexerPlugin {
        candidates: vec![
            ReleaseCandidate {
                candidate_id: "cand-mkv-uhd".into(),
                title: "[Group] Frieren - 01 [2160p][BluRay][Remux][H264][AAC].mkv".into(),
                protocol: EnumValue::from(ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT),
                indexer_name: "mock_indexer".into(),
                size_bytes: 5_000_000_000,
                ..Default::default()
            },
            ReleaseCandidate {
                candidate_id: "cand-mp4-direct".into(),
                title: "[Group] Frieren - 01 [480p][H264][AAC].mp4".into(),
                protocol: EnumValue::from(ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT),
                indexer_name: "mock_indexer".into(),
                size_bytes: 400_000_000,
                ..Default::default()
            },
        ],
    });
    let source = Arc::new(MockSourcePlugin {
        resolved_candidates: Mutex::new(Vec::new()),
        released_sessions: Mutex::new(Vec::new()),
        stream_container_override: None,
    });

    let router = PluginServiceExt::register(Arc::new(MockAuthPlugin), Router::new());
    let router = IdentityPluginServiceExt::register(Arc::new(MockAuthPlugin), router);
    let router = IndexerPluginServiceExt::register(indexer, router);
    let router = SourcePluginServiceExt::register(source.clone(), router);
    let (addr, tx, task) = spawn_router(router).await;

    let plugins_yaml = format!(
        r#"  - id: mock_identity
    endpoint: "http://{addr}"
    categories: ["identity"]
    timeout_ms: 2000
    max_concurrency: 4
  - id: indexer_mock
    endpoint: "http://{addr}"
    categories: ["indexer"]
    timeout_ms: 2000
    max_concurrency: 4
  - id: source_mock
    endpoint: "http://{addr}"
    categories: ["source"]
    timeout_ms: 2000
    max_concurrency: 4"#
    );
    let cfg = build_test_config(&plugins_yaml, "    []");
    let state =
        CoreState::new_in_memory(cfg, LoadedPresentation::default(), CoreSecrets::default())
            .expect("CoreState initializes");
    let media_id = Uuid::now_v7();
    state
        .upsert_canonical_media(seed_anime(media_id), Vec::new())
        .await
        .unwrap();

    let transport =
        ServiceTransport::new(ConnectRpcService::new(build_public_router(state.clone())));
    let base_uri: Uri = "http://localhost".parse().unwrap();
    let (owner_cfg, profile_id) = login_owner(&transport, &base_uri).await;

    let playback = PlaybackServiceClient::new(transport, owner_cfg);
    let resp = playback
        .resolve_playback(ResolvePlaybackRequest {
            profile_id: profile_id.to_string(),
            canonical_media_id: media_id.to_string(),
            client: MessageField::some(ClientCapabilities {
                direct_containers: vec!["mp4".into(), "webm".into()],
                video_codecs: vec!["h264".into()],
                audio_codecs: vec!["aac".into()],
                max_height: 2160,
                supports_direct_redirect: false,
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .expect("ResolvePlayback picks direct-playable MP4 over higher-scored MKV")
        .into_view()
        .to_owned_message();

    // Verify top ranked option was MKV, yet MP4 was chosen and resolved!
    assert_eq!(resp.alternative_options.len(), 2);
    assert_eq!(resp.fallback_options.len(), 1);
    assert_eq!(
        resp.alternative_options[0].option_id,
        resp.fallback_options[0].option_id
    );
    assert_eq!(
        resp.alternative_options[1].option_id,
        resp.selected_option_id
    );
    let resolved = source.resolved_candidates.lock().await;
    assert_eq!(resolved.as_slice(), &["cand-mp4-direct"]);

    let stream = resp.primary_stream.into_option().unwrap();
    assert_eq!(stream.container, "mp4");
    assert_eq!(
        stream.delivery_mode,
        EnumValue::from(ProtoDeliveryMode::DELIVERY_MODE_DIRECT_STREAM)
    );
    assert!(
        stream
            .stream_url
            .starts_with("https://watch.example.test/media/streams/v1."),
        "stream_url must be a signed /media/streams/ ticket, got {}",
        stream.stream_url
    );
    assert!(
        !stream.stream_url.contains("cdn.example.invalid")
            && !stream.stream_url.contains("secret-token"),
        "upstream URL must never reach client"
    );
    assert!(stream.required_headers.is_empty());

    let trace = resp.trace.into_option().unwrap();
    assert!(
        trace
            .decisions
            .iter()
            .any(|d| d.step == "direct_play_preference" && d.outcome == "selected"),
        "FallbackTrace should record direct-play preference decision"
    );

    let _ = tx.send(());
    let _ = task.await;
}

#[tokio::test]
async fn playback_negotiation_failure_releases_source_session_and_records_trace() {
    let indexer = Arc::new(MockIndexerPlugin {
        candidates: vec![ReleaseCandidate {
            candidate_id: "cand-mkv-only".into(),
            title: "[Group] Frieren - 01 [1080p][H264][AAC].mkv".into(),
            protocol: EnumValue::from(ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT),
            indexer_name: "mock_indexer".into(),
            size_bytes: 1_200_000_000,
            ..Default::default()
        }],
    });
    let source = Arc::new(MockSourcePlugin {
        resolved_candidates: Mutex::new(Vec::new()),
        released_sessions: Mutex::new(Vec::new()),
        stream_container_override: Some("mkv".into()),
    });

    let router = PluginServiceExt::register(Arc::new(MockAuthPlugin), Router::new());
    let router = IdentityPluginServiceExt::register(Arc::new(MockAuthPlugin), router);
    let router = IndexerPluginServiceExt::register(indexer, router);
    let router = SourcePluginServiceExt::register(source.clone(), router);
    let (addr, tx, task) = spawn_router(router).await;

    let plugins_yaml = format!(
        r#"  - id: mock_identity
    endpoint: "http://{addr}"
    categories: ["identity"]
    timeout_ms: 2000
    max_concurrency: 4
  - id: indexer_mock
    endpoint: "http://{addr}"
    categories: ["indexer"]
    timeout_ms: 2000
    max_concurrency: 4
  - id: source_mock
    endpoint: "http://{addr}"
    categories: ["source"]
    timeout_ms: 2000
    max_concurrency: 4"#
    );
    let cfg = build_test_config(&plugins_yaml, "    []");
    let state =
        CoreState::new_in_memory(cfg, LoadedPresentation::default(), CoreSecrets::default())
            .expect("CoreState initializes");
    let media_id = Uuid::now_v7();
    state
        .upsert_canonical_media(seed_anime(media_id), Vec::new())
        .await
        .unwrap();

    let pub_transport =
        ServiceTransport::new(ConnectRpcService::new(build_public_router(state.clone())));
    let ops_transport =
        ServiceTransport::new(ConnectRpcService::new(build_ops_router(state.clone())));
    let base_uri: Uri = "http://localhost".parse().unwrap();
    let (owner_cfg, profile_id) = login_owner(&pub_transport, &base_uri).await;

    let playback = PlaybackServiceClient::new(pub_transport, owner_cfg);
    let err = playback
        .resolve_playback(ResolvePlaybackRequest {
            profile_id: profile_id.to_string(),
            canonical_media_id: media_id.to_string(),
            client: MessageField::some(ClientCapabilities {
                direct_containers: vec!["mp4".into()],
                video_codecs: vec!["h264".into()],
                audio_codecs: vec!["aac".into()],
                max_height: 1080,
                supports_direct_redirect: true,
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .expect_err("MKV without transform worker must fail negotiation");
    assert_eq!(err.code, ErrorCode::FailedPrecondition);

    // 1. Source session opened by ResolveStream MUST be released!
    let released = source.released_sessions.lock().await;
    assert_eq!(released.as_slice(), &["src-sess-cand-mkv-only"]);
    assert!(
        state.store.active_playback_count().await.unwrap() == 0,
        "failed playback resolution must not leave an active session behind"
    );

    // 2. Failure FallbackTrace MUST be persisted and exposed via OpsService without any stream URL!
    let ops_cfg = ClientConfig::new(base_uri).with_protocol(Protocol::Connect);
    let ops = OpsServiceClient::new(ops_transport, ops_cfg);
    let traces = ops
        .list_playback_traces(ListPlaybackTracesRequest::default())
        .await
        .expect("ListPlaybackTraces succeeds")
        .into_view()
        .to_owned_message()
        .traces;
    assert_eq!(traces.len(), 1);
    let trace = &traces[0];
    assert_eq!(trace.selected_source_plugin_id, "source_mock");
    assert!(trace.decisions.iter().any(|d| d.step == "ranking"));
    assert!(trace.decisions.iter().any(|d| {
        d.step == "direct_play" && d.outcome == "skipped" && d.reason.contains("container_ok=false")
    }));
    assert!(trace.decisions.iter().any(|d| {
        d.step == "negotiation"
            && d.outcome == "rejected"
            && d.reason.contains("no playback_transform worker")
    }));
    for decision in &trace.decisions {
        assert!(
            !decision.reason.contains("secret-token")
                && !decision.reason.contains("cdn.example.invalid"),
            "FallbackTrace must never persist stream URLs: {:?}",
            decision
        );
    }

    let _ = tx.send(());
    let _ = task.await;
}
