use super::*;

#[tokio::test]
async fn multi_user_auth_isolation_field_mask_and_ops_work_end_to_end()
-> Result<(), Box<dyn std::error::Error + Send + Sync>> {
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

    let cfg = ServerConfig::from_yaml_str(&test_server_yaml(
        &format!("http://{plugin_addr}"),
        "http://127.0.0.1:1",
        false,
    ))?;

    let state = CoreState::new_in_memory(cfg, test_presentation(), CoreSecrets::default())?;
    state.plugins.probe_all().await;

    let anime_id = Uuid::now_v7();
    state
        .upsert_canonical_media(seed_frieren(anime_id), vec![])
        .await?;

    let pub_transport =
        ServiceTransport::new(ConnectRpcService::new(build_public_router(state.clone())));
    let base_uri: Uri = "http://localhost".parse()?;
    let anon_cfg = ClientConfig::new(base_uri.clone()).with_protocol(Protocol::Connect);

    // 1. Unauthenticated callers MUST be rejected on protected endpoints.
    let anon_profiles = ProfileServiceClient::new(pub_transport.clone(), anon_cfg.clone());
    let anon_err = anon_profiles
        .list_profiles(ListProfilesRequest::default())
        .await
        .expect_err("unauthenticated ListProfiles must fail");
    assert_eq!(anon_err.code, ErrorCode::Unauthenticated);

    // 2. Authenticate Alice and Bob independently via OIDC PKCE + nonce.
    let auth_client = AuthServiceClient::new(pub_transport.clone(), anon_cfg.clone());
    let (alice_tok, alice_ref, alice_uid) = login_user(&auth_client, "code-alice").await?;
    let (bob_tok, _bob_ref, bob_uid) = login_user(&auth_client, "code-bob").await?;
    assert_ne!(alice_uid, bob_uid);

    let alice_cfg = bearer_cfg(&base_uri, &alice_tok)?;
    let bob_cfg = bearer_cfg(&base_uri, &bob_tok)?;

    // GetCurrentUser returns the authenticated user.
    let me = AuthServiceClient::new(pub_transport.clone(), alice_cfg.clone())
        .get_current_user(GetCurrentUserRequest::default())
        .await?
        .into_view()
        .to_owned_message()
        .user
        .into_option()
        .ok_or("response field missing")?;
    assert_eq!(me.username, "alice");
    assert!(me.can_manage_multiple_profiles);

    // 3. Profiles are strictly isolated per user.
    let alice_profiles = ProfileServiceClient::new(pub_transport.clone(), alice_cfg.clone());
    let bob_profiles = ProfileServiceClient::new(pub_transport.clone(), bob_cfg.clone());

    let alice_list = alice_profiles
        .list_profiles(ListProfilesRequest::default())
        .await?
        .into_view()
        .to_owned_message()
        .profiles;
    let bob_list = bob_profiles
        .list_profiles(ListProfilesRequest::default())
        .await?
        .into_view()
        .to_owned_message()
        .profiles;
    assert_eq!(alice_list.len(), 1);
    assert_eq!(bob_list.len(), 1);
    let alice_pid = alice_list[0].profile_id.clone();
    let bob_pid = bob_list[0].profile_id.clone();
    assert_ne!(alice_pid, bob_pid);

    // Alice (owner role, multi_profile: true) can create a 2nd profile; Bob (viewer, max 1) cannot.
    let _alice_second = alice_profiles
        .create_profile(CreateProfileRequest {
            name: "Alice Kids".into(),
            ..Default::default()
        })
        .await?;
    let bob_create_err = bob_profiles
        .create_profile(CreateProfileRequest {
            name: "Bob 2".into(),
            ..Default::default()
        })
        .await
        .expect_err("viewer role cannot exceed max_profiles=1");
    assert_eq!(bob_create_err.code, ErrorCode::PermissionDenied);

    // 4. Alice updates her library; Bob MUST be denied reading or mutating Alice's profile!
    let alice_lib = LibraryServiceClient::new(pub_transport.clone(), alice_cfg.clone());
    let bob_lib = LibraryServiceClient::new(pub_transport.clone(), bob_cfg.clone());

    let updated = alice_lib
        .update_library_entry(UpdateLibraryEntryRequest {
            profile_id: alice_pid.clone(),
            canonical_media_id: anime_id.to_string(),
            status: Some(EnumValue::from(ProtoWatchStatus::WATCH_STATUS_WATCHING)),
            score_normalized: Some(95),
            custom_lists: vec!["favorites".into()],
            notes: Some("great".into()),
            idempotency_key: "req-1".into(),
            ..Default::default()
        })
        .await?
        .into_view()
        .to_owned_message()
        .entry
        .into_option()
        .ok_or("response field missing")?;
    assert_eq!(updated.score_normalized, Some(95));
    assert_eq!(updated.custom_lists, vec!["favorites".to_string()]);

    let cross_read = bob_lib
        .get_library_entry(GetLibraryEntryRequest {
            profile_id: alice_pid.clone(),
            canonical_media_id: anime_id.to_string(),
            ..Default::default()
        })
        .await
        .expect_err("Bob MUST NOT read Alice's profile");
    assert_eq!(cross_read.code, ErrorCode::PermissionDenied);

    // FieldMask explicit clearing of custom_lists and score_normalized.
    let cleared = alice_lib
        .update_library_entry(UpdateLibraryEntryRequest {
            profile_id: alice_pid.clone(),
            canonical_media_id: anime_id.to_string(),
            custom_lists: vec![],
            score_normalized: None,
            update_mask: MessageField::some(FieldMask {
                paths: vec!["custom_lists".into(), "score_normalized".into()],
                ..Default::default()
            }),
            idempotency_key: "req-2".into(),
            ..Default::default()
        })
        .await?
        .into_view()
        .to_owned_message()
        .entry
        .into_option()
        .ok_or("response field missing")?;
    assert!(cleared.custom_lists.is_empty());
    assert_eq!(cleared.score_normalized, None);
    assert_eq!(cleared.notes, "great"); // Untouched by update_mask!

    // 5. SmartViews & Layout (including schema field `library.in_library`).
    let alice_views = ViewServiceClient::new(pub_transport.clone(), alice_cfg.clone());
    let sv_res = alice_views
        .evaluate_smart_view(EvaluateSmartViewRequest {
            profile_id: alice_pid.clone(),
            view_id: "watching_anime".into(),
            ..Default::default()
        })
        .await?
        .into_view()
        .to_owned_message();
    assert_eq!(sv_res.items.len(), 1);

    let layout_res = alice_views
        .get_layout(GetLayoutRequest {
            profile_id: alice_pid.clone(),
            placement: "home".into(),
            items_per_shelf: 10,
            ..Default::default()
        })
        .await?
        .into_view()
        .to_owned_message();
    assert_eq!(layout_res.shelves.len(), 1);
    assert_eq!(layout_res.shelves[0].items.len(), 1);

    // 6. Watch Together across Alice + Bob authenticated sessions.
    let alice_wt = WatchTogetherServiceClient::new(pub_transport.clone(), alice_cfg.clone());
    let bob_wt = WatchTogetherServiceClient::new(pub_transport.clone(), bob_cfg.clone());
    let room = alice_wt
        .create_watch_together_room(CreateWatchTogetherRoomRequest {
            profile_id: alice_pid.clone(),
            canonical_media_id: anime_id.to_string(),
            ..Default::default()
        })
        .await?
        .into_view()
        .to_owned_message()
        .room
        .into_option()
        .ok_or("response field missing")?;
    let joined = bob_wt
        .join_watch_together_room(JoinWatchTogetherRoomRequest {
            profile_id: bob_pid.clone(),
            room_id: room.room_id.clone(),
            ..Default::default()
        })
        .await?
        .into_view()
        .to_owned_message()
        .room
        .into_option()
        .ok_or("response field missing")?;
    assert_eq!(joined.revision, 2);

    let synced = alice_wt
        .sync_watch_together_state(SyncWatchTogetherStateRequest {
            profile_id: alice_pid.clone(),
            room_id: room.room_id,
            playing: true,
            position_seconds: 42.5,
            playback_rate: 1.0,
            expected_revision: 2,
            ..Default::default()
        })
        .await?
        .into_view()
        .to_owned_message()
        .room
        .into_option()
        .ok_or("response field missing")?;
    assert!(synced.playing);
    assert_eq!(synced.revision, 3);

    // 7. RefreshSession rotates token and Logout revokes session.
    let refreshed = auth_client
        .refresh_session(RefreshSessionRequest {
            refresh_token: alice_ref,
            ..Default::default()
        })
        .await?
        .into_view()
        .to_owned_message()
        .tokens
        .into_option()
        .ok_or("response field missing")?;
    assert_ne!(refreshed.access_token, alice_tok);
    let new_alice_cfg = bearer_cfg(&base_uri, &refreshed.access_token)?;
    AuthServiceClient::new(pub_transport.clone(), new_alice_cfg.clone())
        .logout(LogoutRequest::default())
        .await?;
    let post_logout = AuthServiceClient::new(pub_transport.clone(), new_alice_cfg)
        .get_current_user(GetCurrentUserRequest::default())
        .await
        .expect_err("revoked session must be rejected");
    assert_eq!(post_logout.code, ErrorCode::Unauthenticated);

    // 8. Isolated OpsService.
    let ops_transport =
        ServiceTransport::new(ConnectRpcService::new(build_ops_router(state.clone())));
    let ops = OpsServiceClient::new(ops_transport, anon_cfg);
    let overview = ops
        .get_system_overview(GetSystemOverviewRequest::default())
        .await?
        .into_view()
        .to_owned_message();
    assert_eq!(overview.plugins_total, 2);
    assert_eq!(overview.plugins_unhealthy, 1);
    assert_eq!(overview.active_watch_together_rooms, 1);

    let statuses = ops
        .list_plugin_statuses(ListPluginStatusesRequest::default())
        .await?
        .into_view()
        .to_owned_message();
    let dead_plugin = statuses
        .plugins
        .iter()
        .find(|p| {
            p.manifest
                .as_option()
                .is_some_and(|m| m.id == "unreachable_plugin")
        })
        .ok_or("plugin missing")?;
    assert_eq!(
        dead_plugin.circuit_breaker,
        EnumValue::from(CircuitBreakerState::CIRCUIT_BREAKER_STATE_OPEN)
    );

    let eff = ops
        .get_effective_config(GetEffectiveConfigRequest::default())
        .await?
        .into_view()
        .to_owned_message();
    assert!(!eff.redacted_yaml.contains("/run/secrets/pg-dsn"));
    assert!(eff.redacted_yaml.contains("[REDACTED]"));

    let infra = ops
        .get_infrastructure_status(GetInfrastructureStatusRequest::default())
        .await?
        .into_view()
        .to_owned_message();
    assert_eq!(infra.backends.len(), 6);
    assert!(
        infra
            .backends
            .iter()
            .any(|b| b.implementation == "in_memory" && !b.supports_ha),
        "in-memory mode must report honest non-HA capabilities"
    );

    let _ = tx.send(());
    let _ = plugin_task.await;
    Ok(())
}
