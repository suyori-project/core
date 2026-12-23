//! Verification suite for v1.0.0 contract freeze fixes in Core.

use std::collections::BTreeSet;
use std::sync::Arc;

use http::{HeaderMap, HeaderValue, StatusCode, Uri, header::AUTHORIZATION};
use suyori_config::ServerConfig;
use suyori_contracts::buffa::MessageField;
use suyori_contracts::buffa_types::google::protobuf::{FieldMask, Timestamp};
use suyori_contracts::connectrpc::client::{ClientConfig, ServiceTransport};
use suyori_contracts::connectrpc::{ConnectRpcService, ErrorCode, Protocol};
use suyori_contracts::suyori::api::v1::{
    GetLibraryEntryRequest, GetMediaRequest, LibraryServiceClient, ListLibraryEntriesRequest,
    MarkEpisodeWatchedRequest, MediaServiceClient, PlaybackServiceClient,
    ReportPlaybackProgressRequest, UpdateLibraryEntryRequest,
};
use suyori_contracts::suyori::common::v1::{EpisodeKind as ProtoEpisodeKind, EpisodeRef};
use suyori_contracts::suyori::ops::v1::{GetSystemOverviewRequest, OpsServiceClient};
use suyori_contracts::suyori::plugin::v1::EpisodeMetadata;
use suyori_domain::media::{
    CanonicalEpisode, CanonicalMedia, EpisodeKind, MediaDomain, ReleaseStatus,
};
use suyori_server::api::conversions::{deterministic_episode_uuid, proto_episode_to_canonical};
use suyori_server::state::LoadedPresentation;
use suyori_server::store::{NewSession, SessionGrants, UserRecord, hash_token};
use suyori_server::{
    CoreSecrets, CoreState, build_ops_axum_router, build_ops_router, build_public_router,
};
use time::{Duration, OffsetDateTime};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use uuid::Uuid;

fn minimal_config(ops_auth_required: bool) -> suyori_config::EffectiveConfig {
    let yaml = format!(
        "apiVersion: suyori.io/v1\nkind: ServerConfig\nserver:\n  public_listen: \"127.0.0.1:0\"\n  ops_listen: \"127.0.0.1:0\"\n  ops_auth_required: {ops_auth_required}\n  ha_mode: false\n  cookie_secure: false\ndatabase:\n  postgres: {{ dsn_file: \"file:///run/secrets/pg-dsn\" }}\nsecurity:\n  token_encryption_key_file: \"file:///run/secrets/token-kek\"\n  session_signing_key_file: \"file:///run/secrets/session-key\"\ninfrastructure:\n  event_bus: {{ backend: in_memory }}\n  client_transport: {{ backend: websocket }}\n  distributed_cache: {{ backend: in_memory }}\n  presence_store: {{ backend: in_memory }}\n  outbox_queue: {{ backend: postgres }}\n  lease_coordinator: {{ backend: in_memory }}\nplugins: []\nidentity:\n  rbac:\n    roles:\n      operator: {{ ops_read: true, multi_profile: true, max_profiles: 5 }}\n      member: {{ ops_read: false, multi_profile: false, max_profiles: 1 }}\n"
    );
    ServerConfig::from_yaml_str(&yaml).expect("valid config")
}

async fn seed_user(state: &CoreState, name: &str, role: &str, token: &str) -> Uuid {
    let now = OffsetDateTime::now_utc();
    let user_id = Uuid::now_v7();
    let user = UserRecord {
        user_id,
        identity_plugin_id: "identity_oidc".into(),
        external_subject: name.into(),
        username: name.into(),
        display_name: name.into(),
        email: String::new(),
        active: true,
        roles: BTreeSet::from([role.to_owned()]),
    };
    let session = NewSession {
        session_id: Uuid::now_v7(),
        grants: SessionGrants {
            cookie_hash: hash_token(&format!("{token}-cookie")),
            bearer_hash: hash_token(token),
            refresh_hash: hash_token(&format!("{token}-refresh")),
            bearer_expires_at: now + Duration::hours(1),
            expires_at: now + Duration::hours(1),
        },
        idp_refresh_token_aead: None,
        idp_refresh_nonce: None,
    };
    state
        .store
        .sign_in(user, false, session)
        .await
        .expect("sign_in")
        .expect("active user");
    state
        .store
        .list_profiles_for_user(user_id)
        .await
        .expect("profiles")
        .into_iter()
        .next()
        .expect("default profile")
        .profile_id
}

fn bearer_cfg(token: &str) -> ClientConfig {
    let uri: Uri = "http://localhost".parse().unwrap();
    let mut headers = HeaderMap::new();
    headers.insert(
        AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
    );
    ClientConfig::new(uri)
        .with_protocol(Protocol::Connect)
        .with_default_headers(headers)
}

#[test]
fn episode_zero_and_season_zero_vs_none_uuids_are_distinct() {
    let media_id = Uuid::now_v7();
    let ep_zero_meta = EpisodeMetadata {
        episode_ref: MessageField::some(EpisodeRef {
            kind: ProtoEpisodeKind::EPISODE_KIND_SPECIAL.into(),
            season_number: Some(0),
            episode_number: Some(0),
            ..Default::default()
        }),
        ..Default::default()
    };
    let parsed = proto_episode_to_canonical(media_id, &ep_zero_meta, MediaDomain::Anime, "anidb");
    assert_eq!(parsed.episode_number, 0);
    assert_eq!(parsed.season_number, Some(0));

    let season_zero = deterministic_episode_uuid(media_id, EpisodeKind::Special, Some(0), 0);
    let season_none = deterministic_episode_uuid(media_id, EpisodeKind::Special, None, 0);
    assert_ne!(season_zero, season_none);
}

#[tokio::test]
async fn unknown_update_mask_rejected_and_read_side_progress_populated() {
    let state = CoreState::new_in_memory(
        minimal_config(false),
        LoadedPresentation::default(),
        CoreSecrets::default(),
    )
    .expect("state");
    let token = "member-token-1";
    let profile_id = seed_user(&state, "alice", "member", token).await;

    let anime_id = Uuid::now_v7();
    let ep1_id = deterministic_episode_uuid(anime_id, EpisodeKind::Regular, Some(1), 1);
    let ep2_id = deterministic_episode_uuid(anime_id, EpisodeKind::Regular, Some(1), 2);
    let now = OffsetDateTime::now_utc();
    let anime = CanonicalMedia {
        canonical_id: anime_id,
        domain: MediaDomain::Anime,
        anime_format: None,
        release_status: ReleaseStatus::Finished,
        primary_title: "Test Show".into(),
        titles: vec![],
        synopses: vec![],
        release_year: Some(2025),
        started_at: None,
        ended_at: None,
        backdrop_url: None,
        next_airing_episode: None,
        next_airing_at: None,
        total_episodes: Some(12),
        runtime_seconds: Some(1440),
        genres: vec![],
        tags: vec![],
        studios: vec![],
        community_score: None,
        artwork: vec![],
        is_adult: false,
        franchise_root_id: None,
        external_ids: vec![],
        relations: vec![],
        updated_at: now,
    };
    let make_ep = |id, num| CanonicalEpisode {
        canonical_episode_id: id,
        canonical_media_id: anime_id,
        kind: EpisodeKind::Regular,
        season_number: Some(1),
        episode_number: num,
        absolute_number: Some(num),
        titles: vec![],
        aired_at: None,
        runtime_seconds: Some(1440),
        still_url: None,
        is_filler: None,
        is_recap: None,
        external_ids: vec![],
    };
    state
        .upsert_canonical_media(anime, vec![make_ep(ep1_id, 1), make_ep(ep2_id, 2)])
        .await
        .unwrap();

    let transport =
        ServiceTransport::new(ConnectRpcService::new(build_public_router(state.clone())));
    let cfg = bearer_cfg(token);
    let library = LibraryServiceClient::new(transport.clone(), cfg.clone());
    let media = MediaServiceClient::new(transport.clone(), cfg.clone());
    let playback = PlaybackServiceClient::new(transport, cfg);

    // Unknown update_mask path must fail with INVALID_ARGUMENT.
    let err = library
        .update_library_entry(UpdateLibraryEntryRequest {
            profile_id: profile_id.to_string(),
            canonical_media_id: anime_id.to_string(),
            update_mask: MessageField::some(FieldMask {
                paths: vec!["nonexistent_field".into()],
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .expect_err("unknown update_mask path must fail");
    assert_eq!(err.code, ErrorCode::InvalidArgument);

    // Mark Ep 1 watched and report mid-episode resume progress on Ep 2.
    let marked = library
        .mark_episode_watched(MarkEpisodeWatchedRequest {
            profile_id: profile_id.to_string(),
            canonical_media_id: anime_id.to_string(),
            canonical_episode_id: ep1_id.to_string(),
            watched: true,
            position_seconds: Some(1400.0),
            duration_seconds: Some(1440.0),
            watched_at: MessageField::some(Timestamp {
                seconds: now.unix_timestamp(),
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_view()
        .to_owned_message()
        .entry
        .into_option()
        .unwrap();
    assert_eq!(marked.watched_episode_ids, vec![ep1_id.to_string()]);

    playback
        .report_playback_progress(ReportPlaybackProgressRequest {
            profile_id: profile_id.to_string(),
            canonical_media_id: anime_id.to_string(),
            canonical_episode_id: Some(ep2_id.to_string()),
            position_seconds: 321.5,
            duration_seconds: 1440.0,
            paused: true,
            recorded_at: MessageField::some(Timestamp {
                seconds: now.unix_timestamp() + 60,
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .unwrap();

    // GetLibraryEntry returns watched_episode_ids AND latest resume state (Ep 2).
    let entry = library
        .get_library_entry(GetLibraryEntryRequest {
            profile_id: profile_id.to_string(),
            canonical_media_id: anime_id.to_string(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_view()
        .to_owned_message()
        .entry
        .into_option()
        .unwrap();
    assert_eq!(entry.watched_episode_ids, vec![ep1_id.to_string()]);
    let resume = entry.resume.as_option().expect("resume populated");
    assert_eq!(
        resume.canonical_episode_id.as_deref(),
        Some(ep2_id.to_string().as_str())
    );
    assert!((resume.position_seconds - 321.5).abs() < 1e-6);

    // ListLibraryEntries returns watched_episode_ids and resume.
    let listed = library
        .list_library_entries(ListLibraryEntriesRequest {
            profile_id: profile_id.to_string(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_view()
        .to_owned_message();
    assert_eq!(listed.entries.len(), 1);
    assert_eq!(
        listed.entries[0].watched_episode_ids,
        vec![ep1_id.to_string()]
    );
    assert!(listed.entries[0].resume.is_set());

    // GetMedia returns both profile_entry.watched_episode_ids/resume AND episode_progress.
    let media_resp = media
        .get_media(GetMediaRequest {
            profile_id: profile_id.to_string(),
            canonical_media_id: anime_id.to_string(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_view()
        .to_owned_message();
    assert_eq!(media_resp.episode_progress.len(), 2);
    assert_eq!(
        media_resp.episode_progress[0]
            .canonical_episode_id
            .as_deref(),
        Some(ep2_id.to_string().as_str())
    );
    let profile_entry = media_resp
        .media
        .as_option()
        .and_then(|m| m.profile_entry.as_option())
        .expect("profile entry");
    assert_eq!(profile_entry.watched_episode_ids, vec![ep1_id.to_string()]);
    assert!(profile_entry.resume.is_set());
}

#[tokio::test]
async fn ops_read_rbac_is_enforced_on_ops_service_and_metrics() {
    let uri: Uri = "http://localhost".parse().unwrap();
    let mut ops_cases = vec![];
    for (strict, token, expect_code) in [
        (false, None, None),
        (false, Some("mem"), Some(ErrorCode::PermissionDenied)),
        (false, Some("op"), None),
        (true, None, Some(ErrorCode::Unauthenticated)),
        (true, Some("mem"), Some(ErrorCode::PermissionDenied)),
        (true, Some("op"), None),
    ] {
        ops_cases.push((strict, token, expect_code));
    }
    let state_open = CoreState::new_in_memory(
        minimal_config(false),
        LoadedPresentation::default(),
        CoreSecrets::default(),
    )
    .expect("state");
    seed_user(&state_open, "op", "operator", "op").await;
    seed_user(&state_open, "mem", "member", "mem").await;
    let state_strict = CoreState::new_in_memory(
        minimal_config(true),
        LoadedPresentation::default(),
        CoreSecrets::default(),
    )
    .expect("state");
    seed_user(&state_strict, "op", "operator", "op").await;
    seed_user(&state_strict, "mem", "member", "mem").await;
    let open_t = ServiceTransport::new(ConnectRpcService::new(build_ops_router(state_open)));
    let strict_t = ServiceTransport::new(ConnectRpcService::new(build_ops_router(
        state_strict.clone(),
    )));
    for (strict, token, expect_code) in ops_cases {
        let cfg = match token {
            Some(t) => bearer_cfg(t),
            None => ClientConfig::new(uri.clone()).with_protocol(Protocol::Connect),
        };
        let res = OpsServiceClient::new(
            if strict {
                strict_t.clone()
            } else {
                open_t.clone()
            },
            cfg,
        )
        .get_system_overview(GetSystemOverviewRequest::default())
        .await;
        match expect_code {
            None => assert!(res.is_ok(), "strict={strict} token={token:?} should pass"),
            Some(code) => assert_eq!(res.unwrap_err().code, code),
        }
    }

    // Verify /metrics RBAC over live loopback HTTP while /healthz stays open.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = oneshot::channel::<()>();
    let app = build_ops_axum_router(Arc::clone(&state_strict));
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = rx.await;
            })
            .await;
    });
    let client = reqwest::Client::new();
    let base = format!("http://{addr}");
    for (path, token, expected) in [
        ("/healthz", None, StatusCode::OK),
        ("/metrics", None, StatusCode::UNAUTHORIZED),
        ("/metrics", Some("mem"), StatusCode::FORBIDDEN),
        ("/metrics", Some("op"), StatusCode::OK),
    ] {
        let mut req = client.get(format!("{base}{path}"));
        if let Some(t) = token {
            req = req.bearer_auth(t);
        }
        assert_eq!(req.send().await.unwrap().status(), expected, "{path}");
    }
    let _ = tx.send(());
    let _ = server.await;
}
