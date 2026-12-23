//! Synthetic custom-provider PostgreSQL + ConnectRPC integration test.
//!
//! Registers completely fictional plugins (`acme_tracker`, `beta_meta`, `zeta_meta`,
//! `gamma_rec`, `delta_sub`, `epsilon_storage`) with invented namespaces (`acme_id`,
//! `beta_id`, `zeta_id`, `beta_ep`, `local_slot`, `custom_hash_64`) against real
//! PostgreSQL + ConnectRPC and proves library sync, episode numbering precedence,
//! `globally_unique_episode_id` ownership, recommendations, subtitle hash matching,
//! and manifest-driven conflict/tracker display names work end-to-end with zero
//! hardcoded provider knowledge in Core.

#[path = "synthetic_providers/plugins.rs"]
mod plugins;

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use sqlx::Row;
use suyori_config::{CatalogBundle, ServerConfig, SmartViewBundle};
use suyori_contracts::connectrpc::{Router, Server};
use suyori_contracts::suyori::api::v1::{
    EvaluateSmartViewRequest, GetMediaRequest, LibraryServiceClient, ListSyncConflictsRequest,
    MediaServiceClient, PlaybackServiceClient, ResolvePlaybackRequest, ResolveSyncConflictRequest,
    TriggerLibrarySyncRequest, UpdateLibraryEntryRequest, ViewServiceClient,
};
use suyori_contracts::suyori::common::v1::{
    ClientCapabilities, ConflictPolicy as ProtoConflictPolicy, HdrProfile,
};
use suyori_contracts::suyori::ops::v1::{ListAllSyncConflictsRequest, OpsServiceClient};
use suyori_contracts::suyori::plugin::v1::{
    LibraryPluginServiceExt, MetadataPluginServiceExt, PluginCategory, PluginServiceExt,
    RecommendationPluginServiceExt, StoragePluginServiceExt, SubtitlesPluginServiceExt,
};
use suyori_server::store::{StoredTrackerLink, TrackerTokenSecret};
use tokio::sync::oneshot;

use super::*;
use plugins::{
    AcmeTrackerPlugin, AcmeTrackerState, DeltaSubPlugin, EpsilonStoragePlugin, GammaRecPlugin,
    ManifestPlugin, SyntheticMetaPlugin,
};

async fn spawn_router(
    router: Router,
) -> Result<
    (SocketAddr, oneshot::Sender<()>, tokio::task::JoinHandle<()>),
    Box<dyn std::error::Error + Send + Sync>,
> {
    let bound = Server::bind("127.0.0.1:0".parse::<SocketAddr>()?).await?;
    let addr = bound.local_addr()?;
    let (tx, rx) = oneshot::channel::<()>();
    let handle = tokio::spawn(async move {
        let _ = bound
            .serve_with_graceful_shutdown(router, async {
                let _ = rx.await;
            })
            .await;
    });
    Ok((addr, tx, handle))
}

fn synthetic_presentation() -> LoadedPresentation {
    let catalogs = CatalogBundle::from_yaml_str(
        r#"
apiVersion: suyori.io/v1
kind: CatalogBundle
catalogs:
  - id: gamma_recs
    title: Gamma Recommendations
    domain: show
    cache_ttl_seconds: 60
    stale_while_revalidate_seconds: 60
    source:
      type: plugin_recommendation
      plugin_id: gamma_rec
      seed_statuses: [watching, completed]
      min_seed_score: 70
"#,
    )
    .expect("valid CatalogBundle");
    let views = SmartViewBundle::from_yaml_str(
        r#"
apiVersion: suyori.io/v1
kind: SmartViewBundle
views:
  - id: gamma_picks
    title: Gamma Picks
    domain: show
    uses: [home]
    base_catalog_ref: gamma_recs
    limit: 20
"#,
    )
    .expect("valid SmartViewBundle");
    let mut pres = LoadedPresentation::default();
    for c in catalogs.catalogs {
        pres.catalogs.insert(c.id.clone(), c);
    }
    for v in views.views {
        pres.smart_views.insert(v.id.clone(), v);
    }
    pres
}

#[tokio::test]
#[ignore = "run via tests/container/run.py with a private PostgreSQL TLS fixture"]
async fn synthetic_custom_providers_end_to_end_on_postgres()
-> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let path = std::env::var("SUYORI_TEST_DATABASE_DSN_FILE")?;
    let dsn = std::fs::read_to_string(path)?;
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

    let mut stops = Vec::new();
    let mut tasks = Vec::new();

    // 1. Identity plugin
    let id_router = IdentityPluginServiceExt::register(
        Arc::new(MockIdentityPlugin),
        PluginServiceExt::register(Arc::new(MockIdentityPlugin), Router::new()),
    );
    let (id_addr, tx, h) = spawn_router(id_router).await?;
    stops.push(tx);
    tasks.push(h);

    // 2. acme_tracker (no `library_` prefix!)
    let acme_state = Arc::new(Mutex::new(AcmeTrackerState {
        progress: 1,
        notes: "initial-remote".into(),
        pushed_ids: Vec::new(),
    }));
    let acme_router = LibraryPluginServiceExt::register(
        Arc::new(AcmeTrackerPlugin {
            state: acme_state.clone(),
        }),
        PluginServiceExt::register(
            Arc::new(ManifestPlugin {
                id: "acme_tracker".into(),
                name: "Acme Fictional Tracker".into(),
                categories: vec![PluginCategory::PLUGIN_CATEGORY_LIBRARY],
            }),
            Router::new(),
        ),
    );
    let (acme_addr, tx, h) = spawn_router(acme_router).await?;
    stops.push(tx);
    tasks.push(h);

    // 3. beta_meta (no `metadata_` prefix; `acme_id` listed BEFORE native `beta_id`)
    let beta_router = MetadataPluginServiceExt::register(
        Arc::new(SyntheticMetaPlugin {
            native_provider: "beta_id".into(),
            supported_providers: vec!["acme_id".into(), "beta_id".into()],
        }),
        PluginServiceExt::register(
            Arc::new(ManifestPlugin {
                id: "beta_meta".into(),
                name: "Beta Fictional Metadata".into(),
                categories: vec![PluginCategory::PLUGIN_CATEGORY_METADATA],
            }),
            Router::new(),
        ),
    );
    let (beta_addr, tx, h) = spawn_router(beta_router).await?;
    stops.push(tx);
    tasks.push(h);

    // 4. zeta_meta (listed FIRST in `episodes`, SECOND/omitted in `numbering`)
    let zeta_router = MetadataPluginServiceExt::register(
        Arc::new(SyntheticMetaPlugin {
            native_provider: "zeta_id".into(),
            supported_providers: vec!["zeta_id".into(), "acme_id".into()],
        }),
        PluginServiceExt::register(
            Arc::new(ManifestPlugin {
                id: "zeta_meta".into(),
                name: "Zeta Secondary Metadata".into(),
                categories: vec![PluginCategory::PLUGIN_CATEGORY_METADATA],
            }),
            Router::new(),
        ),
    );
    let (zeta_addr, tx, h) = spawn_router(zeta_router).await?;
    stops.push(tx);
    tasks.push(h);

    // 5. gamma_rec (no `recommendation_` prefix)
    let observed_seeds = Arc::new(Mutex::new(Vec::new()));
    let gamma_router = RecommendationPluginServiceExt::register(
        Arc::new(GammaRecPlugin {
            observed_seeds: observed_seeds.clone(),
        }),
        PluginServiceExt::register(
            Arc::new(ManifestPlugin {
                id: "gamma_rec".into(),
                name: "Gamma Fictional Recs".into(),
                categories: vec![PluginCategory::PLUGIN_CATEGORY_RECOMMENDATION],
            }),
            Router::new(),
        ),
    );
    let (gamma_addr, tx, h) = spawn_router(gamma_router).await?;
    stops.push(tx);
    tasks.push(h);

    // 6. delta_sub (uses invented `custom_hash_64`)
    let observed_sub_reqs = Arc::new(Mutex::new(Vec::new()));
    let delta_router = SubtitlesPluginServiceExt::register(
        Arc::new(DeltaSubPlugin {
            observed_requests: observed_sub_reqs.clone(),
        }),
        PluginServiceExt::register(
            Arc::new(ManifestPlugin {
                id: "delta_sub".into(),
                name: "Delta Fictional Subtitles".into(),
                categories: vec![PluginCategory::PLUGIN_CATEGORY_SUBTITLES],
            }),
            Router::new(),
        ),
    );
    let (delta_addr, tx, h) = spawn_router(delta_router).await?;
    stops.push(tx);
    tasks.push(h);

    // 7. epsilon_storage (declares `custom_hash_64` + `unused_hash`)
    let stat_calls = Arc::new(Mutex::new(0usize));
    let epsilon_router = StoragePluginServiceExt::register(
        Arc::new(EpsilonStoragePlugin {
            stream_url: "http://127.0.0.1:1/synthetic.webm".into(),
            stat_calls: stat_calls.clone(),
        }),
        PluginServiceExt::register(
            Arc::new(ManifestPlugin {
                id: "epsilon_storage".into(),
                name: "Epsilon Fictional Storage".into(),
                categories: vec![PluginCategory::PLUGIN_CATEGORY_STORAGE],
            }),
            Router::new(),
        ),
    );
    let (epsilon_addr, tx, h) = spawn_router(epsilon_router).await?;
    stops.push(tx);
    tasks.push(h);

    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(dsn.trim())
        .await?;
    run_migrations(&pool).await?;

    let yaml = format!(
        r#"
apiVersion: suyori.io/v1
kind: ServerConfig
server:
  public_listen: "127.0.0.1:0"
  ops_listen: "127.0.0.1:0"
  ha_mode: true
  cookie_secure: false
database:
  postgres:
    dsn_file: "file:///run/secrets/pg-dsn"
security:
  token_encryption_key_file: "file:///run/secrets/token-kek"
  session_signing_key_file: "file:///run/secrets/session-key"
infrastructure:
  event_bus: {{ backend: postgres }}
  client_transport: {{ backend: websocket }}
  distributed_cache: {{ backend: postgres }}
  presence_store: {{ backend: postgres }}
  outbox_queue: {{ backend: postgres }}
  lease_coordinator: {{ backend: postgres }}
identity:
  default_provider_plugin_id: mock_identity
  rbac:
    roles:
      owner:
        ops_read: true
        multi_profile: true
        max_profiles: 4
        watch_together_host: true
    group_mappings:
      owners: [owner]
plugins:
  - id: mock_identity
    endpoint: "http://{id_addr}"
    categories: [identity]
    timeout_ms: 4000
  - id: acme_tracker
    endpoint: "http://{acme_addr}"
    categories: [library]
    timeout_ms: 4000
  - id: beta_meta
    endpoint: "http://{beta_addr}"
    categories: [metadata]
    timeout_ms: 4000
  - id: zeta_meta
    endpoint: "http://{zeta_addr}"
    categories: [metadata]
    timeout_ms: 4000
  - id: gamma_rec
    endpoint: "http://{gamma_addr}"
    categories: [recommendation]
    timeout_ms: 4000
  - id: delta_sub
    endpoint: "http://{delta_addr}"
    categories: [subtitles]
    timeout_ms: 4000
  - id: epsilon_storage
    endpoint: "http://{epsilon_addr}"
    categories: [storage]
    timeout_ms: 4000
metadata:
  domain_precedence:
    show:
      numbering: [beta_meta]
      episodes: [zeta_meta, beta_meta]
      titles: [beta_meta, zeta_meta]
library_sync:
  trackers:
    - plugin_id: acme_tracker
      domains: [show]
      sync_role: bidirectional
      conflict_policy: manual_review
ranking_profiles:
  default:
    cached_only: true
    allowed_protocols: [storage_path]
delivery_policies:
  default:
    allow_lossless_remux: false
    allow_audio_transcode: false
    allow_video_transcode: false
media_relay:
  public_base_url: "https://watch.example.test/media"
  internal_base_url: "http://127.0.0.1:8082/media"
  control_endpoint: "http://127.0.0.1:9091"
  ticket_signing_key_file: "file:///run/secrets/relay-signing-key"
  ticket_ttl_seconds: 900
"#
    );

    let cfg = ServerConfig::from_yaml_str(&yaml)?;
    let state = CoreState::connect_postgres(
        cfg,
        synthetic_presentation(),
        pool.clone(),
        CoreSecrets::default(),
    )
    .await?;
    state.plugins.probe_all().await;

    let base_uri: Uri = "http://localhost".parse()?;
    let anon_cfg = ClientConfig::new(base_uri.clone()).with_protocol(Protocol::Connect);
    let pub_t = ServiceTransport::new(ConnectRpcService::new(build_public_router(state.clone())));
    let ops_t = ServiceTransport::new(ConnectRpcService::new(build_ops_router(state.clone())));

    let auth = AuthServiceClient::new(pub_t.clone(), anon_cfg);
    let (owner_tok, _, owner_uid_str) = login_user(&auth, "code-synthetic").await?;
    let owner_uid = Uuid::parse_str(&owner_uid_str)?;
    let owner_cfg = bearer_cfg(&base_uri, &owner_tok)?;

    let profiles = ProfileServiceClient::new(pub_t.clone(), owner_cfg.clone())
        .list_profiles(ListProfilesRequest::default())
        .await?
        .into_view()
        .to_owned_message()
        .profiles;
    let profile_id_str = profiles[0].profile_id.clone();
    let profile_id = Uuid::parse_str(&profile_id_str)?;

    // Link `acme_tracker` with AEAD-encrypted credentials.
    let secret = TrackerTokenSecret {
        redirect_uri: "http://localhost/callback".into(),
        access_token: "acme-token".into(),
        refresh_token: None,
        expires_at_unix: None,
    };
    let (ct, nonce) = suyori_server::api::sync_runtime::credentials::seal(
        &state,
        profile_id,
        "acme_tracker",
        &secret,
    )?;
    state
        .store
        .upsert_owned_tracker_link(
            owner_uid,
            StoredTrackerLink {
                profile_id,
                plugin_id: "acme_tracker".into(),
                account_handle: "acme-viewer".into(),
                encrypted_tokens_aead: ct,
                aead_nonce: nonce,
                declaratively_managed: false,
                last_watermark: None,
                last_synced_at: None,
            },
        )
        .await?;

    // Assert TrackerLinkSummary.plugin_display_name comes from PluginManifest.name.
    let linked_profiles = ProfileServiceClient::new(pub_t.clone(), owner_cfg.clone())
        .list_profiles(ListProfilesRequest::default())
        .await?
        .into_view()
        .to_owned_message()
        .profiles;
    let acme_link = linked_profiles[0]
        .tracker_links
        .iter()
        .find(|l| l.plugin_id == "acme_tracker")
        .expect("acme_tracker link present");
    assert_eq!(acme_link.plugin_display_name, "Acme Fictional Tracker");

    // 1. Pull initial library entry via `acme_tracker` -> ingests `acme_id:42` + `beta_meta`.
    let lib = LibraryServiceClient::new(pub_t.clone(), owner_cfg.clone());
    let first_sync = lib
        .trigger_library_sync(TriggerLibrarySyncRequest {
            profile_id: profile_id_str.clone(),
            plugin_id: Some("acme_tracker".into()),
            pull_remote: true,
            push_local: false,
            ..Default::default()
        })
        .await?
        .into_view()
        .to_owned_message();
    assert_eq!(first_sync.imported_entries, 1);

    let show_id = state
        .store
        .find_media_by_external_id("beta_id", MediaDomain::Show, "700")
        .await?
        .expect("Starlight Chronicles ingested with beta_id:700");

    // Verify numbering anchor in PG was driven by `numbering: [beta_meta]` + `native_id_provider: "beta_id"`
    // (NOT `zeta_meta` from `episodes`, and NOT `acme_id` from `supported_id_providers.first()`!).
    let numbering_anchor: serde_json::Value =
        sqlx::query_scalar("SELECT numbering->'anchor' FROM media_ingestion WHERE canonical_id=$1")
            .bind(show_id)
            .fetch_one(&pool)
            .await?;
    assert_eq!(numbering_anchor["provider"], "beta_id");
    assert_eq!(numbering_anchor["value"], "700");

    // 2. Lazy episode hydration & generic `globally_unique_episode_id` scoping in PostgreSQL.
    let media_client = MediaServiceClient::new(pub_t.clone(), owner_cfg.clone());
    let detail = media_client
        .get_media(GetMediaRequest {
            profile_id: profile_id_str.clone(),
            canonical_media_id: show_id.to_string(),
            ..Default::default()
        })
        .await?
        .into_view()
        .to_owned_message();
    assert_eq!(detail.episodes.len(), 1);
    let ep_ref = detail.episodes[0]
        .episode_ref
        .as_option()
        .expect("episode_ref present");
    let ep_id = Uuid::parse_str(&ep_ref.canonical_episode_id)?;
    let ep_ext_scopes: Vec<(String, String)> = sqlx::query(
        "SELECT provider, scope FROM episode_id_owners WHERE canonical_episode_id=$1 ORDER BY provider",
    )
    .bind(ep_id)
    .fetch_all(&pool)
    .await?
    .into_iter()
    .map(|row| (row.get("provider"), row.get("scope")))
    .collect();
    assert_eq!(
        ep_ext_scopes,
        vec![
            ("beta_ep".to_owned(), "provider".to_owned()),
            ("local_slot".to_owned(), show_id.to_string()),
        ]
    );

    // Competing second show claiming the same `beta_ep` (globally unique) and `local_slot` (parent-scoped).
    let competing_media = Uuid::now_v7();
    let competing_ep = Uuid::now_v7();
    sqlx::query(
        "INSERT INTO canonical_media (canonical_id, domain, primary_title) VALUES ($1, 'show', 'Competing Show')",
    )
    .bind(competing_media)
    .execute(&pool)
    .await?;
    let competing_ids = serde_json::json!([
        {"provider":"beta_ep","domain":"show","value":"ep-700-1","confidence":1.0,"source_plugin_id":"beta_meta","globally_unique_episode_id":true},
        {"provider":"local_slot","domain":"show","value":"1","confidence":1.0,"source_plugin_id":"beta_meta","globally_unique_episode_id":false}
    ]);
    sqlx::query(
        "INSERT INTO canonical_episodes (canonical_episode_id, canonical_media_id, kind, season_number, episode_number, external_ids_json)
         VALUES ($1, $2, 'regular', 1, 1, $3)",
    )
    .bind(competing_ep)
    .bind(competing_media)
    .bind(competing_ids)
    .execute(&pool)
    .await?;
    let mapped_competing: serde_json::Value = sqlx::query_scalar(
        "SELECT external_ids_json FROM mapped_episodes WHERE canonical_episode_id=$1",
    )
    .bind(competing_ep)
    .fetch_one(&pool)
    .await?;
    let mapped_arr = mapped_competing.as_array().expect("mapped array");
    assert_eq!(mapped_arr.len(), 1);
    assert_eq!(mapped_arr[0]["provider"], "local_slot");

    // 3. Conflict display name (Public API + OpsService) & capability-driven tracker push.
    {
        let mut g = acme_state.lock().expect("lock acme");
        g.progress = 3;
        g.notes = "remote-edited".into();
    }
    lib.update_library_entry(UpdateLibraryEntryRequest {
        profile_id: profile_id_str.clone(),
        canonical_media_id: show_id.to_string(),
        progress_count: Some(2),
        notes: Some("local-edited".into()),
        ..Default::default()
    })
    .await?;
    let conflict_sync = lib
        .trigger_library_sync(TriggerLibrarySyncRequest {
            profile_id: profile_id_str.clone(),
            plugin_id: Some("acme_tracker".into()),
            pull_remote: true,
            push_local: true,
            ..Default::default()
        })
        .await?
        .into_view()
        .to_owned_message();
    assert!(conflict_sync.open_conflicts >= 1);

    let pub_conflicts = lib
        .list_sync_conflicts(ListSyncConflictsRequest {
            profile_id: profile_id_str.clone(),
            ..Default::default()
        })
        .await?
        .into_view()
        .to_owned_message()
        .conflicts;
    assert!(!pub_conflicts.is_empty());
    assert!(
        pub_conflicts
            .iter()
            .all(|c| c.plugin_display_name == "Acme Fictional Tracker")
    );

    let ops_conflicts = OpsServiceClient::new(ops_t, owner_cfg.clone())
        .list_all_sync_conflicts(ListAllSyncConflictsRequest::default())
        .await?
        .into_view()
        .to_owned_message()
        .conflicts;
    assert!(!ops_conflicts.is_empty());
    assert!(
        ops_conflicts
            .iter()
            .all(|c| c.plugin_display_name == "Acme Fictional Tracker")
    );

    // Resolve conflicts & deliver push -> verify `acme_tracker` receives `acme_id:42`!
    for c in &pub_conflicts {
        lib.resolve_sync_conflict(ResolveSyncConflictRequest {
            profile_id: profile_id_str.clone(),
            conflict_id: c.conflict_id.clone(),
            resolution: ProtoConflictPolicy::CONFLICT_POLICY_PREFER_LOCAL.into(),
            ..Default::default()
        })
        .await?;
    }
    let binding = &state.effective_config.config.library_sync.trackers[0];
    suyori_server::api::sync_runtime::deliver_one(&state, binding).await?;
    {
        let g = acme_state.lock().expect("lock acme");
        assert!(
            g.pushed_ids
                .iter()
                .any(|id| id.provider == "acme_id" && id.value == "42"),
            "expected push using capability-declared acme_id:42, got {:?}",
            g.pushed_ids
        );
    }

    // 4. Recommendations via `gamma_rec` using `supported_seed_id_providers: ["beta_id"]`.
    let view_client = ViewServiceClient::new(pub_t.clone(), owner_cfg.clone());
    let recs = view_client
        .evaluate_smart_view(EvaluateSmartViewRequest {
            profile_id: profile_id_str.clone(),
            view_id: "gamma_picks".into(),
            ..Default::default()
        })
        .await?
        .into_view()
        .to_owned_message();
    assert_eq!(recs.items.len(), 1);
    let rec_title = &recs.items[0].metadata.titles[0].value;
    assert_eq!(rec_title, "Nebula Echoes");
    {
        let seeds = observed_seeds.lock().expect("lock gamma seeds");
        assert!(
            seeds.iter().any(|s| {
                s.external_id
                    .as_option()
                    .is_some_and(|e| e.provider == "beta_id" && e.value == "700")
            }),
            "expected gamma_rec to receive beta_id:700 seed, got {seeds:?}"
        );
    }

    // 5. Subtitle hash matching intersecting `epsilon_storage` + `delta_sub` on `custom_hash_64`.
    let playback = PlaybackServiceClient::new(pub_t, owner_cfg);
    let resolved = playback
        .resolve_playback(ResolvePlaybackRequest {
            profile_id: profile_id_str,
            canonical_media_id: show_id.to_string(),
            canonical_episode_id: Some(ep_id.to_string()),
            client: MessageField::some(ClientCapabilities {
                platform: "web".into(),
                player_engine: "html5".into(),
                direct_containers: vec!["webm".into()],
                video_codecs: vec!["vp9".into()],
                audio_codecs: vec!["opus".into()],
                subtitle_formats: vec!["srt".into()],
                hdr_profiles: vec![HdrProfile::HDR_PROFILE_SDR.into()],
                ..Default::default()
            }),
            ..Default::default()
        })
        .await?
        .into_view()
        .to_owned_message();
    let primary = resolved
        .primary_stream
        .as_option()
        .expect("primary_stream present");
    assert!(
        primary
            .stream_url
            .starts_with("https://watch.example.test/media/streams/v1."),
        "expected relayed /media/streams/ URL, got {}",
        primary.stream_url
    );
    assert!(primary.required_headers.is_empty());
    assert!(
        resolved
            .subtitles
            .iter()
            .any(|t| t.source_plugin_id == "delta_sub"),
        "expected delta_sub subtitle track in resolved playback"
    );
    assert_eq!(*stat_calls.lock().expect("stat calls"), 1);
    {
        let reqs = observed_sub_reqs.lock().expect("sub reqs");
        assert_eq!(reqs.len(), 1);
        assert_eq!(
            reqs[0]
                .file_hashes
                .get("custom_hash_64")
                .map(String::as_str),
            Some("deadbeefcafebabe")
        );
        assert!(!reqs[0].file_hashes.contains_key("unused_hash"));
        assert_eq!(reqs[0].file_hash, "deadbeefcafebabe");
    }

    // Clean up all rows created by this test so shared PostgreSQL fixtures remain pristine.
    let rec_show_id = state
        .store
        .find_media_by_external_id("beta_id", MediaDomain::Show, "701")
        .await?;
    let mut media_to_delete = vec![show_id, competing_media];
    if let Some(rec_id) = rec_show_id {
        media_to_delete.push(rec_id);
    }
    let _ = sqlx::query(
        "DELETE FROM relay_grants WHERE session_id IN (SELECT session_id FROM playback_sessions WHERE profile_id=$1)",
    )
    .bind(profile_id)
    .execute(&pool)
    .await;
    let _ = sqlx::query("DELETE FROM playback_sessions WHERE profile_id=$1")
        .bind(profile_id)
        .execute(&pool)
        .await;
    let _ = sqlx::query("DELETE FROM playback_traces WHERE profile_id=$1")
        .bind(profile_id)
        .execute(&pool)
        .await;
    let _ = sqlx::query("DELETE FROM discovery_snapshots WHERE profile_id=$1")
        .bind(profile_id)
        .execute(&pool)
        .await;
    let _ = sqlx::query("DELETE FROM infra_outbox WHERE topic='library_sync:acme_tracker'")
        .execute(&pool)
        .await;
    let _ = sqlx::query("DELETE FROM infra_cache WHERE cache_key LIKE 'rec-caps:v1:gamma_rec:%'")
        .execute(&pool)
        .await;
    let _ = sqlx::query("DELETE FROM canonical_media WHERE canonical_id = ANY($1)")
        .bind(&media_to_delete)
        .execute(&pool)
        .await;
    let _ = sqlx::query("DELETE FROM profiles WHERE profile_id=$1")
        .bind(profile_id)
        .execute(&pool)
        .await;
    let _ = sqlx::query("DELETE FROM user_sessions WHERE user_id=$1")
        .bind(owner_uid)
        .execute(&pool)
        .await;
    let _ = sqlx::query("DELETE FROM users WHERE user_id=$1")
        .bind(owner_uid)
        .execute(&pool)
        .await;

    for tx in stops {
        let _ = tx.send(());
    }
    for h in tasks {
        let _ = h.await;
    }
    pool.close().await;
    Ok(())
}
