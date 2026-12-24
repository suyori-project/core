//! Unit tests for declarative config loading, JSON Schema validation, HA topology checks, and redaction.

use suyori_config::{CatalogBundle, ConfigError, ServerConfig, ShelfBundle, SmartViewBundle};

const SAMPLE_CONFIG: &str = r#"
apiVersion: suyori.io/v1
kind: ServerConfig
server:
  public_listen: "0.0.0.0:8080"
  ops_listen: "0.0.0.0:9090"
  ha_mode: true
database:
  postgres:
    dsn_file: "file:///run/secrets/postgres/dsn"
security:
  token_encryption_key_file: "file:///run/secrets/security/kek"
  session_signing_key_file: "file:///run/secrets/security/session-key"
infrastructure:
  event_bus:
    backend: postgres
  client_transport:
    backend: websocket_and_sse
  distributed_cache:
    backend: postgres
  presence_store:
    backend: postgres
  outbox_queue:
    backend: postgres
  lease_coordinator:
    backend: postgres
plugins:
  - id: identity_oidc
    endpoint: "http://plugin-identity-oidc.suyori.svc:50051"
    categories: [identity]
    secret_files:
      client_secret: "file:///run/secrets/oidc/client-secret"
"#;

#[test]
fn valid_ha_config_parses_and_redacts_secrets() {
    let eff = ServerConfig::from_yaml_str(SAMPLE_CONFIG).expect("valid config");
    assert!(eff.config.server.ha_mode);
    assert_eq!(eff.sha256.len(), 64);
    assert!(!eff.redacted_yaml.contains("/run/secrets/postgres/dsn"));
    assert!(
        !eff.redacted_yaml
            .contains("/run/secrets/oidc/client-secret")
    );
    assert!(eff.redacted_yaml.contains("[REDACTED]"));
}

#[test]
fn ha_mode_with_in_memory_event_bus_fails_fast() {
    let invalid = SAMPLE_CONFIG.replace(
        "event_bus:\n    backend: postgres",
        "event_bus:\n    backend: in_memory",
    );
    let err = ServerConfig::from_yaml_str(&invalid).expect_err("must reject HA + in_memory");
    assert!(matches!(err, ConfigError::IncompatibleTopology(_)));
}

#[test]
fn smart_view_catalog_and_shelf_bundles_validate() {
    let catalogs = r#"
apiVersion: suyori.io/v1
kind: CatalogBundle
catalogs:
  - id: anime_trending
    title: "Trending Anime"
    domain: anime
    source:
      type: plugin_catalog
      plugin_id: metadata_anilist
      remote_catalog_id: trending
"#;
    let parsed_cat = CatalogBundle::from_yaml_str(catalogs).expect("valid catalog bundle");
    assert_eq!(parsed_cat.catalogs.len(), 1);

    let views = r#"
apiVersion: suyori.io/v1
kind: SmartViewBundle
views:
  - id: missed_sequels
    title: "Sequels You Missed"
    domain: anime
    uses: [home, discovery, notification]
    builtin: missed_sequels
    filter:
      all:
        - field: media.domain
          op: eq
          value: anime
        - field: library.in_library
          op: eq
          value: false
        - relation_exists:
            relation_type: prequel
            where:
              field: library.status
              op: eq
              value: completed
    scoring:
      - when:
          field: media.release_status
          op: eq
          value: finished
        weight: 25
    sort:
      - by: computed_score
        direction: desc
"#;
    let parsed_views = SmartViewBundle::from_yaml_str(views).expect("valid smart-view bundle");
    assert_eq!(parsed_views.views[0].id, "missed_sequels");

    let shelves = r#"
apiVersion: suyori.io/v1
kind: ShelfBundle
policy:
  allow_profile_overrides: true
  locked_shelf_ids: [home_continue]
layouts:
  - placement: home
    shelves:
      - id: home_continue
        title: "Continue Watching"
        source:
          smart_view_ref: missed_sequels
        exclude_items_from_shelves: []
"#;
    let parsed_shelves = ShelfBundle::from_yaml_str(shelves).expect("valid shelf bundle");
    assert_eq!(parsed_shelves.layouts[0].shelves.len(), 1);
}

#[test]
fn playback_bindings_must_refer_to_known_policies_and_unique_variants() {
    for bad in [
        "identity:\n  rbac:\n    roles:\n      viewer: {ranking_profile: unknown}",
        "profile_policy_overrides:\n  019b2e80-7f00-7000-8000-000000000001: {delivery_policy: unknown}",
        "client_variants:\n  - {id: tv, match: {platform: TV}, delivery_policy: unknown}",
        "delivery_policies:\n  pass: {}\nclient_variants:\n  - {id: tv, match: {platform: web}, delivery_policy: pass}\n  - {id: tv, match: {platform: tv}, delivery_policy: pass}",
    ] {
        let err = ServerConfig::from_yaml_str(&format!("{SAMPLE_CONFIG}\n{bad}")).unwrap_err();
        assert!(
            matches!(err, ConfigError::InvalidPlaybackBinding(_)),
            "{err}"
        );
    }
    for bad in [
        "prewarm_threshold_percent: 0",
        "prewarm_threshold_percent: 101",
        "client_variants: [{id: tv, match: {}, ranking_profile: test}]",
    ] {
        assert!(ServerConfig::from_yaml_str(&format!("{SAMPLE_CONFIG}\n{bad}")).is_err());
    }
}

#[test]
fn discovery_budgets_require_configured_indexers_and_bounded_deadlines() {
    let raw = format!(
        "{SAMPLE_CONFIG}
  - id: primary
    categories: [indexer]
    endpoint: http://indexer:50051
ranking_profiles:
  default:
    indexer_budgets:
      primary:
        timeout_ms: 750
  fresh:
    discovery_cache_ttl_seconds: 0
"
    );
    let config = ServerConfig::from_yaml_str(&raw).unwrap().config;
    assert_eq!(
        config.ranking_profiles["default"].discovery_cache_ttl_seconds,
        180
    );
    assert_eq!(
        config.ranking_profiles["fresh"].discovery_cache_ttl_seconds,
        0
    );
    assert_eq!(
        config.ranking_profiles["default"].indexer_budgets["primary"].timeout_ms,
        750
    );
    for invalid in [
        raw.replace("750", "99"),
        raw.replace("750", "120001"),
        raw.replace("primary:", "missing:"),
        raw.replace("primary:", "identity_oidc:"),
        raw.replace("seconds: 0", "seconds: 3601"),
    ] {
        assert!(ServerConfig::from_yaml_str(&invalid).is_err());
    }
}

#[test]
fn release_rules_require_normalized_tags_valid_languages_and_intersecting_bounds()
-> Result<(), Box<dyn std::error::Error>> {
    let yaml = format!(
        "{SAMPLE_CONFIG}
ranking_profiles:
  default:
    exclude_tags: [cam, ts, hardsub, dv_only, dts-hd]
    preferred_audio_languages: [ja, en-US]
    preferred_subtitle_languages: [en]
    preferred_groups: [Orbit, Pine]
    blocked_groups: [Reject]
    min_episode_size_bytes: 10
    max_episode_size_bytes: 20
    min_bitrate_kbps: 1000
    max_bitrate_kbps: 12000
"
    );
    let config = ServerConfig::from_yaml_str(&yaml)?.config;
    let profile = &config.ranking_profiles["default"];
    assert_eq!(profile.blocked_groups, ["Reject"]);
    assert_eq!(profile.preferred_audio_languages, ["ja", "en-US"]);
    assert_eq!(profile.max_bitrate_kbps, Some(12000));
    for invalid in [
        yaml.replace("cam, ts", "cam, cam"),
        yaml.replace("cam, ts", "CAM, ts"),
        yaml.replace("en-US", "not_a_language"),
        yaml.replace("Orbit, Pine", "Orbit, Orbit"),
        yaml.replace("Reject", "''"),
        yaml.replace("bytes: 10", "bytes: 21"),
        yaml.replace("bytes: 20", "bytes: 0"),
        yaml.replace("kbps: 1000", "kbps: 13000"),
        yaml.replace("kbps: 12000", "kbps: 4294967296"),
        yaml.replace("kbps: 1000", "kbps: 0"),
    ] {
        assert!(ServerConfig::from_yaml_str(&invalid).is_err());
    }
    Ok(())
}

#[test]
fn diagnostics_identify_rules_without_returning_input() {
    let marker = "private_test_marker";
    let cases = [
        (
            SAMPLE_CONFIG.replace("file:///run/secrets/security/session-key", marker),
            "session_signing_key_file",
        ),
        (
            format!(
                "{SAMPLE_CONFIG}\nranking_profiles:\n  {marker}:\n    preferred_groups: [{marker}, {marker}]"
            ),
            "uniqueItems",
        ),
        (
            format!(
                "{}\n{marker}: true",
                SAMPLE_CONFIG.replace("kind: ServerConfig", "")
            ),
            "missing \"kind\"",
        ),
        (
            format!("{SAMPLE_CONFIG}\n{marker}: true"),
            "additionalProperties",
        ),
        (format!("{SAMPLE_CONFIG}\n{marker}: [unfinished"), "line"),
        (
            format!(
                "{SAMPLE_CONFIG}\nranking_profiles:\n  {marker}:\n    indexer_budgets:\n      {marker}: {{timeout_ms: 500}}"
            ),
            "indexer_budgets",
        ),
        (
            format!(
                "{SAMPLE_CONFIG}\nranking_profiles:\n  {marker}:\n    min_bitrate_kbps: 1234\n    max_bitrate_kbps: 1000"
            ),
            "ranking_profiles",
        ),
    ];
    for (input, context) in cases {
        let error = ServerConfig::from_yaml_str(&input).expect_err("must reject invalid config");
        assert!(error.to_string().contains(context), "missing {context}");
        for diagnostic in [error.to_string(), format!("{error:?}")] {
            assert!(!diagnostic.contains(marker), "echoed input for {context}");
        }
        assert!(std::error::Error::source(&error).is_none());
    }
}

#[test]
fn typed_conversion_errors_never_retain_untrusted_values() {
    let marker = "typed_input_marker";
    let rejected = serde_json::from_value::<u32>(serde_json::json!(marker)).unwrap_err();
    let error = ConfigError::from(rejected);
    assert!(!error.to_string().contains(marker));
    assert!(!format!("{error:?}").contains(marker));
    assert!(std::error::Error::source(&error).is_none());
}

#[test]
fn format_validation_and_v1_schema_tightening_are_enforced() {
    let valid_uris = format!(
        "{SAMPLE_CONFIG}
server_override_unused: ignored
"
    );
    let _ = valid_uris;
    let with_uris = SAMPLE_CONFIG.replace(
        "  ha_mode: true",
        "  ha_mode: true\n  ops_auth_required: true\n  otel_endpoint: \"https://otel.example.org/v1/traces\"\n  cors_allowed_origins: [\"https://watch.example.org\"]",
    );
    let eff = ServerConfig::from_yaml_str(&with_uris).expect("valid URIs and ops_auth_required");
    assert!(eff.config.server.ops_auth_required);

    let with_bitrate = format!(
        "{SAMPLE_CONFIG}
delivery_policies:
  transcode_cap:
    allow_video_transcode: true
    max_video_bitrate_kbps: 15000
"
    );
    let eff_cap = ServerConfig::from_yaml_str(&with_bitrate).expect("valid max_video_bitrate_kbps");
    assert_eq!(
        eff_cap.config.delivery_policies["transcode_cap"].max_video_bitrate_kbps,
        Some(15000)
    );

    for bad in [
        SAMPLE_CONFIG.replace(
            "  ha_mode: true",
            "  ha_mode: true\n  otel_endpoint: \"not a valid uri\"",
        ),
        SAMPLE_CONFIG.replace(
            "  ha_mode: true",
            "  ha_mode: true\n  cors_allowed_origins: [\"not-a-uri\"]",
        ),
        format!("{SAMPLE_CONFIG}\nranking_profiles:\n  \"Bad Name\": {{}}"),
        format!("{SAMPLE_CONFIG}\ndelivery_policies:\n  \"Bad Policy\": {{}}"),
        format!("{SAMPLE_CONFIG}\ndelivery_policies:\n  cap:\n    max_video_bitrate_kbps: 0"),
        format!(
            "{SAMPLE_CONFIG}\nlibrary_sync:\n  trackers:\n    - plugin_id: library_anilist\n      domains: [anime]\n      sync_role: bidirectional\n      status_fallback_map:\n        on_hold: paused"
        ),
    ] {
        assert!(
            ServerConfig::from_yaml_str(&bad).is_err(),
            "expected schema validation failure for:\n{bad}"
        );
    }
}

#[test]
fn media_relay_config_validates_redacts_secrets_and_enforces_failover_bounds() {
    let with_relay = format!(
        "{SAMPLE_CONFIG}
media_relay:
  public_base_url: \"https://watch.example.org/media\"
  internal_base_url: \"http://media-relay.suyori.svc:8082/media\"
  control_listen: \"0.0.0.0:9095\"
  control_endpoint: \"http://core.suyori.svc:9095\"
  ticket_signing_key_file: \"file:///run/secrets/relay/signing-key\"
  control_auth_token_file: \"file:///run/secrets/relay/control-token\"
  ticket_ttl_seconds: 600
  revocation:
    heartbeat_seconds: 10
    staleness_window_seconds: 45
    replay_buffer_size: 2048
    fail_closed: true
delivery_policies:
  bounded:
    max_failover_attempts: 4
    resolution_deadline_ms: 8000
"
    );
    let eff = ServerConfig::from_yaml_str(&with_relay).expect("valid media_relay config");
    let relay = eff.config.media_relay.as_ref().expect("media_relay parsed");
    assert_eq!(relay.ticket_ttl_seconds, 600);
    assert_eq!(relay.upstream_timeout_ms, 15_000);
    assert_eq!(relay.transform_upstream_timeout_ms, 30_000);
    assert_eq!(relay.revocation.heartbeat_seconds, 10);
    assert_eq!(relay.revocation.replay_buffer_size, 2048);

    // Explicit upstream timeout overrides parse and serialize cleanly.
    let custom_timeouts = with_relay.replace(
        "  ticket_ttl_seconds: 600\n",
        "  ticket_ttl_seconds: 600\n  upstream_timeout_ms: 12000\n  transform_upstream_timeout_ms: 45000\n",
    );
    let custom_eff =
        ServerConfig::from_yaml_str(&custom_timeouts).expect("valid timeout overrides");
    let custom_relay = custom_eff.config.media_relay.as_ref().unwrap();
    assert_eq!(custom_relay.upstream_timeout_ms, 12_000);
    assert_eq!(custom_relay.transform_upstream_timeout_ms, 45_000);
    assert_eq!(
        eff.config.delivery_policies["bounded"].max_failover_attempts,
        4
    );
    assert_eq!(
        eff.config.delivery_policies["bounded"].resolution_deadline_ms,
        8000
    );
    assert!(!eff.redacted_yaml.contains("/run/secrets/relay/signing-key"));
    assert!(
        !eff.redacted_yaml
            .contains("/run/secrets/relay/control-token")
    );

    // Requires control_listen or ops_listen.
    let no_listener = with_relay
        .replace("  ops_listen: \"0.0.0.0:9090\"\n", "")
        .replace("  control_listen: \"0.0.0.0:9095\"\n", "");
    assert!(matches!(
        ServerConfig::from_yaml_str(&no_listener),
        Err(ConfigError::IncompatibleTopology(_))
    ));

    // Reject out-of-range failover limits and non-file:// signing key.
    for bad in [
        format!("{SAMPLE_CONFIG}\ndelivery_policies:\n  bad:\n    max_failover_attempts: 0"),
        format!("{SAMPLE_CONFIG}\ndelivery_policies:\n  bad:\n    max_failover_attempts: 21"),
        format!("{SAMPLE_CONFIG}\ndelivery_policies:\n  bad:\n    resolution_deadline_ms: 50"),
        format!("{SAMPLE_CONFIG}\ndelivery_policies:\n  bad:\n    resolution_deadline_ms: 120001"),
        with_relay.replace("file:///run/secrets/relay/signing-key", "inline-secret"),
        with_relay.replace(
            "  ticket_ttl_seconds: 600\n",
            "  ticket_ttl_seconds: 600\n  upstream_timeout_ms: 500\n",
        ),
        with_relay.replace(
            "  ticket_ttl_seconds: 600\n",
            "  ticket_ttl_seconds: 600\n  upstream_timeout_ms: 120001\n",
        ),
        with_relay.replace(
            "  ticket_ttl_seconds: 600\n",
            "  ticket_ttl_seconds: 600\n  transform_upstream_timeout_ms: 500\n",
        ),
        with_relay.replace(
            "  ticket_ttl_seconds: 600\n",
            "  ticket_ttl_seconds: 600\n  transform_upstream_timeout_ms: 300001\n",
        ),
    ] {
        assert!(
            ServerConfig::from_yaml_str(&bad).is_err(),
            "expected failure for:\n{bad}"
        );
    }
}
