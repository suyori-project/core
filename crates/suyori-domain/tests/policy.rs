//! Guardrails remain authoritative when clients choose their own capability strings.
use std::collections::BTreeSet;

use suyori_config::ServerConfig;
use suyori_domain::playback::{effective_policy, matching_variant, parse_release_title};
use uuid::Uuid;

const CONFIG: &str = r#"
apiVersion: suyori.io/v1
kind: ServerConfig
server: {public_listen: "127.0.0.1:8080", ha_mode: true}
database:
  postgres: {dsn_file: "file:///run/db"}
security:
  token_encryption_key_file: "file:///run/key"
  session_signing_key_file: "file:///run/session"
infrastructure:
  event_bus: {backend: postgres}
  client_transport: {backend: websocket}
  distributed_cache: {backend: postgres}
  presence_store: {backend: postgres}
  outbox_queue: {backend: postgres}
  lease_coordinator: {backend: postgres}
plugins: []
identity:
  rbac:
    roles:
      member: {ranking_profile: local, delivery_policy: direct}
      viewer: {ranking_profile: wide, delivery_policy: flexible}
ranking_profiles:
  local: {cached_only: true, max_size_bytes: 1024, allowed_protocols: [storage_path]}
  remote: {allowed_protocols: [http_direct]}
  wide: {cached_only: false, max_size_bytes: 2048, allowed_protocols: [storage_path,http_direct], signal_weights: {selected: 7}}
delivery_policies:
  direct: {max_concurrent_transforms: 1, allow_lossless_remux: false, allow_audio_transcode: false}
  flexible: {max_concurrent_transforms: 10, allow_video_transcode: true, preserve_ass_subtitles: false, preserve_embedded_fonts: false, preserve_chapters: false, preserve_hdr_metadata: false}
profile_policy_overrides:
  "019b2e80-7f00-7000-8000-000000000001": {ranking_profile: wide}
client_variants:
  - id: broad
    match: {platform: Web, player_engine: html5, user_agent_contains: "Media.Box"}
    ranking_profile: wide
    delivery_policy: flexible
  - id: narrow
    match: {platform: web}
    ranking_profile: remote
"#;

#[test]
fn literal_ascii_case_insensitive_first_match_narrows_multiple_roles() {
    let config = ServerConfig::from_yaml_str(CONFIG).unwrap().config;
    assert_eq!(
        matching_variant(&config, "WEB", "HTML5", "some Media.Box OS"),
        Some("broad")
    );
    assert_eq!(
        matching_variant(&config, "web", "html5", "other MediaXBox"),
        Some("narrow")
    );
    assert_eq!(
        matching_variant(&config, "web", "mpv", "Media.Box"),
        Some("narrow")
    );
    assert_eq!(
        matching_variant(&config, "desktop", "html5", "Media.Box"),
        None
    );
    let roles = BTreeSet::from(["member".to_string(), "viewer".to_string()]);
    let policy = effective_policy(&config, Uuid::now_v7(), &roles, Some("broad")).unwrap();
    assert!(policy.ranking.cached_only);
    assert_eq!(policy.ranking.max_size_bytes, Some(1024));
    assert_eq!(policy.ranking.allowed_protocols, ["storage_path"]);
    assert_eq!(policy.ranking.signal_weights["selected"], 7);
    let delivery = policy.delivery;
    assert!(
        !delivery.allow_video_transcode
            && !delivery.allow_audio_transcode
            && !delivery.allow_lossless_remux
    );
    assert_eq!(delivery.max_concurrent_transforms, 1);
    assert!(
        delivery.preserve_ass_subtitles
            && delivery.preserve_embedded_fonts
            && delivery.preserve_chapters
            && delivery.preserve_hdr_metadata
    );
    assert!(effective_policy(&config, Uuid::now_v7(), &roles, Some("narrow")).is_err());
    assert!(effective_policy(&config, Uuid::now_v7(), &roles, Some("removed")).is_err());
}

#[test]
fn operator_can_replace_only_the_ranking_binding() {
    let config = ServerConfig::from_yaml_str(CONFIG).unwrap().config;
    let viewer = BTreeSet::from(["member".to_string()]);
    let id = Uuid::parse_str("019b2e80-7f00-7000-8000-000000000001").unwrap();
    let policy = effective_policy(&config, id, &viewer, None).unwrap();
    assert!(!policy.ranking.cached_only);
    assert_eq!(policy.ranking.max_size_bytes, Some(2048));
    assert!(!policy.delivery.allow_lossless_remux);
    let legacy = ServerConfig::from_yaml_str(CONFIG.split("identity:").next().unwrap())
        .unwrap()
        .config;
    assert!(
        effective_policy(&legacy, id, &viewer, None)
            .unwrap()
            .ranking
            .cached_only
    );
}

#[test]
fn quality_hints_do_not_invent_channels_for_unspecified_audio() {
    let release = parse_release_title("Example.1080p.HEVC.7.1.Dual.Audio.HDR10+.mkv");
    assert!(release.is_dual_audio);
    assert_eq!(release.hdr_profile, "hdr10_plus");
    assert_eq!(release.audio_channels, None);
    assert_eq!(
        parse_release_title("Sample E01 AAC 5.1").audio_channels,
        Some(6)
    );
    assert_eq!(
        parse_release_title("Sample E01 7.1ch").audio_channels,
        Some(8)
    );
    assert_eq!(parse_release_title("Sample E01").audio_channels, None);
}

#[test]
fn variants_intersect_limits_and_keep_role_exclusions() -> Result<(), Box<dyn std::error::Error>> {
    let mut config = ServerConfig::from_yaml_str(CONFIG)?.config;
    let Some(local) = config.ranking_profiles.get_mut("local") else {
        panic!("missing test profile")
    };
    local.min_episode_size_bytes = Some(120);
    local.max_episode_size_bytes = Some(600);
    local.min_bitrate_kbps = Some(2000);
    local.max_bitrate_kbps = Some(12000);
    local.exclude_tags = vec!["cam".into()];
    local.blocked_groups = vec!["Disallowed".into()];
    local.preferred_audio_languages = vec!["ja".into()];
    let Some(wide) = config.ranking_profiles.get_mut("wide") else {
        panic!("missing test variant")
    };
    wide.min_episode_size_bytes = Some(10);
    wide.max_episode_size_bytes = Some(500);
    wide.min_bitrate_kbps = Some(3000);
    wide.exclude_tags = vec!["dv_only".into()];
    wide.blocked_groups = vec!["Other".into()];
    let roles = BTreeSet::from(["member".to_owned()]);
    let id = Uuid::now_v7();
    let ranking = effective_policy(&config, id, &roles, Some("broad"))?.ranking;
    assert_eq!(ranking.min_episode_size_bytes, Some(120));
    assert_eq!(ranking.max_episode_size_bytes, Some(500));
    assert_eq!(ranking.min_bitrate_kbps, Some(3000));
    assert_eq!(ranking.max_bitrate_kbps, Some(12000));
    assert_eq!(ranking.exclude_tags, ["dv_only", "cam"]);
    assert_eq!(ranking.blocked_groups, ["Other", "Disallowed"]);
    assert_eq!(ranking.preferred_audio_languages, ["ja"]);
    let Some(wide) = config.ranking_profiles.get_mut("wide") else {
        panic!("missing test variant")
    };
    wide.max_episode_size_bytes = Some(100);
    assert!(effective_policy(&config, id, &roles, Some("broad")).is_err());
    Ok(())
}
