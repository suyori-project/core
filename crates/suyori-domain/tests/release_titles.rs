//! Deterministic expectations for hand-curated release naming conventions.
use std::collections::BTreeSet;
use suyori_domain::playback::{DolbyVision, EpisodeContext, ParsedRelease, parse_release_title};

fn agrees(field: &str, p: &ParsedRelease) -> bool {
    let (key, expected) = field.split_once('=').unwrap_or((field, ""));
    let value = Some(expected);
    match key {
        "group" => p.release_group.as_deref() == value,
        "no-group" => p.release_group.is_none(),
        "height" => p.height == expected.parse().ok(),
        "video" => p.video_codec.as_deref() == value,
        "depth" => p.bit_depth == expected.parse().ok(),
        "audio" => p.audio_codec.as_deref() == value,
        "channels" => p.audio_channels == expected.parse().ok(),
        "container" => p.container.as_deref() == value,
        "revision" => p.revision_tag.as_deref() == value,
        "lang" => p.audio_languages.join(",") == expected,
        "subs" => p.subtitle_languages.join(",") == expected,
        "hdr" => p.hdr_profile == expected,
        "dv_only" => {
            p.dolby_vision_profile == Some(DolbyVision::Required) && p.tags.iter().any(|s| s == key)
        }
        "dv_hdr10" => {
            p.dolby_vision_profile == Some(DolbyVision::Hdr10Base)
                && p.tags.iter().any(|s| s == key)
        }
        "season" => p.season == expected.parse().ok(),
        "pack" => p.is_season_pack == Some(true) && p.episode_count == expected.parse().ok(),
        "single" => p.is_season_pack == Some(false),
        "multiple" => p.multi_season,
        "source" => p.source_tier.as_deref() == value,
        absent if absent.starts_with('!') => !p.tags.iter().any(|s| s == &absent[1..]),
        tag => p.tags.iter().any(|s| s == tag),
    }
}

#[test]
fn release_corpus() {
    let mut titles = BTreeSet::new();
    let mut failures = Vec::new();
    for row in include_str!("fixtures/release-titles.txt")
        .lines()
        .filter(|s| !s.starts_with('#') && !s.is_empty())
    {
        let Some((title, checks)) = row.split_once('|') else {
            panic!("missing assertions for {row}")
        };
        assert!(titles.insert(title));
        let parsed = parse_release_title(title);
        assert_eq!(parsed, parse_release_title(title));
        assert!(checks.split_whitespace().count() >= 2);
        for field in checks.split_whitespace() {
            if !agrees(field, &parsed) {
                failures.push(format!("{title} expected {field}"));
            }
        }
    }
    assert!(titles.len() >= 100);
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn pack_sizing_uses_explicit_ranges_then_known_single_season_and_never_guesses_a_missing_count() {
    let context = EpisodeContext {
        season: Some(2),
        regular_count: Some(20),
        runtime_seconds: Some(2_000),
        film: false,
    };
    for (title, expected) in [
        ("Show S02 Complete", Some((2_000_000_000, 8_000))),
        ("Show S02E01-E10", Some((4_000_000_000, 16_000))),
        ("Show S02E12", Some((40_000_000_000, 160_000))),
        ("Show S01", None),
        ("Show S01-S03", None),
    ] {
        let mut p = parse_release_title(title);
        p.estimate(40_000_000_000, context);
        assert_eq!(p.per_episode_size_bytes, expected.map(|x| x.0), "{title}");
        assert_eq!(p.bitrate_kbps, expected.map(|x| x.1), "{title}");
    }
    let mut unknown = parse_release_title("Show Batch");
    unknown.estimate(1_000, EpisodeContext::default());
    assert!(unknown.per_episode_size_bytes.is_none());
    let mut film = parse_release_title("Film");
    film.estimate(
        u64::MAX,
        EpisodeContext {
            film: true,
            runtime_seconds: Some(1),
            ..Default::default()
        },
    );
    assert_eq!(film.per_episode_size_bytes, Some(u64::MAX));
    assert_eq!(film.bitrate_kbps, None);
}

#[test]
fn bounds_are_inclusive_and_unknown_values_cannot_bypass_limits() {
    use suyori_config::{DeliveryPolicyConfig, RankingProfileConfig};
    use suyori_domain::playback::{
        CandidateAvailabilityState, CandidateInput, ClientProfile, rank_candidates,
    };
    let mut profile = RankingProfileConfig {
        min_episode_size_bytes: Some(1_000_000),
        max_episode_size_bytes: Some(1_000_000),
        min_bitrate_kbps: Some(800),
        max_bitrate_kbps: Some(800),
        preferred_groups: vec!["Pine".into()],
        ..Default::default()
    };
    let candidate = |parsed| CandidateInput {
        candidate_id: "release".into(),
        protocol: "http_direct".into(),
        title: "[Pine] Example E01-E02".into(),
        parsed,
        size_bytes: 2_000_000,
        source_plugin_id: "source".into(),
        availability: CandidateAvailabilityState::InstantCached,
    };
    let rank = |p: &RankingProfileConfig, parsed| {
        rank_candidates(
            &[candidate(parsed)],
            &[],
            p,
            &ClientProfile::default(),
            &DeliveryPolicyConfig::default(),
        )
    };
    let mut release = parse_release_title("[Pine] Example E01-E02");
    release.estimate(
        2_000_000,
        EpisodeContext {
            runtime_seconds: Some(10),
            ..Default::default()
        },
    );
    assert_eq!(rank(&profile, Some(release.clone())).0.len(), 1);
    assert!(
        rank(&profile, None).1[0]
            .reason
            .contains("unknown bitrate_kbps")
    );
    assert!(
        rank(&profile, Some(parse_release_title("Example Complete"))).1[0]
            .reason
            .contains("unknown per_episode_size_bytes")
    );
    profile.max_size_bytes = Some(1_999_999);
    assert!(
        rank(&profile, Some(release.clone())).1[0]
            .reason
            .contains("max_size_bytes")
    );
    profile.max_size_bytes = None;
    profile.blocked_groups = vec!["pine".into()];
    assert!(
        rank(&profile, Some(release)).1[0]
            .reason
            .contains("blocked_groups")
    );
}

#[test]
fn mixed_hdr_signals_never_invent_a_fallback() {
    let supported = ["hdr10".to_string()];
    for title in ["DV P5", "DV", "DV P8.4", "DV P5 HDR10"] {
        let parsed = parse_release_title(title);
        assert_eq!(
            parsed.compatible_hdr(&parsed.hdr_profile, &supported),
            "dolby_vision"
        );
    }
    let mut parsed = parse_release_title("DV P8.1");
    assert_eq!(
        parsed.compatible_hdr(&parsed.hdr_profile, &supported),
        "hdr10"
    );
    assert_eq!(
        parsed.compatible_hdr(
            &parsed.hdr_profile,
            &["dolby_vision".into(), "hdr10".into()]
        ),
        "dolby_vision"
    );
    parsed.include(parse_release_title("DoVi P5"));
    assert!(parsed.tags.iter().all(|s| s != "dv_hdr10"));
    assert_eq!(
        parsed.compatible_hdr(&parsed.hdr_profile, &supported),
        "dolby_vision"
    );
}

#[test]
fn cour_and_part_labels_cannot_reduce_a_single_episodes_size() {
    use suyori_config::{DeliveryPolicyConfig, RankingProfileConfig};
    use suyori_domain::playback::{
        CandidateAvailabilityState, CandidateInput, ClientProfile, rank_candidates,
    };
    let policy = RankingProfileConfig {
        max_episode_size_bytes: Some(2_000_000_000),
        ..Default::default()
    };
    let context = EpisodeContext {
        regular_count: Some(24),
        runtime_seconds: Some(2_000),
        ..Default::default()
    };
    for (title, pack) in [
        ("Show.Cour.2.E01v3.10bit.mkv", false),
        ("Series Part 2 - 17v2 [1080p]", false),
        ("Show Cour 2 - 17", false),
        ("Show Season 2 - 17", false),
        ("Show Cour 2 - 13-24", true),
        ("Series Part 2 - 01-12", true),
        ("Show Cour 2 Complete", true),
    ] {
        let mut parsed = parse_release_title(title);
        parsed.estimate(12_000_000_000, context);
        assert_eq!(parsed.is_season_pack, Some(pack), "{title}");
        if !pack {
            assert_eq!(parsed.episode_count, None, "{title}");
            assert_eq!(
                parsed.per_episode_size_bytes,
                Some(12_000_000_000),
                "{title}"
            );
        }
        let candidate = CandidateInput {
            candidate_id: "item".into(),
            title: title.into(),
            protocol: "http_direct".into(),
            size_bytes: 12_000_000_000,
            availability: CandidateAvailabilityState::InstantCached,
            source_plugin_id: "source".into(),
            parsed: Some(parsed),
        };
        let (accepted, trace) = rank_candidates(
            &[candidate],
            &[],
            &policy,
            &ClientProfile::default(),
            &DeliveryPolicyConfig::default(),
        );
        assert_eq!(accepted.len(), usize::from(pack), "{title}");
        if !pack {
            assert!(
                trace[0].reason.contains("max_episode_size_bytes"),
                "{title}"
            );
        }
    }
}
