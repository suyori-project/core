//! Unit tests for M23 (`core#67`): upgraded `ParsedRelease` parsing, provider-agnostic
//! `Numbering` coordinate derivation, and strict candidate release matching guardrails.
//! Uses exclusively synthetic titles and provider names.

use suyori_domain::media::{
    AnimeFormat, CanonicalEpisode, CanonicalMedia, CanonicalRelation, EpisodeKind, ExternalId,
    LocalizedText, MediaDomain, RelationType, ReleaseStatus,
    numbering::{EpisodeOffset, Numbering, ProviderId},
};
use suyori_domain::playback::{
    MatchTarget, ParsedRelease, derive_playback_coordinates, evaluate_release_match,
    parse_release_title,
};
use time::OffsetDateTime;
use uuid::Uuid;

fn synthetic_media(
    primary_title: &str,
    domain: MediaDomain,
    anime_format: Option<AnimeFormat>,
) -> CanonicalMedia {
    CanonicalMedia {
        canonical_id: Uuid::now_v7(),
        domain,
        anime_format,
        release_status: ReleaseStatus::Finished,
        primary_title: primary_title.into(),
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
        external_ids: vec![ExternalId {
            provider: "catalog_a".into(),
            domain,
            value: "2001".into(),
            confidence: 1.0,
            source_plugin_id: "meta_a".into(),
            globally_unique_episode_id: false,
        }],
        relations: vec![],
        updated_at: OffsetDateTime::now_utc(),
    }
}

fn synthetic_episode(
    media_id: Uuid,
    kind: EpisodeKind,
    season_number: Option<u32>,
    episode_number: u32,
    absolute_number: Option<u32>,
) -> CanonicalEpisode {
    CanonicalEpisode {
        canonical_episode_id: Uuid::now_v7(),
        canonical_media_id: media_id,
        kind,
        season_number,
        episode_number,
        absolute_number,
        titles: vec![],
        external_ids: vec![],
        still_url: None,
        is_filler: None,
        is_recap: None,
        aired_at: None,
        runtime_seconds: Some(1440),
    }
}

fn offset_rule(
    source_val: &str,
    target_provider: &str,
    target_val: &str,
    target_season: Option<u32>,
    start: u32,
    end: Option<u32>,
    offset: i32,
) -> EpisodeOffset {
    EpisodeOffset {
        plugin_id: "mapping_synthetic".into(),
        source: ProviderId::new("catalog_a", source_val),
        target: ProviderId::new(target_provider, target_val),
        target_season,
        start,
        end,
        offset,
    }
}

#[test]
fn parsed_release_extracts_all_season_part_episode_range_auxiliary_and_special_forms() {
    // Standard, ordinal, and CJK single-season forms.
    for (title, expected_season, expected_ep) in [
        ("[Orbit] Starlight Idol S02E08 [1080p]", Some(2), Some(8)),
        ("[Orbit] Starlight Idol 2x08 [1080p]", Some(2), Some(8)),
        (
            "[Orbit] Starlight Idol Season 2 - 08 [1080p]",
            Some(2),
            Some(8),
        ),
        (
            "[Orbit] Starlight Idol Season.02.E08.1080p",
            Some(2),
            Some(8),
        ),
        (
            "[Orbit] Starlight Idol 1st Season - 04 [1080p]",
            Some(1),
            Some(4),
        ),
        (
            "[Orbit] Starlight Idol 2nd Season - 08 [1080p]",
            Some(2),
            Some(8),
        ),
        (
            "[Orbit] Starlight Idol 3rd Season - 11 [1080p]",
            Some(3),
            Some(11),
        ),
        (
            "[Orbit] Starlight Idol 4th Season - 02 [1080p]",
            Some(4),
            Some(2),
        ),
        (
            "[Orbit] Starlight Idol 第2期 - 08 [1080p]",
            Some(2),
            Some(8),
        ),
        (
            "[Orbit] Starlight Idol 第03期 - 05 [1080p]",
            Some(3),
            Some(5),
        ),
        (
            "[Orbit] Starlight Idol 第2季 - 09 [1080p]",
            Some(2),
            Some(9),
        ),
        (
            "[Orbit] Starlight Idol 第２期 - 08 [1080p]",
            Some(2),
            Some(8),
        ),
        ("[Orbit] Starlight Idol S02 08 [1080p]", Some(2), Some(8)),
        ("[Orbit] Starlight Idol Episode 08 [1080p]", None, Some(8)),
        ("[Orbit] Starlight Idol Ep 08v2 [1080p]", None, Some(8)),
        ("[Orbit] Starlight Idol - 08v2 [1080p]", None, Some(8)),
        ("[Orbit] Starlight Idol 08 [1080p HEVC]", None, Some(8)),
    ] {
        let p = parse_release_title(title);
        assert_eq!(p.season, expected_season, "season mismatch for {title}");
        assert_eq!(p.episode, expected_ep, "episode mismatch for {title}");
        assert_eq!(p.is_season_pack, Some(false), "single mismatch for {title}");
        assert!(!p.multi_season, "multi_season mismatch for {title}");
        assert!(!p.is_auxiliary, "auxiliary mismatch for {title}");
        assert!(!p.explicit_special, "special mismatch for {title}");
    }

    // Multi-season packs with explicit inclusive bounds.
    for (title, lo, hi) in [
        ("[Orbit] Starlight Idol S01-S02 [1080p]", Some(1), Some(2)),
        (
            "[Orbit] Starlight Idol S01–S03 [BD 1080p]",
            Some(1),
            Some(3),
        ),
        ("[Orbit] Starlight Idol S1-S3 [1080p]", Some(1), Some(3)),
        (
            "[Orbit] Starlight Idol Seasons 1-2 [1080p]",
            Some(1),
            Some(2),
        ),
        (
            "[Orbit] Starlight Idol Season 1 + 2 [1080p]",
            Some(1),
            Some(2),
        ),
        ("[Orbit] Starlight Idol S01+S02 [1080p]", Some(1), Some(2)),
        ("[Orbit] Starlight Idol Complete Series [1080p]", None, None),
    ] {
        let p = parse_release_title(title);
        assert!(p.multi_season, "expected multi_season for {title}");
        assert_eq!(p.season, lo, "season lower bound for {title}");
        assert_eq!(p.season_end, hi, "season upper bound for {title}");
        assert_eq!(
            p.episode, None,
            "multi-season has no single episode: {title}"
        );
        assert_eq!(p.is_season_pack, Some(true), "pack mismatch for {title}");
    }

    // Episode ranges.
    for (title, expected_range, expected_count) in [
        ("[Orbit] Starlight Idol 01-11 [BD 1080p]", (1, 11), 11),
        ("[Orbit] Starlight Idol 01 ~ 11 [BD 1080p]", (1, 11), 11),
        ("[Orbit] Starlight Idol E01-E12 [1080p]", (1, 12), 12),
        ("[Orbit] Starlight Idol S01E01-S01E11 [1080p]", (1, 11), 11),
        ("[Orbit] Spy Family Part 2 (13-25) [1080p]", (13, 25), 13),
    ] {
        let p = parse_release_title(title);
        assert_eq!(p.episode_range, Some(expected_range), "range for {title}");
        assert_eq!(p.episode_count, Some(expected_count), "count for {title}");
        assert_eq!(
            p.episode, None,
            "range should not set single episode: {title}"
        );
        assert_eq!(p.is_season_pack, Some(true), "pack for {title}");
    }

    // Part / Cour / Pt extraction (single part vs multi-part).
    assert_eq!(
        parse_release_title("[Orbit] Spy Family Part 2 - 01 [1080p]").part,
        Some(2)
    );
    assert_eq!(
        parse_release_title("[Orbit] Spy Family Cour 2 - 01 [1080p]").part,
        Some(2)
    );
    assert_eq!(
        parse_release_title("[Orbit] Spy Family Pt. 3 - 01 [1080p]").part,
        Some(3)
    );
    assert_eq!(
        parse_release_title("[Orbit] Spy Family Part 1 + 2 [1080p]").part,
        None
    );

    // Non-episode numbers must never become episode numbers.
    for pack_title in [
        "[Orbit] Hero 100 S02 [BD 1080p HEVC 10bit FLAC 2.0] [A1B2C3D4]",
        "[Orbit] Starlight Idol (2024) S01 Complete [1920x1080 x265 5.1]",
        "Solar.Drift.2024.2160p.UHD.BluRay.REMUX.HEVC.TrueHD.7.1.mkv",
    ] {
        let p = parse_release_title(pack_title);
        assert_eq!(p.episode, None, "must not invent episode for {pack_title}");
    }

    // Auxiliary detection vs bundled extras on regular packs.
    for aux in [
        "[Orbit] Starlight Idol NCOP 01 [1080p]",
        "[Orbit] Starlight Idol NCED [BD 1080p]",
        "[Orbit] Starlight Idol OST [FLAC]",
        "[Orbit] Starlight Idol Original Soundtrack [FLAC]",
        "[Orbit] Starlight Idol Trailer [1080p]",
        "[Orbit] Starlight Idol Episode 05 Preview [1080p]",
        "[Orbit] Starlight Idol PV 02 [1080p]",
        "[Orbit] Starlight Idol CM 01 [1080p]",
        "[Orbit] Starlight Idol BDMenu [BD 1080p]",
        "[Orbit] Starlight Idol Creditless OP [1080p]",
        "[Orbit] Starlight Idol - 08 Sample [1080p]",
        "[Orbit] Starlight Idol Teaser [1080p]",
    ] {
        assert!(
            parse_release_title(aux).is_auxiliary,
            "expected auxiliary: {aux}"
        );
    }
    for regular_pack_with_bonus in [
        "[Orbit] Starlight Idol S01 (01-11) + OVA [BD 1080p]",
        "[Orbit] Starlight Idol S01 [01-11 + NCOP + NCED + Specials] [BD 1080p]",
        "[Orbit] Starlight Idol Complete Batch + OST + BDMenu [1080p]",
        "[Orbit] Starlight Idol S01-S02 + Specials [1080p]",
    ] {
        let p = parse_release_title(regular_pack_with_bonus);
        assert!(
            !p.is_auxiliary,
            "pack bonus misclassified as auxiliary: {regular_pack_with_bonus}"
        );
        assert!(
            !p.explicit_special,
            "pack bonus misclassified as special-only: {regular_pack_with_bonus}"
        );
    }

    // Explicit special markers.
    for sp in [
        "[Orbit] Starlight Idol S00E01 [1080p]",
        "[Orbit] Starlight Idol Season 0 [1080p]",
        "[Orbit] Starlight Idol OVA 01 [1080p]",
        "[Orbit] Starlight Idol OAD 02 [1080p]",
        "[Orbit] Starlight Idol Special 01 [1080p]",
        "[Orbit] Starlight Idol SP01 [1080p]",
    ] {
        let p = parse_release_title(sp);
        assert!(p.explicit_special, "expected explicit_special: {sp}");
    }
    let s00 = parse_release_title("[Orbit] Starlight Idol S00E01 [1080p]");
    assert_eq!(s00.season, Some(0));
    assert_eq!(s00.episode, Some(1));
    assert!(s00.explicit_special);

    // ParsedRelease::include merges new fields without losing exclusions or season bounds.
    let mut base = parse_release_title("[Orbit] Starlight Idol S01-S02");
    base.include(parse_release_title(
        "[Pine] Starlight Idol [1080p HEVC CAM]",
    ));
    assert_eq!(base.season, Some(1));
    assert_eq!(base.season_end, Some(2));
    assert!(base.multi_season);
    assert!(base.tags.iter().any(|t| t == "cam"));
    assert_eq!(base.group_aliases, vec!["Pine".to_owned()]);
    assert_eq!(base.episode, None);
}

#[test]
fn derive_playback_coordinates_handles_seasons_continuous_offsets_split_cours_and_fallbacks() {
    // 1. Season 2 with both seasonal (S2, off=0) and continuous (S1, off=11) rules.
    let media_s2 = synthetic_media(
        "Starlight Idol Season 2",
        MediaDomain::Anime,
        Some(AnimeFormat::Tv),
    );
    let ep8_stale_abs = synthetic_episode(
        media_s2.canonical_id,
        EpisodeKind::Regular,
        None,
        8,
        Some(8),
    );
    let numbering_s2 = Numbering {
        anchor: Some(ProviderId::new("catalog_a", "2001")),
        rules: vec![
            offset_rule("2001", "guide_a", "900", Some(2), 1, Some(13), 0),
            offset_rule("2001", "guide_b", "900", Some(1), 1, Some(13), 11),
        ],
    };
    let t_s2 = derive_playback_coordinates(&media_s2, Some(&ep8_stale_abs), &numbering_s2);
    assert_eq!(t_s2.expected_season, Some(2));
    assert_eq!(t_s2.episode_number, Some(8));
    assert_eq!(t_s2.shifted_episode, None);
    assert_eq!(t_s2.absolute_number, Some(19));
    assert!(!t_s2.is_special);

    // 2. Season 3 with seasonal (S3, off=0) and continuous (S1, off=24).
    let numbering_s3 = Numbering {
        anchor: Some(ProviderId::new("catalog_a", "2001")),
        rules: vec![
            offset_rule("2001", "guide_a", "900", Some(3), 1, Some(12), 0),
            offset_rule("2001", "guide_b", "900", Some(1), 1, Some(12), 24),
        ],
    };
    let t_s3 = derive_playback_coordinates(&media_s2, Some(&ep8_stale_abs), &numbering_s3);
    assert_eq!(t_s3.expected_season, Some(3));
    assert_eq!(t_s3.absolute_number, Some(32));

    // 3. Season 2 WITHOUT continuous S1 rule must NEVER claim absolute_number == episode_number!
    let numbering_s2_only = Numbering {
        anchor: Some(ProviderId::new("catalog_a", "2001")),
        rules: vec![offset_rule(
            "2001",
            "guide_a",
            "900",
            Some(2),
            1,
            Some(13),
            0,
        )],
    };
    let t_s2_only =
        derive_playback_coordinates(&media_s2, Some(&ep8_stale_abs), &numbering_s2_only);
    assert_eq!(t_s2_only.expected_season, Some(2));
    assert_eq!(t_s2_only.episode_number, Some(8));
    assert_eq!(t_s2_only.absolute_number, None);

    // 4. Season 1 regular episode derives absolute_number == episode_number.
    let media_s1 = synthetic_media("Starlight Idol", MediaDomain::Anime, Some(AnimeFormat::Tv));
    let ep8_s1 = synthetic_episode(media_s1.canonical_id, EpisodeKind::Regular, None, 8, None);
    let numbering_s1 = Numbering {
        anchor: Some(ProviderId::new("catalog_a", "2001")),
        rules: vec![offset_rule(
            "2001",
            "guide_a",
            "900",
            Some(1),
            1,
            Some(11),
            0,
        )],
    };
    let t_s1 = derive_playback_coordinates(&media_s1, Some(&ep8_s1), &numbering_s1);
    assert_eq!(t_s1.expected_season, Some(1));
    assert_eq!(t_s1.absolute_number, Some(8));

    // 5. Split-cour S1 Part 2 (S1, off=12 only).
    let media_p2 = synthetic_media(
        "Spy Family Part 2",
        MediaDomain::Anime,
        Some(AnimeFormat::Tv),
    );
    let ep1_p2 = synthetic_episode(
        media_p2.canonical_id,
        EpisodeKind::Regular,
        None,
        1,
        Some(1),
    );
    let numbering_p2 = Numbering {
        anchor: Some(ProviderId::new("catalog_a", "2001")),
        rules: vec![offset_rule(
            "2001",
            "guide_a",
            "700",
            Some(1),
            1,
            Some(13),
            12,
        )],
    };
    let t_p2 = derive_playback_coordinates(&media_p2, Some(&ep1_p2), &numbering_p2);
    assert_eq!(t_p2.expected_season, Some(1));
    assert_eq!(t_p2.episode_number, Some(1));
    assert_eq!(t_p2.shifted_episode, Some(13));
    assert_eq!(t_p2.absolute_number, Some(13));
    assert_eq!(t_p2.part, Some(2));

    // 6. Split-cour S2 Part 2 (S2, off=12 only).
    let media_s2p2 = synthetic_media(
        "Hero Academy Season 2 Part 2",
        MediaDomain::Anime,
        Some(AnimeFormat::Tv),
    );
    let ep1_s2p2 = synthetic_episode(
        media_s2p2.canonical_id,
        EpisodeKind::Regular,
        None,
        1,
        Some(1),
    );
    let numbering_s2p2 = Numbering {
        anchor: None, // Also exercises anchor == None matching via media.external_ids.
        rules: vec![offset_rule(
            "2001",
            "guide_a",
            "800",
            Some(2),
            1,
            Some(12),
            12,
        )],
    };
    let t_s2p2 = derive_playback_coordinates(&media_s2p2, Some(&ep1_s2p2), &numbering_s2p2);
    assert_eq!(t_s2p2.expected_season, Some(2));
    assert_eq!(t_s2p2.episode_number, Some(1));
    assert_eq!(t_s2p2.shifted_episode, Some(13));
    assert_eq!(t_s2p2.absolute_number, None);
    assert_eq!(t_s2p2.part, Some(2));

    // 7. Fallbacks without numbering rules.
    let empty = Numbering::default();
    let media_title_s2 = synthetic_media(
        "Hero Academy 2nd Season",
        MediaDomain::Anime,
        Some(AnimeFormat::Tv),
    );
    let ep2 = synthetic_episode(
        media_title_s2.canonical_id,
        EpisodeKind::Regular,
        None,
        2,
        Some(2),
    );
    let t_title_s2 = derive_playback_coordinates(&media_title_s2, Some(&ep2), &empty);
    assert_eq!(t_title_s2.expected_season, Some(2));
    assert_eq!(t_title_s2.absolute_number, None);

    let media_cjk_s3 = synthetic_media(
        "星光アイドル 第3期",
        MediaDomain::Anime,
        Some(AnimeFormat::Tv),
    );
    let ep3 = synthetic_episode(
        media_cjk_s3.canonical_id,
        EpisodeKind::Regular,
        None,
        3,
        None,
    );
    assert_eq!(
        derive_playback_coordinates(&media_cjk_s3, Some(&ep3), &empty).expected_season,
        Some(3)
    );

    let mut media_prequel = synthetic_media(
        "Blade Arc: Shadow Chronicles",
        MediaDomain::Anime,
        Some(AnimeFormat::Tv),
    );
    media_prequel.relations.push(CanonicalRelation {
        relation_type: RelationType::Prequel,
        target_id: Uuid::now_v7(),
        source_plugin_id: "meta_a".into(),
    });
    let ep_pre = synthetic_episode(
        media_prequel.canonical_id,
        EpisodeKind::Regular,
        None,
        4,
        Some(4),
    );
    let t_pre = derive_playback_coordinates(&media_prequel, Some(&ep_pre), &empty);
    assert_eq!(t_pre.expected_season, None);
    assert_eq!(t_pre.absolute_number, None);

    let t_s1_default = derive_playback_coordinates(&media_s1, Some(&ep8_s1), &empty);
    assert_eq!(t_s1_default.expected_season, Some(1));
    assert_eq!(t_s1_default.absolute_number, Some(8));

    // 8. Special episode.
    let ep_sp = synthetic_episode(media_s1.canonical_id, EpisodeKind::Special, None, 1, None);
    let t_sp = derive_playback_coordinates(&media_s1, Some(&ep_sp), &numbering_s1);
    assert!(t_sp.is_special);
    assert_eq!(t_sp.expected_season, Some(0));
    assert_eq!(t_sp.absolute_number, None);
}

#[test]
fn evaluate_release_match_enforces_season_episode_part_special_auxiliary_and_title_guardrails() {
    let check = |target: &MatchTarget, title: &str, id_scoped: bool| {
        let parsed: ParsedRelease = parse_release_title(title);
        evaluate_release_match(target, title, &parsed, id_scoped)
    };

    // Target: Starlight Idol Season 2 Ep 8 (abs=19), localized titles.
    let mut media_s2 = synthetic_media(
        "Starlight Idol Season 2",
        MediaDomain::Anime,
        Some(AnimeFormat::Tv),
    );
    media_s2.titles = vec![
        LocalizedText {
            language: "ja-Latn".into(),
            value: "Hikari no Idol 2nd Season".into(),
        },
        LocalizedText {
            language: "ja".into(),
            value: "星光アイドル 第2期".into(),
        },
    ];
    let ep8 = synthetic_episode(
        media_s2.canonical_id,
        EpisodeKind::Regular,
        None,
        8,
        Some(8),
    );
    let numbering_s2 = Numbering {
        anchor: Some(ProviderId::new("catalog_a", "2001")),
        rules: vec![
            offset_rule("2001", "guide_a", "900", Some(2), 1, Some(13), 0),
            offset_rule("2001", "guide_b", "900", Some(1), 1, Some(13), 11),
        ],
    };
    let s2_target = derive_playback_coordinates(&media_s2, Some(&ep8), &numbering_s2);

    // Accepted S2 releases.
    for good in [
        "[Orbit] Starlight Idol S02E08 [1080p HEVC]",
        "[Orbit] Starlight Idol 2nd Season - 08 [1080p]",
        "[Orbit] Hikari no Idol 2nd Season - 08 [1080p]",
        "[Orbit] 星光アイドル 第2期 - 08 [1080p]",
        "[Orbit] Starlight Idol S01E19 [1080p]",
        "[Orbit] Starlight Idol - 19 [1080p]",
        "[Orbit] Starlight Idol [01-24] [BD 1080p]",
        "[Orbit] Starlight Idol S01-S02 Complete [BD 1080p]",
        "[Orbit] Starlight Idol S02 (01-13) + OVA + NCOP [BD 1080p]",
    ] {
        assert!(
            check(&s2_target, good, false).is_ok(),
            "should accept {good}"
        );
    }

    // Rejected S2 releases (unscoped).
    for (bad, expected_substr) in [
        ("[Orbit] Starlight Idol S01E08 [1080p]", "season 1"),
        ("[Orbit] Starlight Idol S03E08 [1080p]", "season 3"),
        (
            "[Orbit] Starlight Idol S03-S04 Complete [1080p]",
            "excludes expected season 2",
        ),
        ("[Orbit] Starlight Idol - 08 [1080p]", "omits season 2"),
        ("[Orbit] Starlight Idol S02E09 [1080p]", "episode 9"),
        ("[Orbit] Starlight Idol S02E19 [1080p]", "episode 19"),
        ("[Orbit] Starlight Idol S02 [01-06] [1080p]", "range 1-6"),
        ("[Orbit] Starlight Idol S02 NCOP [1080p]", "auxiliary"),
        ("[Orbit] Starlight Idol S02 OVA 01 [1080p]", "special/OVA"),
        ("[Orbit] Starlight Idol S00E08 [1080p]", "special/OVA"),
        (
            "[Orbit] Completely Different Show S02E08 [1080p]",
            "does not match target media",
        ),
        (
            "[Starlight Idol] Unrelated Show S02E08 [1080p]",
            "does not match target media",
        ),
    ] {
        let err = check(&s2_target, bad, false).expect_err(&format!("should reject {bad}"));
        assert!(
            err.contains(expected_substr),
            "rejection for `{bad}` was `{err}`, expected substring `{expected_substr}`"
        );
    }

    // ID-scoped indexer permits seasonless S2 release and skips title check,
    // while still rejecting explicit wrong-season/wrong-episode/auxiliary/special.
    assert!(check(&s2_target, "[Orbit] Starlight Idol - 08 [1080p]", true).is_ok());
    assert!(check(&s2_target, "[Orbit] Starlight Idol S01E08 [1080p]", true).is_err());
    assert!(check(&s2_target, "[Orbit] Starlight Idol - 09 [1080p]", true).is_err());
    assert!(check(&s2_target, "[Orbit] Starlight Idol NCED [1080p]", true).is_err());

    // Distinctive sequel subtitle allows unscoped seasonless S2 release, while bare base title rejects.
    let media_arc = synthetic_media(
        "Blade Arc: Shadow Chronicles",
        MediaDomain::Anime,
        Some(AnimeFormat::Tv),
    );
    let ep4 = synthetic_episode(media_arc.canonical_id, EpisodeKind::Regular, None, 4, None);
    let numbering_arc = Numbering {
        anchor: Some(ProviderId::new("catalog_a", "2001")),
        rules: vec![offset_rule(
            "2001",
            "guide_a",
            "500",
            Some(2),
            1,
            Some(12),
            0,
        )],
    };
    let arc_target = derive_playback_coordinates(&media_arc, Some(&ep4), &numbering_arc);
    assert!(
        check(
            &arc_target,
            "[Orbit] Blade Arc Shadow Chronicles - 04 [1080p]",
            false
        )
        .is_ok()
    );
    assert!(check(&arc_target, "[Orbit] Blade Arc - 04 [1080p]", false).is_err());

    // Split-cour Part 2 protection: rejects Part 1 S01E01 and Part 1 - 01, accepts S01E13 and Part 2 - 01.
    let media_p2 = synthetic_media(
        "Spy Family Part 2",
        MediaDomain::Anime,
        Some(AnimeFormat::Tv),
    );
    let ep1_p2 = synthetic_episode(media_p2.canonical_id, EpisodeKind::Regular, None, 1, None);
    let numbering_p2 = Numbering {
        anchor: Some(ProviderId::new("catalog_a", "2001")),
        rules: vec![offset_rule(
            "2001",
            "guide_a",
            "700",
            Some(1),
            1,
            Some(13),
            12,
        )],
    };
    let p2_target = derive_playback_coordinates(&media_p2, Some(&ep1_p2), &numbering_p2);
    assert!(check(&p2_target, "[Orbit] Spy Family S01E13 [1080p]", false).is_ok());
    assert!(check(&p2_target, "[Orbit] Spy Family Part 2 - 01 [1080p]", false).is_ok());
    assert!(check(&p2_target, "[Orbit] Spy Family S01 [13-25] [1080p]", false).is_ok());
    assert!(check(&p2_target, "[Orbit] Spy Family S01E01 [1080p]", false).is_err());
    assert!(check(&p2_target, "[Orbit] Spy Family Part 1 - 01 [1080p]", false).is_err());
    assert!(check(&p2_target, "[Orbit] Spy Family S01 [01-12] [1080p]", false).is_err());

    // Parenthetical disambiguation suffix on canonical title (e.g. "(US)" or "(Region)")
    // must still match standard releases that omit the parenthetical qualifier.
    let media_paren = synthetic_media("Harbor Signal (US)", MediaDomain::Show, None);
    let ep1_show = synthetic_episode(
        media_paren.canonical_id,
        EpisodeKind::Regular,
        Some(1),
        1,
        None,
    );
    let paren_target =
        derive_playback_coordinates(&media_paren, Some(&ep1_show), &Numbering::default());
    assert!(check(&paren_target, "Harbor Signal S01E01 VP9 Opus.webm", false).is_ok());
    assert!(
        check(
            &paren_target,
            "Unrelated Signal S01E01 VP9 Opus.webm",
            false
        )
        .is_err()
    );

    // Special target rejects regular S01E01, accepts S00E01, OVA 01, and multi-season pack.
    let ep_sp = synthetic_episode(media_s2.canonical_id, EpisodeKind::Special, None, 1, None);
    let sp_target = derive_playback_coordinates(&media_s2, Some(&ep_sp), &Numbering::default());
    assert!(check(&sp_target, "[Orbit] Starlight Idol S00E01 [1080p]", false).is_ok());
    assert!(check(&sp_target, "[Orbit] Starlight Idol OVA 01 [1080p]", false).is_ok());
    assert!(
        check(
            &sp_target,
            "[Orbit] Starlight Idol S01-S02 + Specials [1080p]",
            false
        )
        .is_ok()
    );
    assert!(check(&sp_target, "[Orbit] Starlight Idol S01E01 [1080p]", false).is_err());
}
