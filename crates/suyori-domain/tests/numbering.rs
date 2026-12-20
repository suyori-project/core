use suyori_domain::media::numbering::{Coordinate, EpisodeOffset, Numbering, ProviderId};

fn entry(n: u32) -> Coordinate {
    Coordinate {
        season: None,
        number: n,
    }
}

fn season(s: u32, n: u32) -> Coordinate {
    Coordinate {
        season: Some(s),
        number: n,
    }
}

fn example() -> (Numbering, ProviderId) {
    let source = ProviderId::new("AniList", "101");
    let target = ProviderId::new("tvdb", "71");
    let rule = EpisodeOffset {
        plugin_id: "mapping_ids".into(),
        source: source.clone(),
        target: target.clone(),
        target_season: Some(2),
        start: 1,
        end: Some(12),
        offset: 12,
    };
    let reverse = EpisodeOffset {
        source: target.clone(),
        target: source.clone(),
        target_season: None,
        start: 13,
        end: Some(24),
        offset: -12,
        ..rule.clone()
    };
    (
        Numbering {
            anchor: Some(source),
            rules: vec![rule, reverse],
        },
        target,
    )
}

#[test]
fn inclusive_bounds_and_season_aware_reverse() {
    let (numbering, tv) = example();
    for n in 1..=12 {
        let mapped = season(2, n + 12);
        assert_eq!(numbering.from_canonical(&tv, entry(n)), Some(mapped));
        assert_eq!(numbering.to_canonical(&tv, mapped), Some(entry(n)));
        assert_eq!(numbering.to_canonical(&tv, season(1, n + 12)), None);
        assert_eq!(numbering.to_canonical(&tv, entry(n + 12)), None);
    }
    for bad in [entry(0), entry(13), entry(u32::MAX)] {
        assert_eq!(numbering.from_canonical(&tv, bad), None);
    }
    for bad in [season(2, 12), season(2, 25)] {
        assert_eq!(numbering.to_canonical(&tv, bad), None);
    }
    let other = ProviderId::new("tvdb", "710");
    assert_eq!(numbering.from_canonical(&other, entry(5)), Some(entry(5)));
}

#[test]
fn signed_offsets_open_ranges_and_ambiguous_mappings() {
    let (mut numbering, tv) = example();
    numbering.rules.truncate(1);
    let rule = &mut numbering.rules[0];
    rule.target_season = None;
    rule.offset = -2;
    rule.end = None;
    assert_eq!(numbering.from_canonical(&tv, entry(2)), None);
    assert_eq!(numbering.from_canonical(&tv, entry(3)), Some(entry(1)));
    assert_eq!(numbering.to_canonical(&tv, entry(150)), Some(entry(152)));
    let alternative = EpisodeOffset {
        offset: 4,
        ..numbering.rules[0].clone()
    };
    numbering.rules.push(alternative);
    assert_eq!(numbering.from_canonical(&tv, entry(3)), None);
    numbering.rules.remove(0);
    assert_eq!(numbering.from_canonical(&tv, entry(i32::MAX as u32)), None);
    numbering.rules[0].offset = i32::MIN;
    assert_eq!(numbering.to_canonical(&tv, entry(1)), None);
    numbering.rules[0].start = 0;
    assert!(!numbering.rules[0].valid());
}
