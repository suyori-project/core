//! Wire observations for ranking and policy intersections.
use super::*;
use suyori_contracts::suyori::common::v1::DolbyVisionProfile;

pub(super) fn search(peer: &Catalog) -> SearchByIdsResponse {
    let item = |id: &str, title: &str, size: u64| ReleaseCandidate {
        candidate_id: id.into(),
        title: title.into(),
        protocol: ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT.into(),
        size_bytes: size,
        payload_uri: format!("{}/primary.mp4", peer.origin),
        content_identity: Some(id.into()),
        ..Default::default()
    };
    let file = |id: &str, label: &str| {
        item(
            id,
            &format!("Test Pattern E01 1080p HEVC {label}.mp4"),
            2_000_000_000,
        )
    };
    let candidates = match peer.manifest.id.as_str() {
        "alpha" => vec![
            item(
                "pack",
                "[Orbit] Test Pattern S01 Complete v2 [WEB-DL 1080p HEVC 10bit DV P8.1 AAC 2.0] [JPN Audio] [ENG Subs].mp4",
                40_000_000_000,
            ),
            item(
                "single",
                "[Pine] Test Pattern E01 1080p WEB-DL HEVC 10bit DV P8.1 AAC 2.0 ENG Audio FRA Subs.mp4",
                2_000_000_000,
            ),
            item(
                "cour",
                "Test Pattern.Cour.2.E01v3.10bit.mkv",
                40_000_000_000,
            ),
            item("part", "Test Pattern Part 2 - 01v2 [1080p]", 32_000_000_000),
            item("ordinal", "Test Pattern Cour 2 - 01", 32_000_000_000),
            item(
                "range",
                "Test Pattern Cour 2 - 01-12 [1080p]",
                24_000_000_000,
            ),
            file("dv", "AAC DV P5"),
            file("dts", "DTS-HD MA 5.1"),
            file("lossless", "TrueHD 7.1"),
            file("cam", "CAM"),
            file("ts", "Telesync"),
            file("hard", "Hardsub"),
            file("conflict", "AAC SDR"),
            item(
                "alias",
                "[Orbit] Test Pattern Episode 1 WEB-DL 1080p H264 AAC.mp4",
                2_000_000_000,
            ),
            item("tiny", "Test Pattern E01 AAC", 500_000_000),
            item("large", "Test Pattern E01 AAC", 3_000_000_000),
            item("slow", "Test Pattern E01 AAC", 1_600_000_000),
            item("fast", "Test Pattern E01 AAC", 2_400_000_000),
            item("huge", "Test Pattern S01 Complete", 51_000_000_000),
        ],
        "bravo" => vec![
            item("alias", "[Reject] Test Pattern", 2_000_000_000),
            item("conflict", "CAM", 2_000_000_000),
            ReleaseCandidate {
                release_group: Some("Reported".into()),
                subtitle_languages: vec!["SPA".into()],
                audio_languages: vec!["FRA".into()],
                dolby_vision_profile: Some(DolbyVisionProfile::DOLBY_VISION_PROFILE_DV_ONLY.into()),
                bit_depth: Some(10),
                tags: vec!["Multi".into()],
                ..file("reported", "AAC")
            },
        ],
        _ => vec![],
    };
    SearchByIdsResponse {
        candidates,
        ..Default::default()
    }
}

pub(super) fn verify(items: &[ReleaseCandidate]) {
    let find = |id: &str| items.iter().find(|item| item.candidate_id == id);
    let Some(pack) = find("pack") else {
        panic!("missing pack")
    };
    assert_eq!(pack.audio_languages, ["ja"]);
    assert_eq!(pack.subtitle_languages, ["en"]);
    assert_eq!(pack.is_season_pack, Some(true));
    assert_eq!(pack.per_episode_size_bytes, Some(2_000_000_000));
    assert_eq!(pack.bitrate_kbps, Some(8_000));
    assert_eq!(pack.source_tier.as_deref(), Some("web-dl"));
    assert_eq!(pack.bit_depth, Some(10));
    assert_eq!(pack.release_group.as_deref(), Some("Orbit"));
    assert_eq!(pack.revision_tag.as_deref(), Some("v2"));
    assert_eq!(
        pack.dolby_vision_profile,
        Some(DolbyVisionProfile::DOLBY_VISION_PROFILE_DV_HDR10.into())
    );
    assert_eq!(
        pack.hdr_profile,
        Some(HdrProfile::HDR_PROFILE_DOLBY_VISION.into())
    );
    assert!(pack.tags.iter().any(|s| s == "dv_hdr10"));
    assert!(find("huge").is_none());
    for id in ["cour", "part", "ordinal"] {
        let Some(single) = find(id) else {
            panic!("missing single episode")
        };
        assert_eq!(single.is_season_pack, Some(false));
        assert_eq!(single.per_episode_size_bytes, Some(single.size_bytes));
    }
    let Some(range) = find("range") else {
        panic!("missing cour range")
    };
    assert_eq!(range.is_season_pack, Some(true));
    assert_eq!(range.per_episode_size_bytes, Some(2_000_000_000));
    let Some(reported) = find("reported") else {
        panic!("missing typed metadata")
    };
    assert_eq!(reported.audio_languages, ["fr"]);
    assert!(reported.tags.iter().any(|s| s == "dv_only"));
}
