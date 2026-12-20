use super::*;
use suyori_domain::media::{Artwork, LocalizedText};

fn sample_placeholder(provider: &str, value: &str) -> CanonicalMedia {
    let primary = ExternalId {
        provider: provider.into(),
        domain: EnumValue::from(to_proto_domain(MediaDomain::Anime)),
        value: value.into(),
        confidence: 1.0,
        ..Default::default()
    };
    build_placeholder_media(
        Uuid::now_v7(),
        MediaDomain::Anime,
        &primary,
        std::slice::from_ref(&primary),
    )
}

#[test]
fn placeholder_detection_identifies_minimal_fallback_only() {
    let placeholder = sample_placeholder("anilist", "154587");
    assert!(is_placeholder_media(&placeholder, "anilist", "154587"));
    assert!(is_placeholder_media(&placeholder, "AniList", "154587"));

    let mut with_title = placeholder.clone();
    with_title.primary_title = "Frieren: Beyond Journey's End".into();
    assert!(!is_placeholder_media(&with_title, "anilist", "154587"));

    let mut with_artwork = placeholder.clone();
    with_artwork.artwork.push(Artwork {
        kind: "poster".into(),
        url: "https://img.example.invalid/poster.jpg".into(),
        width: Some(460),
        height: Some(650),
        language: "en".into(),
        source_plugin_id: "metadata_mock".into(),
    });
    assert!(!is_placeholder_media(&with_artwork, "anilist", "154587"));

    let mut with_synopsis = placeholder;
    with_synopsis.synopses.push(LocalizedText {
        language: "en".into(),
        value: "A journey after the demon king falls.".into(),
    });
    assert!(!is_placeholder_media(&with_synopsis, "anilist", "154587"));
}

#[test]
fn synthesize_regular_episodes_generates_deterministic_numbered_entries() {
    let media_id = Uuid::now_v7();
    let eps_a = synthesize_regular_episodes(media_id, 3, Some(1440));
    let eps_b = synthesize_regular_episodes(media_id, 3, Some(1440));

    assert_eq!(eps_a.len(), 3);
    assert_eq!(eps_a, eps_b);
    for (idx, ep) in eps_a.iter().enumerate() {
        let n = (idx + 1) as u32;
        assert_eq!(ep.canonical_media_id, media_id);
        assert_eq!(ep.kind, EpisodeKind::Regular);
        assert_eq!(ep.season_number, Some(1));
        assert_eq!(ep.episode_number, n);
        assert_eq!(ep.absolute_number, Some(n));
        assert_eq!(ep.runtime_seconds, Some(1440));
    }
}
