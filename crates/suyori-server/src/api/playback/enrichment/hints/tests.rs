use super::*;

#[test]
fn basenames_are_unambiguous_and_contain_no_transport_state() {
    for (path, name) in [
        ("/srv/Library/Signal.s01e01.webm", "Signal.s01e01.webm"),
        (r"C:\Library\Signal & Friends.mkv", "Signal & Friends.mkv"),
        ("feature.MP4", "feature.MP4"),
    ] {
        assert_eq!(basename(path).as_deref(), Some(name));
    }
    for path in [
        "https://example.org/episode.mkv",
        r"https:\example.org\episode.mkv",
        "//example.org/episode.mkv",
        "file:///srv/release.mp4",
        "episode?query/secret.webm",
        "expired=1/release.mkv",
        "folder%2fepisode.webm",
        "episode\r\nhidden.mkv",
        "header#suffix.mkv",
        ".webm",
        "movie.srt",
        "folder/",
    ] {
        assert!(basename(path).is_none());
    }
    for title in [
        "Authorization: Basic opaque",
        "X-Api-Key: private",
        "Cookie: value",
        "provider/path/file.mkv",
        r"folder\file.mkv",
        "magnet:payload",
        "release.webm?download",
    ] {
        assert!(label(title).is_none());
    }
    assert_eq!(label("A Film: The Return"), Some("A Film: The Return"));
}

#[test]
fn only_a_single_size_consistent_remote_match_can_supply_a_name() {
    let mut observation = CandidateAvailability {
        matched_file_names: vec!["folder/selected.webm".into()],
        matched_file_size_bytes: Some(150),
        ..Default::default()
    };
    let Some(file) = matched_file(&observation) else {
        panic!("selected video missing")
    };
    assert_eq!(file.name, "selected.webm");
    assert_eq!(confirmed_name(&file, 150).as_deref(), Some("selected.webm"));
    assert!(confirmed_name(&file, 120).is_none());
    observation.matched_file_names.push("other.webm".into());
    assert!(matched_file(&observation).is_none());
    observation.matched_file_names.clear();
    assert!(matched_file(&observation).is_none());
}

#[test]
fn only_typed_and_consistent_opensubtitles_hashes_are_eligible() {
    let mut item = StorageItem::default();
    for kind in ["sha256", "info_hash", "hash", "ed2k", "btih", "crc64"] {
        item.hashes.insert(kind.into(), "0123456789ABCDEF".into());
    }
    assert!(hash(&item).is_none());
    for value in [
        "",
        "0123",
        "0000000000000000",
        "123456789ABCDEFQ",
        "0123456789ABCDEF0",
    ] {
        item.hashes.insert("moviehash".into(), value.into());
        assert!(hash(&item).is_none());
    }
    item.hashes
        .insert("moviehash".into(), "0123456789ABCDEF".into());
    assert_eq!(hash(&item).as_deref(), Some("0123456789abcdef"));
    item.hashes
        .insert("OpenSubtitles".into(), "0123456789abcdef".into());
    assert_eq!(hash(&item).as_deref(), Some("0123456789abcdef"));
    item.hashes
        .insert("OpenSubtitles".into(), "fedcba9876543210".into());
    assert!(hash(&item).is_none());
}

#[test]
fn a_provider_must_have_one_mapping_in_the_exact_domain() {
    let anime = MediaDomain::MEDIA_DOMAIN_ANIME;
    let entry = |name: &str, value: &str, domain: MediaDomain| ExternalId {
        provider: name.into(),
        value: value.into(),
        domain: domain.into(),
        source_plugin_id: "source".into(),
        ..Default::default()
    };
    let mut ids = vec![
        entry("anidb", "70", anime),
        entry("tmdb", "90", MediaDomain::MEDIA_DOMAIN_SHOW),
        entry("imdb", "tt92", MediaDomain::MEDIA_DOMAIN_MOVIE),
        entry("imdb", "tt83", MediaDomain::MEDIA_DOMAIN_UNSPECIFIED),
        entry("imdb", "tt44", anime),
        entry("TMDB", "1", anime),
        entry("tmdb", "2", anime),
        entry("tvdb", "private/77", anime),
    ];
    filter_ids(&mut ids, anime.into());
    assert_eq!(ids.len(), 2);
    assert_eq!(ids[0].value, "70");
    assert_eq!(ids[1].value, "tt44");
    assert!(ids.iter().all(|id| id.source_plugin_id.is_empty()));
}
