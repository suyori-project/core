use super::*;

#[test]
fn metadata_merger_respects_per_field_precedence_and_blocks_cross_domain() {
    let now = OffsetDateTime::now_utc();
    let canonical_id = Uuid::now_v7();
    let anidb = MetadataContribution {
        plugin_id: "metadata_anidb".into(),
        domain: MediaDomain::Anime,
        anime_format: Some(AnimeFormat::Tv),
        release_status: ReleaseStatus::Releasing,
        titles: vec![LocalizedText {
            language: "en".into(),
            value: "Frieren (AniDB Title)".into(),
        }],
        synopses: vec![],
        release_year: Some(2023),
        started_at: None,
        ended_at: None,
        backdrop_url: None,
        next_airing_episode: None,
        next_airing_at: Some(now + Duration::days(1)),
        total_episodes: Some(28),
        runtime_seconds: Some(1440),
        genres: vec!["Fantasy".into()],
        tags: vec!["Magic".into()],
        studios: vec!["Madhouse".into()],
        community_score: Some(91.0),
        artwork: vec![],
        is_adult: false,
        external_ids: vec![ExternalId {
            provider: "anidb".into(),
            domain: MediaDomain::Anime,
            value: "17617".into(),
            confidence: 1.0,
            source_plugin_id: "metadata_anidb".into(),
            globally_unique_episode_id: false,
        }],
        relations: vec![],
    };
    let anilist = MetadataContribution {
        plugin_id: "metadata_anilist".into(),
        domain: MediaDomain::Anime,
        anime_format: Some(AnimeFormat::Tv),
        release_status: ReleaseStatus::Releasing,
        titles: vec![LocalizedText {
            language: "en".into(),
            value: "Frieren: Beyond Journey's End".into(),
        }],
        synopses: vec![LocalizedText {
            language: "en".into(),
            value: "After a ten-year quest...".into(),
        }],
        release_year: Some(2023),
        started_at: None,
        ended_at: None,
        backdrop_url: Some("https://example.org/art.png".into()),
        next_airing_episode: Some(5),
        next_airing_at: Some(now + Duration::days(2)),
        total_episodes: Some(28),
        runtime_seconds: Some(1440),
        genres: vec!["Adventure".into(), "Fantasy".into()],
        tags: vec![],
        studios: vec!["Madhouse".into()],
        community_score: Some(93.0),
        artwork: vec![],
        is_adult: false,
        external_ids: vec![ExternalId {
            provider: "anilist".into(),
            domain: MediaDomain::Anime,
            value: "154587".into(),
            confidence: 1.0,
            source_plugin_id: "metadata_anilist".into(),
            globally_unique_episode_id: false,
        }],
        relations: vec![],
    };

    let mut precedence = BTreeMap::new();
    precedence.insert(
        "titles".into(),
        vec!["metadata_anilist".into(), "metadata_anidb".into()],
    );
    precedence.insert(
        "episodes".into(),
        vec!["metadata_anidb".into(), "metadata_anilist".into()],
    );

    let merged = merge_metadata(
        canonical_id,
        MediaDomain::Anime,
        &[anidb.clone(), anilist],
        &precedence,
        None,
        now,
    )
    .expect("merge should succeed");

    assert_eq!(merged.primary_title, "Frieren: Beyond Journey's End");
    assert_eq!(merged.external_ids.len(), 2);
    assert_eq!(merged.total_episodes, Some(28));
    assert_eq!(
        merged.backdrop_url.as_deref(),
        Some("https://example.org/art.png")
    );
    assert_eq!(merged.next_airing_at, Some(now + Duration::days(1)));
    // Never pair a reliable air date with another provider's different slot.
    assert_eq!(merged.next_airing_episode, None);

    // Reject cross-domain mix
    let err = merge_metadata(
        canonical_id,
        MediaDomain::Movie,
        &[anidb],
        &precedence,
        None,
        now,
    );
    assert!(matches!(err, Err(DomainError::DomainViolation(_))));
}
