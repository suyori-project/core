use super::failover::record_negotiation_failure;
use super::*;
use crate::api::playback::discovery::build_indexer_canonical_ref;
use crate::ops::to_proto_domain;
use suyori_contracts::buffa::EnumValue;
use suyori_contracts::suyori::common::v1::ExternalId;
use suyori_domain::media::CanonicalMedia;
use suyori_domain::media::{AnimeFormat, MediaDomain, ReleaseStatus};
use suyori_domain::playback::CandidateInput;
use suyori_domain::playback::{
    CandidateAvailabilityState, ClientProfile, RankedCandidate, StreamSpec,
};

fn sample_media(primary_title: &str) -> CanonicalMedia {
    CanonicalMedia {
        canonical_id: Uuid::now_v7(),
        domain: MediaDomain::Anime,
        anime_format: Some(AnimeFormat::Tv),
        release_status: ReleaseStatus::Finished,
        primary_title: primary_title.into(),
        titles: vec![],
        synopses: vec![],
        release_year: Some(2023),
        started_at: None,
        ended_at: None,
        backdrop_url: None,
        next_airing_episode: None,
        next_airing_at: None,
        total_episodes: Some(28),
        runtime_seconds: Some(1440),
        genres: vec![],
        tags: vec![],
        studios: vec![],
        community_score: None,
        artwork: vec![],
        is_adult: false,
        franchise_root_id: None,
        external_ids: vec![],
        relations: vec![],
        updated_at: OffsetDateTime::now_utc(),
    }
}

#[test]
fn indexer_ref_appends_primary_title_hint_when_missing() {
    let media = sample_media("Frieren: Beyond Journey's End");
    let existing = vec![ExternalId {
        provider: "anilist".into(),
        domain: EnumValue::from(to_proto_domain(MediaDomain::Anime)),
        value: "154587".into(),
        confidence: 1.0,
        ..Default::default()
    }];

    let cref = build_indexer_canonical_ref(&media, &existing);
    assert_eq!(cref.external_ids.len(), 2);
    let title_hint = cref
        .external_ids
        .iter()
        .find(|e| e.provider == "title")
        .expect("title external ID hint should be appended");
    assert_eq!(title_hint.value, "Frieren: Beyond Journey's End");
    assert_eq!(
        title_hint.domain,
        EnumValue::from(to_proto_domain(MediaDomain::Anime))
    );
    assert_eq!(title_hint.confidence, 1.0);
    assert!(media.external_ids.is_empty());
}

#[test]
fn indexer_ref_does_not_duplicate_existing_title_hint() {
    let media = sample_media("Frieren: Beyond Journey's End");
    let existing = vec![ExternalId {
        provider: "title".into(),
        domain: EnumValue::from(to_proto_domain(MediaDomain::Anime)),
        value: "Existing Title".into(),
        confidence: 0.9,
        ..Default::default()
    }];

    let cref = build_indexer_canonical_ref(&media, &existing);
    assert_eq!(cref.external_ids.len(), 1);
    assert_eq!(cref.external_ids[0].value, "Existing Title");
}

#[test]
fn indexer_ref_skips_blank_primary_title() {
    let media = sample_media("   ");
    let cref = build_indexer_canonical_ref(&media, &[]);
    assert!(cref.external_ids.is_empty());
}

#[test]
fn indexer_ref_appends_romaji_and_english_localized_title_hints() {
    let mut media = sample_media("Starlight Idol");
    media.titles = vec![
        suyori_domain::media::LocalizedText {
            language: "ja-Latn".into(),
            value: "Hikari no Idol".into(),
        },
        suyori_domain::media::LocalizedText {
            language: "en".into(),
            value: "Starlight Idol Official".into(),
        },
        suyori_domain::media::LocalizedText {
            language: "ja".into(),
            value: "星光アイドル".into(),
        },
    ];
    let existing = vec![ExternalId {
        provider: "catalog_a".into(),
        domain: EnumValue::from(to_proto_domain(MediaDomain::Anime)),
        value: "1001".into(),
        confidence: 1.0,
        ..Default::default()
    }];

    let cref = build_indexer_canonical_ref(&media, &existing);
    let hint = |provider: &str| {
        cref.external_ids
            .iter()
            .find(|e| e.provider == provider)
            .map(|e| e.value.as_str())
    };
    assert_eq!(hint("catalog_a"), Some("1001"));
    assert_eq!(hint("title"), Some("Starlight Idol"));
    assert_eq!(hint("romaji"), Some("Hikari no Idol"));
    assert_eq!(hint("english"), Some("Starlight Idol Official"));
    assert_eq!(cref.external_ids.len(), 4);
}

fn sample_ranked(id: &str, score: i32, mode: DeliveryMode) -> RankedCandidate {
    RankedCandidate {
        candidate: CandidateInput {
            parsed: None,
            candidate_id: id.into(),
            title: id.into(),
            protocol: "http_direct".into(),
            size_bytes: 1_000_000,
            availability: CandidateAvailabilityState::InstantCached,
            source_plugin_id: "source_mock".into(),
        },
        parsed: Default::default(),
        total_score: score,
        badges: Vec::new(),
        predicted_mode: mode,
    }
}

#[test]
fn select_candidate_prefers_direct_playable_when_no_transform_worker() {
    let ranked = vec![
        sample_ranked("mkv_remux", 550, DeliveryMode::LosslessRemux),
        sample_ranked("mp4_direct", 480, DeliveryMode::DirectStream),
        sample_ranked("mp4_redirect", 460, DeliveryMode::DirectRedirect),
    ];

    assert_eq!(select_candidate_index(&ranked, None, false), 1);
    assert_eq!(select_candidate_index(&ranked, Some(""), false), 1);
    assert_eq!(select_candidate_index(&ranked, Some("   "), false), 1);
    assert_eq!(select_candidate_index(&ranked, Some("mkv_remux"), false), 0);
    assert_eq!(select_candidate_index(&ranked, None, true), 0);
}

#[test]
fn select_candidate_falls_back_to_top_ranked_when_no_direct_playable_exists() {
    let ranked = vec![
        sample_ranked("mkv_remux", 550, DeliveryMode::LosslessRemux),
        sample_ranked("hevc_transcode", 400, DeliveryMode::VideoTranscode),
    ];

    assert_eq!(select_candidate_index(&ranked, None, false), 0);
}

#[test]
fn negotiation_failure_trace_preserves_prior_decisions_and_mismatch_without_urls() {
    let spec = StreamSpec {
        source_plugin_id: "source_mock".into(),
        container: "mkv".into(),
        video_codec: "h264".into(),
        audio_codec: "aac".into(),
        hdr_profile: "sdr".into(),
        height: 1080,
        bit_depth: None,
        audio_channels: None,
        supports_direct_redirect: false,
    };
    let client = ClientProfile {
        direct_containers: vec!["mp4".into()],
        video_codecs: vec!["h264".into()],
        audio_codecs: vec!["aac".into()],
        subtitle_formats: vec!["vtt".into()],
        hdr_profiles: vec!["sdr".into()],
        max_height: 1080,
        max_bit_depth: 0,
        max_h264_bit_depth: 0,
        max_audio_channels: 0,
        supports_direct_redirect: true,
        ..Default::default()
    };
    let mut decisions = vec![FallbackDecisionRecord {
        step: "ranking".into(),
        candidate_id: "cand-1".into(),
        outcome: "accepted".into(),
        reason: "scored 440 (predicted LosslessRemux)".into(),
    }];

    record_negotiation_failure(
        &spec,
        &client,
        &mut decisions,
        "stream requires remux/transcode but no playback_transform worker is configured",
    );

    assert_eq!(decisions[1].candidate_id, "source_mock");
    assert_eq!(decisions.len(), 3);
    assert_eq!(decisions[0].step, "ranking");
    assert_eq!(decisions[1].step, "direct_play");
    assert!(decisions[1].reason.contains("container_ok=false"));
    assert!(decisions[1].reason.contains("video_ok=true"));
    assert_eq!(decisions[2].step, "negotiation");
    assert_eq!(decisions[2].outcome, "rejected");
    assert!(decisions[2].reason.contains("no playback_transform worker"));
}

#[test]
fn season_sizing_ignores_other_seasons_and_nonregular_episodes() {
    use suyori_domain::media::{CanonicalEpisode, EpisodeKind};
    use suyori_domain::playback::EpisodeContext;
    let mut media = sample_media("Example");
    media.domain = MediaDomain::Show;
    media.anime_format = None;
    let episode = |season, number, kind| CanonicalEpisode {
        canonical_episode_id: Uuid::now_v7(),
        canonical_media_id: media.canonical_id,
        kind,
        season_number: Some(season),
        episode_number: number,
        absolute_number: None,
        titles: vec![],
        still_url: None,
        is_filler: None,
        is_recap: None,
        external_ids: Vec::new(),
        aired_at: None,
        runtime_seconds: Some(3_600),
    };
    let episodes = [
        episode(2, 1, EpisodeKind::Regular),
        episode(2, 2, EpisodeKind::Regular),
        episode(2, 3, EpisodeKind::Special),
        episode(1, 1, EpisodeKind::Regular),
    ];
    let context = EpisodeContext::new(&media, Some(&episodes[0]), &episodes);
    assert_eq!(context.season, Some(2));
    assert_eq!(context.regular_count, Some(2));
    assert_eq!(context.runtime_seconds, Some(3_600));
    let gapped = EpisodeContext::new(&media, Some(&episodes[1]), &episodes[1..]);
    assert_eq!(gapped.regular_count, None);
}

#[test]
fn allow_video_transcode_for_attempt_preserves_tier5_alternatives_and_rank_order() {
    let ranked = vec![
        sample_ranked("cand-0", 500, DeliveryMode::LosslessRemux),
        sample_ranked("cand-1", 450, DeliveryMode::LosslessRemux),
        sample_ranked("cand-2", 400, DeliveryMode::VideoTranscode),
    ];
    let order = candidate_order(&ranked, 0, false);
    assert_eq!(order, vec![0, 1, 2]);

    // Position 0 defers when candidate 1 might avoid video transcoding and budget remains.
    assert!(!allow_video_transcode_for_attempt(
        &order,
        0,
        &ranked,
        false,
        0,
        3,
        &[]
    ));
    // Explicit user preference always permits video transcode on position 0.
    assert!(allow_video_transcode_for_attempt(
        &order,
        0,
        &ranked,
        true,
        0,
        3,
        &[]
    ));
    // Position 1 defers when higher-ranked candidate 0 is already deferred and Tier-6 budget remains.
    assert!(!allow_video_transcode_for_attempt(
        &order,
        1,
        &ranked,
        false,
        1,
        3,
        &[0]
    ));
    // On the final attempt allowed by max_failover_attempts, never waste the slot on deferral.
    assert!(allow_video_transcode_for_attempt(
        &order,
        1,
        &ranked,
        false,
        1,
        2,
        &[0]
    ));
    // Position 1 allows video transcode when no later higher-fidelity or higher-ranked deferred exists.
    assert!(allow_video_transcode_for_attempt(
        &order,
        1,
        &ranked,
        false,
        1,
        3,
        &[]
    ));

    // When a higher-ranked candidate was predicted VideoTranscode (placed after non-VideoTranscode),
    // it runs immediately without being blocked by lower-ranked deferred candidates.
    let reordered_ranked = vec![
        sample_ranked("cand-top-vt", 600, DeliveryMode::VideoTranscode),
        sample_ranked("cand-mid-remux", 500, DeliveryMode::LosslessRemux),
        sample_ranked("cand-low-direct", 400, DeliveryMode::DirectStream),
    ];
    let reordered = candidate_order(&reordered_ranked, 1, false);
    assert_eq!(reordered, vec![1, 2, 0]);
    assert!(allow_video_transcode_for_attempt(
        &reordered,
        2,
        &reordered_ranked,
        false,
        2,
        4,
        &[1]
    ));
}
