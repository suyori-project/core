use super::*;

#[test]
fn playback_guardrails_and_delivery_negotiation_cascade_transparently() {
    let parsed =
        parse_release_title("[Judas] Frieren - 01 [1080p][HEVC x265 10bit][Dual-Audio][FLAC].mkv");
    assert_eq!(parsed.release_group.as_deref(), Some("Judas"));
    assert_eq!(parsed.height, Some(1080));
    assert_eq!(parsed.video_codec.as_deref(), Some("hevc"));
    assert_eq!(parsed.audio_codec.as_deref(), Some("flac"));
    assert_eq!(parsed.container.as_deref(), Some("mkv"));
    assert!(parsed.is_10bit);
    assert!(parsed.is_dual_audio);

    let profile = RankingProfileConfig {
        cached_only: true,
        max_size_bytes: Some(5_000_000_000),
        allowed_protocols: vec!["http_direct".into(), "storage_path".into()],
        rule_packs: vec![],
        signal_weights: BTreeMap::from([("preferred_release".into(), 500)]),
        ..Default::default()
    };
    let delivery = DeliveryPolicyConfig {
        prefer_direct_redirect: true,
        allow_lossless_remux: true,
        allow_audio_transcode: true,
        allow_video_transcode: false,
        preserve_ass_subtitles: true,
        preserve_embedded_fonts: true,
        preserve_chapters: true,
        preserve_hdr_metadata: true,
        preferred_hw_accel: vec!["vaapi".into()],
        max_concurrent_transforms: 2,
    };
    let browser_client = ClientProfile {
        direct_containers: vec!["mp4".into(), "webm".into()],
        video_codecs: vec!["h264".into(), "hevc".into()],
        audio_codecs: vec!["aac".into(), "opus".into()],
        subtitle_formats: vec!["ass".into(), "webvtt".into()],
        hdr_profiles: vec!["sdr".into()],
        max_height: 1080,
        supports_direct_redirect: true,
    };

    let candidates = vec![
        CandidateInput {
            parsed: None,
            candidate_id: "uncached_1".into(),
            title: "[Group] Show - 01 [1080p][H264][AAC].mp4".into(),
            protocol: "http_direct".into(),
            size_bytes: 1_000_000,
            availability: CandidateAvailabilityState::UncachedDownloadRequired,
            source_plugin_id: "source_http".into(),
        },
        CandidateInput {
            parsed: None,
            candidate_id: "cached_1".into(),
            title: "[Group] Show - 01 [1080p][HEVC][FLAC].mkv".into(),
            protocol: "http_direct".into(),
            size_bytes: 1_500_000,
            availability: CandidateAvailabilityState::InstantCached,
            source_plugin_id: "source_http".into(),
        },
    ];
    let signals = vec![IntelSignal {
        pack_id: None,
        candidate_id: "cached_1".into(),
        signal_key: "preferred_release".into(),
        score_delta_hint: 100,
        badges: vec!["Verified".into()],
    }];

    let (ranked, decisions) =
        rank_candidates(&candidates, &signals, &profile, &browser_client, &delivery);
    assert_eq!(ranked.len(), 1);
    assert_eq!(ranked[0].candidate.candidate_id, "cached_1");
    assert!(ranked[0].badges.contains(&"Verified".to_string()));

    // Negotiate audio-only transcode when browser supports HEVC video but not MKV/FLAC.
    let worker = TransformWorkerSnapshot {
        plugin_id: "worker_ffmpeg".into(),
        supported_modes: vec![
            DeliveryMode::LosslessRemux,
            DeliveryMode::AudioTranscode,
            DeliveryMode::VideoTranscode,
        ],
        hardware_accel: vec!["vaapi".into()],
        preserves_ass_subtitles: true,
        preserves_embedded_fonts: true,
        preserves_chapters: true,
        preserves_hdr_metadata: true,
        max_concurrent_sessions: 4,
        active_sessions: 0,
    };
    let stream = StreamSpec {
        source_plugin_id: "source_http".into(),
        container: "mkv".into(),
        video_codec: "hevc".into(),
        audio_codec: "flac".into(),
        hdr_profile: "sdr".into(),
        height: 1080,
        supports_direct_redirect: true,
    };
    let trace = negotiate_delivery(
        &stream,
        &browser_client,
        &delivery,
        Some(&worker),
        decisions,
        OffsetDateTime::now_utc(),
    )
    .expect("audio transcode fallback succeeds");
    assert_eq!(trace.selected_mode, DeliveryMode::AudioTranscode);
    assert_eq!(trace.transform_worker_plugin_id, "worker_ffmpeg");
}
