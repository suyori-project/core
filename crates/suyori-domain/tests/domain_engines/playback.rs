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
        ..Default::default()
    };
    let browser_client = ClientProfile {
        direct_containers: vec!["mp4".into(), "webm".into()],
        video_codecs: vec!["h264".into(), "hevc".into()],
        audio_codecs: vec!["aac".into(), "opus".into()],
        subtitle_formats: vec!["ass".into(), "webvtt".into()],
        hdr_profiles: vec!["sdr".into()],
        max_height: 1080,
        max_bit_depth: 0,
        max_h264_bit_depth: 0,
        max_audio_channels: 0,
        supports_direct_redirect: true,
        ..Default::default()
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
        bit_depth: None,
        audio_channels: None,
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

#[test]
fn measured_limits_constrain_copy_modes_and_preserve_language_preferences() {
    let device = ClientProfile {
        direct_containers: vec!["mp4".into()],
        video_codecs: vec!["hevc".into(), "h264".into()],
        audio_codecs: vec!["aac".into()],
        hdr_profiles: vec!["sdr".into()],
        max_bit_depth: 10,
        max_h264_bit_depth: 8,
        max_audio_channels: 2,
        ..Default::default()
    };
    let policy = RankingProfileConfig {
        preferred_audio_languages: vec!["ja".into()],
        preferred_subtitle_languages: vec!["en".into()],
        ..Default::default()
    };
    let delivery = DeliveryPolicyConfig {
        prefer_direct_redirect: false,
        ..Default::default()
    };
    let score = |codec: &str, channels: u32, preferred: bool| {
        let mut parsed = parse_release_title("Example.E01.1080p.10bit.AAC.mp4");
        parsed.video_codec = Some(codec.to_string());
        parsed.audio_channels = Some(channels);
        if preferred {
            parsed.audio_languages = vec!["jpn".into()];
            parsed.subtitle_languages = vec!["eng".into()];
        }
        let candidate = CandidateInput {
            candidate_id: "pick".into(),
            title: "Example".into(),
            parsed: Some(parsed),
            protocol: "storage_path".into(),
            availability: CandidateAvailabilityState::InstantCached,
            source_plugin_id: "storage".into(),
            size_bytes: 1024,
        };
        let (ranked, _) = rank_candidates(&[candidate], &[], &policy, &device, &delivery);
        assert_eq!(ranked.len(), 1);
        (ranked[0].predicted_mode, ranked[0].total_score)
    };
    let measured = score("hevc", 2, true);
    assert_eq!(measured.0, DeliveryMode::DirectStream);
    assert_eq!(measured.1 - score("hevc", 2, false).1, 80);
    assert_eq!(score("hevc", 6, true).0, DeliveryMode::AudioTranscode);
    assert_eq!(score("h264", 2, true).0, DeliveryMode::VideoTranscode);
    assert_eq!(score("h264", 6, true).0, DeliveryMode::VideoTranscode);
}

#[test]
fn six_tier_webgpu_supplemental_and_video_transcode_deferral() {
    let policy = DeliveryPolicyConfig {
        allow_lossless_remux: true,
        allow_audio_transcode: true,
        allow_video_transcode: true,
        preferred_hw_accel: vec!["none".into()],
        ..Default::default()
    };
    let webgpu_client = ClientProfile {
        direct_containers: vec!["mkv".into(), "mp4".into()],
        video_codecs: vec!["h264".into()],
        audio_codecs: vec!["aac".into()],
        hdr_profiles: vec!["sdr".into()],
        max_height: 2160,
        supports_webgpu: true,
        supplemental_video_codecs: vec!["hevc".into()],
        supplemental_audio_codecs: vec!["flac".into()],
        supports_tone_mapping: true,
        ..Default::default()
    };
    // Tier 1: Native codec + WebGPU -> DirectStream (never DirectRedirect).
    let native_stream = StreamSpec {
        source_plugin_id: "source_a".into(),
        container: "mp4".into(),
        video_codec: "h264".into(),
        audio_codec: "aac".into(),
        hdr_profile: "hdr10".into(),
        height: 1080,
        bit_depth: Some(8),
        audio_channels: Some(2),
        supports_direct_redirect: true,
    };
    let tier1 = negotiate_delivery(
        &native_stream,
        &webgpu_client,
        &policy,
        None,
        vec![],
        OffsetDateTime::now_utc(),
    )
    .expect("WebGPU + tone-mapping should direct stream via relay");
    assert_eq!(tier1.selected_mode, DeliveryMode::DirectStream);
    assert!(
        tier1
            .decisions
            .iter()
            .any(|d| d.step == "direct_play" && d.outcome == "selected")
    );

    // Tier 2: Supplemental WASM/WGSL decoders handle HEVC + FLAC MKV via relay without worker.
    let supplemental_stream = StreamSpec {
        source_plugin_id: "source_a".into(),
        container: "mkv".into(),
        video_codec: "hevc".into(),
        audio_codec: "flac".into(),
        hdr_profile: "hdr10".into(),
        height: 1080,
        bit_depth: Some(10),
        audio_channels: Some(6),
        supports_direct_redirect: false,
    };
    let tier2 = negotiate_delivery(
        &supplemental_stream,
        &webgpu_client,
        &policy,
        None,
        vec![],
        OffsetDateTime::now_utc(),
    )
    .expect("supplemental decoders should direct stream via relay");
    assert_eq!(tier2.selected_mode, DeliveryMode::DirectStream);
    assert!(
        tier2
            .decisions
            .iter()
            .any(|d| d.step == "client_supplemental_decode" && d.outcome == "selected")
    );

    // Tier 5 before Tier 6: defer video transcode when caller passes allow_video_transcode_this_pass=false.
    let worker = TransformWorkerSnapshot {
        plugin_id: "worker_ffmpeg".into(),
        supported_modes: vec![
            DeliveryMode::LosslessRemux,
            DeliveryMode::AudioTranscode,
            DeliveryMode::VideoTranscode,
        ],
        hardware_accel: vec!["none".into()],
        preserves_ass_subtitles: true,
        preserves_embedded_fonts: true,
        preserves_chapters: true,
        preserves_hdr_metadata: true,
        max_concurrent_sessions: 2,
        active_sessions: 0,
    };
    let incompatible_stream = StreamSpec {
        source_plugin_id: "source_a".into(),
        container: "mkv".into(),
        video_codec: "vp9".into(),
        audio_codec: "opus".into(),
        hdr_profile: "sdr".into(),
        height: 1080,
        bit_depth: Some(8),
        audio_channels: Some(2),
        supports_direct_redirect: false,
    };
    let deferred = suyori_domain::playback::negotiate_delivery_with_options(
        &incompatible_stream,
        &webgpu_client,
        &policy,
        Some(&worker),
        vec![],
        OffsetDateTime::now_utc(),
        false,
    );
    assert!(deferred.is_err());

    let tier6 = suyori_domain::playback::negotiate_delivery_with_options(
        &incompatible_stream,
        &webgpu_client,
        &policy,
        Some(&worker),
        vec![],
        OffsetDateTime::now_utc(),
        true,
    )
    .expect("last-resort video transcode succeeds when alternatives exhausted");
    assert_eq!(tier6.selected_mode, DeliveryMode::VideoTranscode);
}

#[test]
fn delivery_policy_rejection_reports_exact_incompatibility() {
    let base_client = ClientProfile {
        direct_containers: vec!["mp4".into()],
        video_codecs: vec!["h264".into()],
        audio_codecs: vec!["aac".into()],
        hdr_profiles: vec!["sdr".into()],
        max_height: 1080,
        max_bit_depth: 0,
        max_h264_bit_depth: 8,
        max_audio_channels: 2,
        ..Default::default()
    };
    let no_video = DeliveryPolicyConfig {
        allow_lossless_remux: true,
        allow_audio_transcode: true,
        allow_video_transcode: false,
        ..Default::default()
    };
    let direct_only = DeliveryPolicyConfig {
        allow_lossless_remux: false,
        allow_audio_transcode: false,
        allow_video_transcode: false,
        ..Default::default()
    };
    let allow_video = DeliveryPolicyConfig {
        allow_lossless_remux: true,
        allow_audio_transcode: true,
        allow_video_transcode: true,
        ..Default::default()
    };
    let base_stream = StreamSpec {
        source_plugin_id: "src".into(),
        container: "mp4".into(),
        video_codec: "h264".into(),
        audio_codec: "aac".into(),
        hdr_profile: "sdr".into(),
        height: 1080,
        bit_depth: Some(8),
        audio_channels: Some(2),
        supports_direct_redirect: false,
    };

    // Compatible direct stream passes.
    assert!(delivery_policy_rejection(&base_stream, &base_client, &direct_only).is_none());

    // 10-bit H.264 on 8-bit html5-video client with allow_video_transcode=false short-circuits.
    let mut ten_bit_h264 = base_stream.clone();
    ten_bit_h264.bit_depth = Some(10);
    let reason = delivery_policy_rejection(&ten_bit_h264, &base_client, &no_video)
        .expect("10-bit h264 must reject");
    assert!(reason.contains("video bit depth 10 exceeds client h264 limit 8"));
    assert!(reason.contains("allow_video_transcode=false"));
    assert!(delivery_policy_rejection(&ten_bit_h264, &base_client, &allow_video).is_none());

    // Generic max_bit_depth limit for non-H.264 codec.
    let mut hevc_client = base_client.clone();
    hevc_client.video_codecs.push("hevc".into());
    hevc_client.max_bit_depth = 8;
    let mut ten_bit_hevc = base_stream.clone();
    ten_bit_hevc.video_codec = "hevc".into();
    ten_bit_hevc.bit_depth = Some(10);
    let reason = delivery_policy_rejection(&ten_bit_hevc, &hevc_client, &no_video)
        .expect("10-bit hevc must reject");
    assert!(reason.contains("video bit depth 10 exceeds client limit 8"));

    // Unsupported HDR + codec + height report all incompatibilities.
    let mut incompatible_video = base_stream.clone();
    incompatible_video.video_codec = "av1".into();
    incompatible_video.hdr_profile = "hdr10".into();
    incompatible_video.height = 2160;
    let reason = delivery_policy_rejection(&incompatible_video, &base_client, &no_video)
        .expect("incompatible video must reject");
    assert!(reason.contains("video codec av1 unsupported"));
    assert!(reason.contains("HDR profile hdr10 unsupported"));
    assert!(reason.contains("video height 2160 exceeds client max_height 1080"));

    // Audio channels & codec incompatibility when audio/video transcode disabled.
    let mut surround = base_stream.clone();
    surround.audio_codec = "flac".into();
    surround.audio_channels = Some(6);
    assert!(delivery_policy_rejection(&surround, &base_client, &no_video).is_none());
    let reason = delivery_policy_rejection(&surround, &base_client, &direct_only)
        .expect("surround flac must reject without audio transcode");
    assert!(reason.contains("audio channels 6 exceed client max_audio_channels 2"));
    assert!(reason.contains("audio codec flac unsupported"));

    // Container-only mismatch when all transform modes are disabled.
    let mut mkv = base_stream;
    mkv.container = "mkv".into();
    assert!(delivery_policy_rejection(&mkv, &base_client, &no_video).is_none());
    let reason = delivery_policy_rejection(&mkv, &base_client, &direct_only)
        .expect("mkv must reject when remux disabled");
    assert!(reason.contains("container mkv unsupported"));
    assert!(reason.contains("allow_lossless_remux=false"));

    // Supplemental decoder compatibility skips short-circuit.
    let mut supp_client = base_client;
    supp_client.supplemental_video_codecs.push("hevc".into());
    assert!(delivery_policy_rejection(&ten_bit_hevc, &supp_client, &direct_only).is_none());
}

#[test]
fn worker_can_video_transcode_respects_policy_capacity_modes_and_fidelity() {
    use suyori_domain::playback::worker_can_video_transcode;

    let base_worker = TransformWorkerSnapshot {
        plugin_id: "worker_ffmpeg".into(),
        supported_modes: vec![
            DeliveryMode::LosslessRemux,
            DeliveryMode::AudioTranscode,
            DeliveryMode::VideoTranscode,
        ],
        hardware_accel: vec!["none".into()],
        preserves_ass_subtitles: true,
        preserves_embedded_fonts: true,
        preserves_chapters: true,
        preserves_hdr_metadata: false,
        max_concurrent_sessions: 2,
        active_sessions: 0,
    };
    let mut policy = DeliveryPolicyConfig {
        allow_video_transcode: true,
        preserve_ass_subtitles: true,
        preserve_embedded_fonts: true,
        preserve_chapters: true,
        preserve_hdr_metadata: true,
        max_concurrent_transforms: 2,
        ..Default::default()
    };

    assert!(worker_can_video_transcode(&base_worker, &policy));

    policy.allow_video_transcode = false;
    assert!(!worker_can_video_transcode(&base_worker, &policy));
    policy.allow_video_transcode = true;

    let mut remux_only = base_worker.clone();
    remux_only.supported_modes = vec![DeliveryMode::LosslessRemux, DeliveryMode::AudioTranscode];
    assert!(!worker_can_video_transcode(&remux_only, &policy));

    let mut full = base_worker.clone();
    full.active_sessions = 2;
    assert!(!worker_can_video_transcode(&full, &policy));

    let mut policy_capped = policy.clone();
    policy_capped.max_concurrent_transforms = 1;
    let mut one_active = base_worker.clone();
    one_active.active_sessions = 1;
    assert!(!worker_can_video_transcode(&one_active, &policy_capped));

    let mut drops_ass = base_worker;
    drops_ass.preserves_ass_subtitles = false;
    assert!(!worker_can_video_transcode(&drops_ass, &policy));
}
