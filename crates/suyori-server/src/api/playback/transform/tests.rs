use super::*;

fn sample() -> (
    StartTransformSessionResponse,
    TransformPolicyLimits,
    MediaStreamDescriptor,
    ClientCapabilities,
) {
    let source = MediaStreamDescriptor {
        stream_url: "https://source.example.org/input.mkv".into(),
        required_headers: [("X-Source".into(), "upstream".into())]
            .into_iter()
            .collect(),
        ..Default::default()
    };
    let output = MediaStreamDescriptor {
        stream_url: "https://worker.example.org/output.mp4".into(),
        session_id: "transform-session".into(),
        delivery_mode: WireMode::DELIVERY_MODE_LOSSLESS_REMUX.into(),
        container: "fmp4".into(),
        video_codec: "h264".into(),
        audio_codec: "aac".into(),
        hdr_profile: HdrProfile::HDR_PROFILE_SDR.into(),
        height: 720,
        ..Default::default()
    };
    let response = StartTransformSessionResponse {
        transform_session_id: output.session_id.clone(),
        active_mode: output.delivery_mode,
        playlist_or_stream_url: output.stream_url.clone(),
        output_stream: Some(output).into(),
        ..Default::default()
    };
    let limits = TransformPolicyLimits {
        allow_lossless_remux: true,
        ..Default::default()
    };
    let client = ClientCapabilities {
        direct_containers: vec!["mp4".into()],
        video_codecs: vec!["avc1".into()],
        audio_codecs: vec!["aac".into()],
        max_height: 1080,
        supports_custom_headers: true,
        ..Default::default()
    };
    (response, limits, source, client)
}

#[test]
fn only_matching_worker_output_under_policy_reaches_the_player() {
    let (mut response, limits, source, mut client) = sample();
    assert!(validated(&response, &limits, &source, &client).is_some());
    assert!(validated(&response, &Default::default(), &source, &client).is_none());
    client.max_height = 480;
    assert!(validated(&response, &limits, &source, &client).is_none());
    client.max_height = 1080;
    client.hdr_profiles = vec![HdrProfile::HDR_PROFILE_HDR10.into()];
    assert!(validated(&response, &limits, &source, &client).is_none());
    client.hdr_profiles.clear();
    response.transform_session_id = "unrelated".into();
    assert!(validated(&response, &limits, &source, &client).is_none());
}

#[test]
fn source_headers_and_urls_cannot_be_reused_for_worker_delivery() {
    let (mut response, limits, source, client) = sample();
    let mut output = response.output_stream.clone().into_option().unwrap();
    response
        .headers
        .insert("x-source".into(), "upstream".into());
    output.required_headers = response.headers.clone();
    response.output_stream = Some(output.clone()).into();
    assert!(validated(&response, &limits, &source, &client).is_none());
    response.headers.clear();
    output.required_headers.clear();
    output.stream_url = source.stream_url.clone();
    response.playlist_or_stream_url = source.stream_url.clone();
    response.output_stream = Some(output).into();
    assert!(validated(&response, &limits, &source, &client).is_none());
}

#[test]
fn transform_cannot_drop_hdr_or_send_assets_to_an_unrelated_origin() {
    use suyori_contracts::suyori::plugin::v1::SubtitleTrack;
    let (mut response, mut limits, mut source, client) = sample();
    source.hdr_profile = HdrProfile::HDR_PROFILE_HDR10.into();
    limits.preserve_hdr_metadata = true;
    assert!(validated(&response, &limits, &source, &client).is_none());
    response.embedded_subtitles.push(SubtitleTrack {
        url: Some("https://other.example.org/track.ass".into()),
        ..Default::default()
    });
    let url = response.playlist_or_stream_url.clone();
    assert!(assets(response, "worker", &url, &source.stream_url).is_none());
}

#[test]
fn resolve_worker_limits_defers_depth_and_channel_mismatches_only_when_tier6_viable() {
    use suyori_domain::playback::DeliveryMode;

    let worker = TransformWorkerSnapshot {
        plugin_id: "worker".into(),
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
    let profile = ClientProfile {
        direct_containers: vec!["mp4".into()],
        video_codecs: vec!["h264".into()],
        audio_codecs: vec!["aac".into()],
        hdr_profiles: vec!["sdr".into()],
        max_height: 1080,
        max_h264_bit_depth: 8,
        max_audio_channels: 2,
        ..Default::default()
    };
    let ten_bit = StreamSpec {
        source_plugin_id: "src".into(),
        container: "mkv".into(),
        video_codec: "h264".into(),
        audio_codec: "aac".into(),
        hdr_profile: "sdr".into(),
        height: 1080,
        bit_depth: Some(10),
        audio_channels: Some(2),
        supports_direct_redirect: false,
    };
    let allow_video = DeliveryPolicyConfig {
        allow_lossless_remux: true,
        allow_audio_transcode: true,
        allow_video_transcode: true,
        ..Default::default()
    };
    let disallow_video = DeliveryPolicyConfig {
        allow_video_transcode: false,
        ..allow_video.clone()
    };

    // Tier 5 (allow_video_transcode_this_pass = false): defer when Tier 6 is viable.
    assert_eq!(
        resolve_worker_limits(&worker, &allow_video, &ten_bit, &profile, false),
        WorkerLimitDecision::DeferVideoTranscode
    );

    // Tier 6 (allow_video_transcode_this_pass = true): proceed with video transcode only.
    let WorkerLimitDecision::Proceed(tier6_limits) =
        resolve_worker_limits(&worker, &allow_video, &ten_bit, &profile, true)
    else {
        panic!("Tier-6 pass must proceed with video transcode enabled");
    };
    assert!(!tier6_limits.allow_lossless_remux);
    assert!(!tier6_limits.allow_audio_transcode);
    assert!(tier6_limits.allow_video_transcode);

    // Policy forbids video transcode -> reject immediately with structured reason, never defer.
    let WorkerLimitDecision::Reject(reason) =
        resolve_worker_limits(&worker, &disallow_video, &ten_bit, &profile, false)
    else {
        panic!("policy disallowing video transcode must reject immediately");
    };
    assert!(reason.contains("allow_video_transcode=false"));

    // Worker without VideoTranscode capability -> reject immediately, never defer.
    let mut remux_only = worker.clone();
    remux_only.supported_modes = vec![DeliveryMode::LosslessRemux, DeliveryMode::AudioTranscode];
    assert!(matches!(
        resolve_worker_limits(&remux_only, &allow_video, &ten_bit, &profile, false),
        WorkerLimitDecision::Reject(_)
    ));

    // Exceeds audio channels with audio transcode disabled -> defer in Tier 5 when Tier 6 allowed.
    let mut surround = ten_bit;
    surround.bit_depth = Some(8);
    surround.audio_channels = Some(6);
    let mut no_audio_tx = allow_video;
    no_audio_tx.allow_audio_transcode = false;
    assert_eq!(
        resolve_worker_limits(&worker, &no_audio_tx, &surround, &profile, false),
        WorkerLimitDecision::DeferVideoTranscode
    );
}

#[test]
fn transform_rejection_distinguishes_video_transcode_disallowed_from_unplayable() {
    use suyori_contracts::connectrpc::ConnectError;

    for deferrable in [
        ConnectError::failed_precondition(
            "video policy rejected: 10-bit h264 exceeds client bit-depth limit (8-bit (html5-video H.264 limit)) with allow_video_transcode=false",
        ),
        ConnectError::failed_precondition(
            "video/audio policy rejected: no policy-permitted client codec and container combination",
        ),
    ] {
        assert!(
            TransformRejection::from_connect_error(&deferrable).is_video_transcode_disallowed(),
            "expected deferrable rejection for {deferrable:?}"
        );
    }

    for permanent in [
        ConnectError::failed_precondition("no usable video track"),
        ConnectError::failed_precondition("no usable audio track"),
        ConnectError::failed_precondition("client cannot display extracted ASS tracks"),
        ConnectError::failed_precondition("expired media source"),
        ConnectError::failed_precondition(
            "video/audio policy rejected: preserve_hdr_metadata prevents video re-encoding",
        ),
        ConnectError::failed_precondition(
            "video policy rejected: HDR preservation could not be verified on output stream",
        ),
        ConnectError::failed_precondition(
            "video policy rejected: output 10-bit h264 exceeds client bit-depth limit (8-bit)",
        ),
        ConnectError::resource_exhausted(
            "font budget exceeded: total font bytes exceeds limit (preserve_ass_subtitles forbids font degradation)",
        ),
        ConnectError::resource_exhausted("transform capacity reached (4/4 slots in use)"),
        ConnectError::unavailable("ffmpeg startup failed: exit code 1"),
        ConnectError::deadline_exceeded("transform startup timed out after 120s"),
    ] {
        assert!(
            !TransformRejection::from_connect_error(&permanent).is_video_transcode_disallowed(),
            "expected permanent rejection for {permanent:?}"
        );
    }
}

#[test]
fn compatible_output_accepts_hls_supplemental_codecs_rfc6381_and_tone_mapping() {
    let (mut response, mut limits, mut source, mut client) = sample();
    let mut output = response.output_stream.clone().into_option().unwrap();
    output.container = "hls".into();
    output.stream_url = "https://worker.example.org/sessions/s1/index.m3u8".into();
    output.video_codec = "hvc1.1.6.L120.90".into();
    output.audio_codec = "mp4a.40.2".into();
    output.hdr_profile = HdrProfile::HDR_PROFILE_HDR10.into();
    response.playlist_or_stream_url = output.stream_url.clone();
    response.output_stream = Some(output.clone()).into();

    // Client advertises HLS + supplemental HEVC + mp4a/AAC + client-side tone mapping.
    client.direct_containers = vec!["hls".into()];
    client.video_codecs = vec!["avc1.640028".into()];
    client.supplemental_video_codecs = vec!["hevc".into()];
    client.audio_codecs = vec!["opus".into()];
    client.supplemental_audio_codecs = vec!["aac".into()];
    client.hdr_profiles = vec![HdrProfile::HDR_PROFILE_SDR.into()];
    client.supports_tone_mapping = true;
    assert!(validated(&response, &limits, &source, &client).is_some());

    // Without tone mapping and without HDR10 in client.hdr_profiles, HDR10 output is rejected.
    client.supports_tone_mapping = false;
    assert!(validated(&response, &limits, &source, &client).is_none());

    // Tone-mapped SDR output from HDR10 source is accepted when preserve_hdr_metadata=false.
    source.hdr_profile = HdrProfile::HDR_PROFILE_HDR10.into();
    limits.preserve_hdr_metadata = false;
    output.hdr_profile = HdrProfile::HDR_PROFILE_SDR.into();
    output.video_codec = "av01.0.08M.08".into();
    output.audio_codec = "opus".into();
    output.container = "hls-fmp4".into();
    client.supplemental_video_codecs = vec!["av1".into()];
    response.output_stream = Some(output).into();
    assert!(validated(&response, &limits, &source, &client).is_some());
}

#[test]
fn hls_helpers_extract_playlist_basename_mime_and_lease_default() {
    assert_eq!(
        relay::container_content_type("hls").as_deref(),
        Some("application/vnd.apple.mpegurl")
    );
    assert_eq!(
        relay::container_content_type("HLS-FMP4").as_deref(),
        Some("application/vnd.apple.mpegurl")
    );
    assert_eq!(
        relay::hls_playlist_basename("hls", "http://worker:9090/sessions/tx-1/index.m3u8")
            .as_deref(),
        Some("index.m3u8")
    );
    assert_eq!(
        relay::hls_playlist_basename("hls", "http://worker:9090/sessions/tx-1/master.m3u8?x=1")
            .as_deref(),
        Some("master.m3u8")
    );
    assert_eq!(
        relay::hls_playlist_basename("", "http://worker:9090/sessions/tx-1/playlist.m3u8")
            .as_deref(),
        Some("playlist.m3u8")
    );
    assert_eq!(
        relay::hls_playlist_basename("mp4", "http://worker:9090/sessions/tx-1/stream.mp4"),
        None
    );
    assert_eq!(crate::relay::DEFAULT_PLAYBACK_SESSION_LEASE_SECS, 1800);
}
