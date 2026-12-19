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
