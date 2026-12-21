use super::*;
use suyori_contracts::suyori::plugin::v1::{
    ProbeMediaResponse, ProbedAudioTrack, ProbedSubtitleTrack,
};
use suyori_domain::playback::parse_release_title;

fn sample() -> ProbeMediaResponse {
    ProbeMediaResponse {
        container: "mkv".into(),
        video_codec: Some("av1".into()),
        height: Some(1080),
        width: Some(1920),
        bit_depth: Some(10),
        audio_tracks: ["jpn", "eng"]
            .into_iter()
            .map(|code| ProbedAudioTrack {
                language: Some(code.into()),
                codec: "opus".into(),
                channels: Some(2),
                title: Some("untrusted track title".into()),
                ..Default::default()
            })
            .collect(),
        subtitle_tracks: vec![ProbedSubtitleTrack {
            language: Some("eng".into()),
            codec: "ass".into(),
            ..Default::default()
        }],
        ..Default::default()
    }
}

#[test]
fn technical_tracks_replace_filename_hints_without_accepting_untrusted_labels() {
    let mut raw = sample();
    raw.subtitle_tracks.push(ProbedSubtitleTrack {
        language: Some("en\nhidden".into()),
        ..Default::default()
    });
    let Some(facts) = Facts::read(raw, 100) else {
        panic!("valid metadata rejected")
    };
    let mut parsed = parse_release_title("Test.720p.AAC.5.1.x264.mp4");
    facts.apply(&mut parsed, &[]);
    assert_eq!(parsed.audio_codec.as_deref(), Some("opus"));
    assert_eq!(parsed.audio_channels, Some(2));
    assert_eq!(parsed.bit_depth, Some(10));
    assert_eq!(parsed.audio_languages, ["jpn", "eng"]);
    assert_eq!(parsed.subtitle_languages, ["eng"]);
    assert!(!parsed.tags.iter().any(|t| t == "aac" || t == "h264"));
    assert!(parsed.is_dual_audio);
    let encoded = serde_json::to_string(&facts).unwrap_or_default();
    assert!(!encoded.is_empty() && !encoded.contains("untrusted") && !encoded.contains("hidden"));
    let mut blocked = parse_release_title("Test.720p.AAC.5.1.x264.mp4");
    facts.apply(&mut blocked, &["aac".into()]);
    assert!(blocked.tags.iter().any(|t| t == "aac"));
    let mut invalid = sample();
    invalid.video_codec = Some("https://example.invalid".into());
    assert!(Facts::read(invalid, 100).is_none());
}

#[test]
fn bounded_observations_include_hdr_and_reject_expired_streams() {
    use crate::registry::chrono_to_proto_ts;
    use suyori_contracts::suyori::common::v1::{DolbyVisionProfile, HdrProfile};
    let mut raw = sample();
    raw.hdr_profile = Some(HdrProfile::HDR_PROFILE_DOLBY_VISION.into());
    raw.dolby_vision_profile = Some(DolbyVisionProfile::DOLBY_VISION_PROFILE_DV_HDR10.into());
    raw.audio_tracks[1].codec = "truehd".into();
    let Some(facts) = Facts::read(raw, 200) else {
        panic!("valid measurement rejected")
    };
    let mut release = parse_release_title("Example.HDR10.AAC.mkv");
    facts.apply(&mut release, &[]);
    assert!(release.tags.iter().any(|v| v == "truehd"));
    assert!(release.tags.iter().any(|v| v == "dv_hdr10"));
    assert!(!release.tags.iter().any(|v| v == "hdr10"));
    let mut source = MediaStreamDescriptor::default();
    facts.describe(&mut source);
    assert_eq!(
        source.hdr_profile.as_known(),
        Some(HdrProfile::HDR_PROFILE_DOLBY_VISION)
    );
    source.expires_at = Some(chrono_to_proto_ts(OffsetDateTime::UNIX_EPOCH)).into();
    assert!(!live(&source));

    let mut oversized = sample();
    oversized.audio_tracks.resize_with(65, Default::default);
    assert!(Facts::read(oversized, 1).is_none());
}
