//! Persist playback limits, never device identifiers, request headers or free text.
use suyori_contracts::suyori::common::v1::ClientCapabilities;
use suyori_domain::playback::{ClientProfile, ParsedRelease};

pub(super) fn web_video(client: &ClientCapabilities) -> bool {
    client.platform.trim().eq_ignore_ascii_case("web")
        && client
            .player_engine
            .trim()
            .eq_ignore_ascii_case("html5-video")
}

pub(super) fn summary(client: &ClientCapabilities) -> ClientCapabilities {
    let labels = |values: &[String]| {
        values
            .iter()
            .map(|v| v.trim())
            .filter(|v| {
                !v.is_empty()
                    && v.len() <= 48
                    && v.bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"-_.+".contains(&b))
            })
            .take(64)
            .map(str::to_ascii_lowercase)
            .collect()
    };
    let web = web_video(client);
    ClientCapabilities {
        platform: if web { "web".into() } else { String::new() },
        player_engine: if web {
            "html5-video".into()
        } else {
            String::new()
        },
        direct_containers: labels(&client.direct_containers),
        video_codecs: labels(&client.video_codecs),
        audio_codecs: labels(&client.audio_codecs),
        subtitle_formats: labels(&client.subtitle_formats),
        hdr_profiles: client.hdr_profiles.iter().copied().take(16).collect(),
        max_height: client.max_height,
        max_audio_channels: client.max_audio_channels,
        supports_embedded_fonts: client.supports_embedded_fonts,
        supports_chapters: client.supports_chapters,
        supports_custom_headers: client.supports_custom_headers,
        max_bit_depth: client.max_bit_depth,
        supports_webgpu: client.supports_webgpu,
        supplemental_video_codecs: labels(&client.supplemental_video_codecs),
        supplemental_audio_codecs: labels(&client.supplemental_audio_codecs),
        supported_subtitle_renderers: labels(&client.supported_subtitle_renderers),
        supports_tone_mapping: client.supports_tone_mapping,
        ..Default::default()
    }
}

// An unknown hint can still work. Do not spend a reservation on a known
// mismatch, even when a release has a higher score or a worker is online.
pub(super) fn compatible(
    release: &ParsedRelease,
    client: &ClientProfile,
    limits: &ClientCapabilities,
) -> bool {
    let matches = |hint: &Option<String>, supported: &[String]| {
        hint.as_ref()
            .is_none_or(|v| supported.iter().any(|s| s.eq_ignore_ascii_case(v)))
    };
    let matches_any = |hint: &Option<String>, native: &[String], supplemental: &[String]| {
        hint.as_ref().is_none_or(|v| {
            native.iter().any(|s| s.eq_ignore_ascii_case(v))
                || supplemental.iter().any(|s| s.eq_ignore_ascii_case(v))
        })
    };
    let within = |value: Option<u32>, limit: u32| limit == 0 || value.is_none_or(|v| v <= limit);
    let hdr = release.compatible_hdr(&release.hdr_profile, &client.hdr_profiles);
    let hdr_ok = hdr.is_empty()
        || client.hdr_profiles.iter().any(|v| v == hdr)
        || (client.supports_tone_mapping && hdr != "unknown");
    let supp_video = release.video_codec.as_deref().is_some_and(|v| {
        client
            .supplemental_video_codecs
            .iter()
            .any(|s| s.eq_ignore_ascii_case(v))
    });
    let supp_audio = release.audio_codec.as_deref().is_some_and(|v| {
        client
            .supplemental_audio_codecs
            .iter()
            .any(|s| s.eq_ignore_ascii_case(v))
    });
    matches(&release.container, &client.direct_containers)
        && matches_any(
            &release.video_codec,
            &client.video_codecs,
            &client.supplemental_video_codecs,
        )
        && matches_any(
            &release.audio_codec,
            &client.audio_codecs,
            &client.supplemental_audio_codecs,
        )
        && hdr_ok
        && within(release.height, limits.max_height)
        && (supp_video
            || client.supports_depth(
                release.video_codec.as_deref().unwrap_or_default(),
                release.bit_depth,
            ))
        && (supp_audio || within(release.audio_channels, limits.max_audio_channels))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::playback::options;

    #[test]
    fn prewarm_obeys_codec_specific_depth_limits_after_persistence() {
        let mut client = ClientCapabilities {
            platform: " WEB ".into(),
            player_engine: "HTML5-video".into(),
            video_codecs: vec!["h264".into(), "hevc".into()],
            max_bit_depth: 10,
            ..Default::default()
        };
        let fits = |device: &ClientCapabilities, video: &str| {
            let saved = summary(device);
            compatible(
                &ParsedRelease {
                    bit_depth: Some(10),
                    video_codec: Some(video.into()),
                    ..Default::default()
                },
                &options::profile(&saved),
                &saved,
            )
        };
        assert!(!fits(&client, "h264"));
        assert!(fits(&client, "hevc"));
        client.player_engine = "mpv".into();
        assert!(fits(&client, "h264"));
        client.max_bit_depth = 8;
        assert!(!fits(&client, "hevc"));
    }

    #[test]
    fn sealed_summary_omits_identifiers_and_limits_hints() {
        let device = summary(&ClientCapabilities {
            client_id: "device".into(),
            platform: "browser".into(),
            video_codecs: vec![
                "H264".into(),
                "https://example.invalid".into(),
                "x\nx".into(),
            ],
            direct_containers: vec!["mp4".into()],
            max_bit_depth: 8,
            max_audio_channels: 2,
            max_height: 720,
            ..Default::default()
        });
        assert!(device.client_id.is_empty() && device.platform.is_empty());
        assert_eq!(device.video_codecs, ["h264"]);
        let fits =
            |release: &ParsedRelease| compatible(release, &options::profile(&device), &device);
        let mut release = ParsedRelease {
            video_codec: Some("h264".into()),
            ..Default::default()
        };
        assert!(fits(&release));
        release.bit_depth = Some(10);
        assert!(!fits(&release));
        release.bit_depth = None;
        release.audio_channels = Some(6);
        assert!(!fits(&release));
        release.audio_channels = None;
        release.height = Some(1080);
        assert!(!fits(&release));
        release.height = None;
        release.hdr_profile = "hdr10".into();
        assert!(!fits(&release));
    }
}
