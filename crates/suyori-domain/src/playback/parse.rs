use serde::{Deserialize, Serialize};

/// Parsed technical traits extracted deterministically from a release title.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParsedRelease {
    /// Release group name (e.g., `SubsPlease`, `EMBER`).
    pub release_group: Option<String>,
    /// Vertical pixel resolution (e.g., `2160`, `1080`, `720`, `480`).
    pub height: Option<u32>,
    /// Video codec (`av1`, `hevc`, `h264`).
    pub video_codec: Option<String>,
    /// Audio codec (`truehd`, `dts-hd`, `flac`, `opus`, `eac3`, `ac3`, `aac`).
    pub audio_codec: Option<String>,
    /// Channel count advertised by a standard speaker layout tag.
    pub audio_channels: Option<u32>,
    /// Container hint (`mkv`, `mp4`, `webm`).
    pub container: Option<String>,
    /// HDR profile (`dolby_vision`, `hdr10_plus`, `hdr10`, `hlg`, `sdr`).
    pub hdr_profile: String,
    /// True if 10-bit depth detected.
    pub is_10bit: bool,
    /// True if Blu-ray remux detected.
    pub is_remux: bool,
    /// True if Blu-ray encode detected.
    pub is_bluray: bool,
    /// True if WEB-DL / WEBRip detected.
    pub is_web: bool,
    /// True if dual audio detected.
    pub is_dual_audio: bool,
}

/// Parse common anime/movie/show release naming conventions deterministically.
pub fn parse_release_title(title: &str) -> ParsedRelease {
    let lower = title.to_ascii_lowercase();

    let release_group = if let Some(rest) = title.trim_start().strip_prefix('[') {
        rest.split(']')
            .next()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
    } else {
        title
            .rsplit_once('-')
            .map(|(_, tail)| {
                tail.split(['.', ' ', '['])
                    .next()
                    .unwrap_or("")
                    .trim()
                    .to_string()
            })
            .filter(|s| !s.is_empty() && s.len() <= 24)
    };

    let height = if lower.contains("2160p") || lower.contains("4k") || lower.contains("uhd") {
        Some(2160)
    } else if lower.contains("1080p") {
        Some(1080)
    } else if lower.contains("720p") {
        Some(720)
    } else if lower.contains("480p") {
        Some(480)
    } else if lower.contains("360p") {
        Some(360)
    } else if lower.contains("240p") {
        Some(240)
    } else {
        None
    };

    let video_codec = if lower.contains("av1") {
        Some("av1".into())
    } else if lower.contains("vp9") {
        Some("vp9".into())
    } else if lower.contains("vp8") {
        Some("vp8".into())
    } else if lower.contains("hevc")
        || lower.contains("h265")
        || lower.contains("h.265")
        || lower.contains("x265")
    {
        Some("hevc".into())
    } else if lower.contains("h264")
        || lower.contains("h.264")
        || lower.contains("x264")
        || lower.contains("avc")
    {
        Some("h264".into())
    } else {
        None
    };

    let audio_codec = if lower.contains("truehd") {
        Some("truehd".into())
    } else if lower.contains("dts-hd") || lower.contains("dtshd") {
        Some("dts-hd".into())
    } else if lower.contains("flac") {
        Some("flac".into())
    } else if lower.contains("opus") {
        Some("opus".into())
    } else if lower.contains("eac3") || lower.contains("ddp") || lower.contains("dd+") {
        Some("eac3".into())
    } else if lower.contains("ac3") || lower.contains("dd5.1") {
        Some("ac3".into())
    } else if lower.contains("aac") {
        Some("aac".into())
    } else {
        None
    };

    let audio_channels = [("7.1", 8), ("5.1", 6), ("2.0", 2), ("1.0", 1)]
        .into_iter()
        .find(|(layout, _)| {
            lower.match_indices(layout).any(|(index, _)| {
                let before = lower[..index].chars().next_back();
                let next = lower[index + layout.len()..].chars().next();
                !before.is_some_and(|c| c.is_ascii_digit())
                    && !next.is_some_and(|c| c.is_ascii_digit())
                    && (audio_codec.is_some() || lower[index + layout.len()..].starts_with("ch"))
            })
        })
        .map(|(_, n)| n);

    let container = if lower.ends_with(".mkv") || lower.contains("mkv") {
        Some("mkv".into())
    } else if lower.ends_with(".mp4") || lower.contains("mp4") {
        Some("mp4".into())
    } else if lower.ends_with(".webm") {
        Some("webm".into())
    } else {
        None
    };

    let hdr_profile = if lower.contains("dolby vision")
        || lower.contains(".dv.")
        || lower.contains(" dv ")
        || lower.contains("[dv]")
    {
        "dolby_vision".into()
    } else if lower.contains("hdr10+") || lower.contains("hdr10plus") {
        "hdr10_plus".into()
    } else if lower.contains("hdr10") || lower.contains(" hdr ") || lower.contains(".hdr.") {
        "hdr10".into()
    } else if lower.contains("hlg") {
        "hlg".into()
    } else {
        "sdr".into()
    };

    ParsedRelease {
        release_group,
        height,
        video_codec,
        audio_codec,
        audio_channels,
        container,
        hdr_profile,
        is_10bit: lower.contains("10bit") || lower.contains("10-bit") || lower.contains("hi10"),
        is_remux: lower.contains("remux"),
        is_bluray: lower.contains("bluray") || lower.contains("blu-ray") || lower.contains("bdrip"),
        is_web: lower.contains("web-dl") || lower.contains("webdl") || lower.contains("webrip"),
        is_dual_audio: lower.contains("dual-audio")
            || lower.contains("dual audio")
            || lower.contains("dual_audio")
            || lower.contains("dual.audio"),
    }
}
