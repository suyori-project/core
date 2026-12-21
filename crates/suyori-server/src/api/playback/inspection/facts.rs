//! Allow only bounded technical observations into the cache and the picker.
//! Container tags, free-form track titles and private stream handles stay out.
use super::super::{
    helpers::normalize_container,
    source::hdr_profile,
    transform::{canonical_codec, hdr_name},
};
use serde::{Deserialize, Serialize};
use suyori_contracts::suyori::{
    common::v1::{DolbyVisionProfile, HdrProfile},
    plugin::v1::{MediaStreamDescriptor, ProbeMediaResponse},
};
use suyori_domain::playback::{DolbyVision, ParsedRelease, normalize_language};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Facts {
    pub bytes: u64,
    container: String,
    video: String,
    audio: Vec<String>,
    channels: Option<u32>,
    width: Option<u32>,
    height: Option<u32>,
    depth: Option<u32>,
    hdr: Option<String>,
    vision: Option<DolbyVision>,
    languages: Vec<String>,
    subtitles: Vec<String>,
}

fn language_tags<'a>(values: impl Iterator<Item = &'a str>) -> Vec<String> {
    let mut tags = Vec::new();
    for raw in values {
        if raw.len() > 32 || raw.chars().any(char::is_control) || normalize_language(raw).is_none()
        {
            continue;
        }
        // Retain the file's ISO 639-2 labels, including eng and jpn. The
        // ranking policy compares equivalent two- and three-letter codes.
        let code = raw.trim().to_ascii_lowercase().replace('_', "-");
        if !tags.contains(&code) {
            tags.push(code);
        }
    }
    tags
}

const AUDIO: &[&str] = &[
    "aac",
    "opus",
    "eac3",
    "ac3",
    "dts",
    "dts-hd",
    "truehd",
    "flac",
    "alac",
    "vorbis",
    "mp3",
    "mp2",
    "pcm_s16le",
    "pcm_s24le",
];
const VIDEO: &[&str] = &[
    "h264",
    "hevc",
    "av1",
    "vp8",
    "vp9",
    "mpeg2video",
    "mpeg4",
    "vc1",
    "theora",
];

impl Facts {
    pub(super) fn read(raw: ProbeMediaResponse, bytes: u64) -> Option<Self> {
        if raw.audio_tracks.len() > 64 || raw.subtitle_tracks.len() > 128 {
            return None;
        }
        let container = normalize_container(&raw.container);
        if !matches!(
            container.as_str(),
            "mkv" | "mp4" | "mov" | "webm" | "avi" | "mpegts" | "ts" | "ogg" | "flv"
        ) {
            return None;
        }
        let video = canonical_codec(raw.video_codec.as_deref()?);
        if !VIDEO.contains(&video.as_str()) {
            return None;
        }
        let first = raw.audio_tracks.first()?;
        let audio: Vec<_> = raw
            .audio_tracks
            .iter()
            .map(|track| canonical_codec(&track.codec))
            .collect();
        if audio.iter().any(|name| !AUDIO.contains(&name.as_str())) {
            return None;
        }
        let hdr = raw
            .hdr_profile
            .and_then(|v| v.as_known())
            .filter(|h| *h != HdrProfile::HDR_PROFILE_UNSPECIFIED)
            .map(|h| hdr_name(h).to_owned());
        let vision = match raw.dolby_vision_profile.and_then(|v| v.as_known()) {
            Some(DolbyVisionProfile::DOLBY_VISION_PROFILE_DV_ONLY) => Some(DolbyVision::Required),
            Some(DolbyVisionProfile::DOLBY_VISION_PROFILE_DV_HDR10) => Some(DolbyVision::Hdr10Base),
            _ => None,
        };
        Some(Self {
            bytes,
            container,
            video,
            audio,
            channels: first.channels.filter(|v| (1..=128).contains(v)),
            width: raw.width.filter(|v| (1..=65535).contains(v)),
            height: raw.height.filter(|v| (1..=65535).contains(v)),
            depth: raw.bit_depth.filter(|v| (1..=32).contains(v)),
            hdr,
            vision,
            languages: language_tags(
                raw.audio_tracks
                    .iter()
                    .filter_map(|t| t.language.as_deref()),
            ),
            subtitles: language_tags(
                raw.subtitle_tracks
                    .iter()
                    .filter_map(|t| t.language.as_deref()),
            ),
        })
    }

    pub(super) fn describe(&self, source: &mut MediaStreamDescriptor) {
        source.container.clone_from(&self.container);
        source.video_codec.clone_from(&self.video);
        if let Some(audio) = self.audio.first() {
            source.audio_codec.clone_from(audio);
        }
        source.width = self.width.unwrap_or(source.width);
        source.height = self.height.unwrap_or(source.height);
        if let Some(hdr) = &self.hdr {
            source.hdr_profile = hdr_profile(hdr).into();
        }
    }

    pub(super) fn apply(&self, release: &mut ParsedRelease, excluded: &[String]) {
        // An observation may add a disqualifying trait. It must never erase
        // one already excluded by the active profile or device variant.
        release.tags.retain(|tag| {
            excluded
                .iter()
                .any(|v| v.replace('_', "-") == tag.replace('_', "-"))
                || !(AUDIO.contains(&tag.as_str())
                    || VIDEO.contains(&tag.as_str())
                    || tag == "dual_audio"
                    || self.hdr.is_some()
                        && matches!(
                            tag.as_str(),
                            "sdr"
                                | "hdr10"
                                | "hdr10_plus"
                                | "hlg"
                                | "dolby_vision"
                                | "dv_only"
                                | "dv_hdr10"
                        ))
        });
        release.container = Some(self.container.clone());
        release.video_codec = Some(self.video.clone());
        release.audio_codec = self.audio.first().cloned();
        release.audio_channels = self.channels.or(release.audio_channels);
        release.height = self.height.or(release.height);
        release.bit_depth = self.depth.or(release.bit_depth);
        release.is_10bit = release.bit_depth == Some(10);
        release.audio_languages.clone_from(&self.languages);
        release.subtitle_languages.clone_from(&self.subtitles);
        release.is_dual_audio = self.languages.len() > 1;
        if release.is_dual_audio {
            release.tags.push("dual_audio".into());
        }
        release.tags.extend(self.audio.iter().cloned());
        release.tags.push(self.video.clone());
        if let Some(hdr) = &self.hdr {
            release.hdr_profile.clone_from(hdr);
            release.tags.push(hdr.clone());
            release.dolby_vision_profile = self.vision;
            if let Some(vision) = self.vision {
                release.tags.push(
                    match vision {
                        DolbyVision::Required => "dv_only",
                        DolbyVision::Hdr10Base => "dv_hdr10",
                    }
                    .into(),
                );
            }
        }
        release.tags.sort();
        release.tags.dedup();
    }
}
