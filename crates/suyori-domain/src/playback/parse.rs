//! Parse release facts once, before scoring or contacting analysts.
use serde::{Deserialize, Serialize};

// Compile each literal once. User input is never part of a pattern.
macro_rules! pattern {
    ($regex:literal) => {{
        static PATTERN: std::sync::LazyLock<Option<regex::Regex>> =
            std::sync::LazyLock::new(|| regex::Regex::new($regex).ok());
        PATTERN.as_ref()
    }};
}
macro_rules! has {
    ($title:expr, $regex:literal) => {
        pattern!($regex).is_some_and(|re| re.is_match($title))
    };
}

mod audio;
mod names;
mod size;
mod video;
pub use audio::normalize_language;
pub(super) use names::{parse_part, parse_season_number, strip_group};
pub use size::EpisodeContext;

/// Whether a Dolby Vision release explicitly advertises an HDR10 base layer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DolbyVision {
    /// A Dolby Vision decoder is required, for example profile 5.
    Required,
    /// An HDR10 decoder can read the base layer, for example profile 8.1.
    Hdr10Base,
}

/// Parsed technical traits extracted deterministically from a release title.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParsedRelease {
    /// Release group name.
    pub release_group: Option<String>,
    /// Other groups observed on the same release. A blocked alias still disqualifies it.
    pub group_aliases: Vec<String>,
    /// Explicit release revision.
    pub revision_tag: Option<String>,
    /// Vertical pixel resolution.
    pub height: Option<u32>,
    /// Video codec.
    pub video_codec: Option<String>,
    /// Video sample bit depth.
    pub bit_depth: Option<u32>,
    /// Audio codec.
    pub audio_codec: Option<String>,
    /// Channel count advertised by a standard speaker layout tag.
    pub audio_channels: Option<u32>,
    /// Observed spoken language tags.
    pub audio_languages: Vec<String>,
    /// Observed subtitle language tags.
    pub subtitle_languages: Vec<String>,
    /// Container hint.
    pub container: Option<String>,
    /// HDR compatibility. Unmarked titles use SDR for delivery prediction.
    pub hdr_profile: String,
    /// Dolby Vision detail only when there is explicit evidence.
    pub dolby_vision_profile: Option<DolbyVision>,
    /// True if 10-bit depth detected.
    pub is_10bit: bool,
    /// True if Blu-ray remux detected.
    pub is_remux: bool,
    /// True if Blu-ray encode detected.
    pub is_bluray: bool,
    /// True if WEB-DL or WEBRip detected.
    pub is_web: bool,
    /// Dual-audio marker or more than one known audio language.
    pub is_dual_audio: bool,
    /// Source tier such as remux, bluray, web-dl, webrip or hdtv.
    pub source_tier: Option<String>,
    /// Normalized, deduplicated traits used for exclusions and display.
    pub tags: Vec<String>,
    /// True for a season or range, false for a known single episode or movie.
    pub is_season_pack: Option<bool>,
    /// Number of episodes explicitly present in an inclusive range.
    pub episode_count: Option<u32>,
    /// An explicit single season number, or lower bound for a multi-season pack.
    pub season: Option<u32>,
    /// Inclusive upper season bound for multi-season packs (e.g. `S01-S02`, `Seasons 1-2`).
    #[serde(default)]
    pub season_end: Option<u32>,
    /// A multi-season collection cannot use a single season's episode count.
    pub multi_season: bool,
    /// Explicit part or cour number (e.g. `Part 2`, `Cour 2`, `Pt 2`).
    #[serde(default)]
    pub part: Option<u32>,
    /// Parsed single-episode number when not a range or multi-episode pack.
    #[serde(default)]
    pub episode: Option<u32>,
    /// Inclusive episode range (e.g. `01-11`, `01 ~ 11`, `E01-E12`, `S01E01-S01E11`).
    #[serde(default)]
    pub episode_range: Option<(u32, u32)>,
    /// True for auxiliary or non-episode releases (`NCOP`, `NCED`, `OST`, `Trailer`, `PV`, etc.).
    #[serde(default)]
    pub is_auxiliary: bool,
    /// True for special-only releases (`S00`, `Season 0`, `OVA`, `OAD`, `Special`, `SP01`, etc.).
    #[serde(default)]
    pub explicit_special: bool,
    /// Per-episode or film size, when known.
    pub per_episode_size_bytes: Option<u64>,
    /// Kilobits per second, advertised or estimated from size and runtime.
    pub bitrate_kbps: Option<u32>,
}

impl ParsedRelease {
    /// An explicitly signalled HDR10 base can play on an HDR10-only device.
    /// Do not assume this for unknown profiles or Dolby Vision-only releases.
    pub fn compatible_hdr<'a>(&self, hdr: &'a str, supported: &[String]) -> &'a str {
        if hdr == "dolby_vision"
            && self.dolby_vision_profile == Some(DolbyVision::Hdr10Base)
            && !self.tags.iter().any(|tag| tag == "dv_only")
            && supported.iter().any(|p| p == "hdr10")
            && !supported.iter().any(|p| p == "dolby_vision")
        {
            "hdr10"
        } else {
            hdr
        }
    }

    /// Merge a second observation without losing exclusions from the first.
    pub fn include(&mut self, other: Self) {
        if let Some(group) = other.release_group {
            if let Some(current) = &self.release_group {
                if !current.eq_ignore_ascii_case(&group) {
                    self.group_aliases.push(group);
                }
            } else {
                self.release_group = Some(group);
            }
        }
        self.group_aliases.extend(other.group_aliases);
        self.audio_languages.extend(other.audio_languages);
        self.subtitle_languages.extend(other.subtitle_languages);
        self.tags.extend(other.tags);
        self.height = self.height.or(other.height);
        self.video_codec = self.video_codec.take().or(other.video_codec);
        self.audio_codec = self.audio_codec.take().or(other.audio_codec);
        self.audio_channels = self.audio_channels.or(other.audio_channels);
        self.container = self.container.take().or(other.container);
        self.revision_tag = self.revision_tag.take().or(other.revision_tag);
        self.bit_depth = self.bit_depth.or(other.bit_depth);
        self.source_tier = self.source_tier.take().or(other.source_tier);
        if (self.hdr_profile == "sdr" || other.hdr_profile == "dolby_vision")
            && !other.hdr_profile.is_empty()
        {
            self.hdr_profile = other.hdr_profile;
        }
        self.dolby_vision_profile = match (self.dolby_vision_profile, other.dolby_vision_profile) {
            (Some(DolbyVision::Required), _) | (_, Some(DolbyVision::Required)) => {
                Some(DolbyVision::Required)
            }
            (a, b) => a.or(b),
        };
        self.is_dual_audio |= other.is_dual_audio;
        self.is_remux |= other.is_remux;
        self.is_bluray |= other.is_bluray;
        self.is_web |= other.is_web;
        self.is_season_pack = self.is_season_pack.max(other.is_season_pack);
        self.multi_season |= other.multi_season;
        self.season = self.season.or(other.season);
        self.season_end = self.season_end.or(other.season_end);
        self.part = self.part.or(other.part);
        self.episode = self.episode.or(other.episode);
        self.episode_range = self.episode_range.or(other.episode_range);
        self.episode_count = self.episode_count.or(other.episode_count);
        self.is_auxiliary |= other.is_auxiliary;
        self.explicit_special |= other.explicit_special;
        if self.multi_season || self.episode_range.is_some() || self.is_season_pack == Some(true) {
            self.episode = None;
        }
        self.per_episode_size_bytes = self
            .per_episode_size_bytes
            .max(other.per_episode_size_bytes);
        self.bitrate_kbps = self.bitrate_kbps.max(other.bitrate_kbps);
        self.normalize();
    }

    fn normalize(&mut self) {
        for values in [&mut self.audio_languages, &mut self.subtitle_languages] {
            *values = values
                .iter()
                .filter_map(|value| normalize_language(value))
                .collect();
            values.sort();
            values.dedup();
        }
        self.is_10bit = self.bit_depth == Some(10);
        self.is_dual_audio |= self.audio_languages.len() > 1
            || self
                .tags
                .iter()
                .any(|s| s.eq_ignore_ascii_case("dual_audio"));
        if self
            .tags
            .iter()
            .any(|s| s.eq_ignore_ascii_case("season_pack"))
        {
            self.is_season_pack = Some(true);
        }
        if self.tags.iter().any(|s| s.eq_ignore_ascii_case("dv_only")) {
            self.dolby_vision_profile = Some(DolbyVision::Required);
        }
        if self.is_dual_audio {
            self.tags.push("dual_audio".into());
        }
        if self.is_season_pack == Some(true) {
            self.tags.push("season_pack".into());
        }
        if let Some(dv) = self.dolby_vision_profile {
            self.hdr_profile = "dolby_vision".into();
            self.tags.push(
                match dv {
                    DolbyVision::Required => "dv_only",
                    DolbyVision::Hdr10Base => "dv_hdr10",
                }
                .into(),
            );
        }
        if let Some(tier) = &self.source_tier {
            self.is_remux |= tier == "remux";
            self.is_bluray |= tier == "bluray";
            self.is_web |= matches!(tier.as_str(), "web-dl" | "webrip");
        }
        for value in [
            &self.video_codec,
            &self.audio_codec,
            &self.source_tier,
            &self.revision_tag,
        ]
        .into_iter()
        .flatten()
        {
            self.tags.push(value.clone());
        }
        if self.hdr_profile != "sdr" && !self.hdr_profile.is_empty() {
            self.tags.push(self.hdr_profile.clone());
        }
        self.tags = self
            .tags
            .iter()
            .map(|tag| tag.trim().to_ascii_lowercase())
            .filter(|tag| {
                tag.len() <= 64
                    && tag.starts_with(|c: char| c.is_ascii_lowercase())
                    && tag
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || b"_.-".contains(&c))
            })
            .collect();
        if self.dolby_vision_profile == Some(DolbyVision::Required) {
            self.tags.retain(|s| s != "dv_hdr10");
        }
        self.tags.sort();
        self.tags.dedup();
        self.group_aliases.sort();
        self.group_aliases.dedup();
    }
}

/// Parse common anime, movie and show naming conventions deterministically.
pub fn parse_release_title(title: &str) -> ParsedRelease {
    let (group, body) = names::group(title.trim());
    let lower = body.to_ascii_lowercase().replace('_', " ");
    let mut parsed = ParsedRelease {
        release_group: group,
        ..Default::default()
    };
    names::parse(&lower, &mut parsed);
    video::parse(&lower, &mut parsed);
    audio::parse(&lower, &mut parsed);
    parsed.normalize();
    parsed
}
