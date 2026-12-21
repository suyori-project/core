//! Hard limits are checked before any language preference or plugin score.
use super::{CandidateInput, RankingProfileConfig};
use crate::playback::{DolbyVision, ParsedRelease, normalize_language};

fn outside<T: Ord>(value: Option<T>, min: Option<T>, max: Option<T>) -> bool {
    match value {
        Some(v) => min.is_some_and(|lo| v < lo) || max.is_some_and(|hi| v > hi),
        None => min.is_some() || max.is_some(),
    }
}

pub(super) fn rejected(profile: &RankingProfileConfig, parsed: &ParsedRelease) -> Option<String> {
    for excluded in &profile.exclude_tags {
        if parsed.tags.iter().any(|tag| same_tag(tag, excluded)) {
            return Some(format!("ranking_profile.exclude_tags rejects {excluded}"));
        }
    }
    if profile.blocked_groups.iter().any(|group| {
        parsed
            .release_group
            .iter()
            .chain(&parsed.group_aliases)
            .any(|value| value.eq_ignore_ascii_case(group))
    }) {
        return Some("release group rejected by ranking_profile.blocked_groups".into());
    }
    if outside(
        parsed.per_episode_size_bytes,
        profile.min_episode_size_bytes,
        profile.max_episode_size_bytes,
    ) {
        return Some(
            match parsed.per_episode_size_bytes {
                None => "unknown per_episode_size_bytes for required episode size range",
                Some(n) if profile.min_episode_size_bytes.is_some_and(|min| n < min) => {
                    "below min_episode_size_bytes"
                }
                _ => "above max_episode_size_bytes",
            }
            .into(),
        );
    }
    if outside(
        parsed.bitrate_kbps,
        profile.min_bitrate_kbps,
        profile.max_bitrate_kbps,
    ) {
        return Some(
            match parsed.bitrate_kbps {
                None => "unknown bitrate_kbps for required bitrate range",
                Some(n) if profile.min_bitrate_kbps.is_some_and(|min| n < min) => {
                    "below min_bitrate_kbps"
                }
                _ => "above max_bitrate_kbps",
            }
            .into(),
        );
    }
    None
}

fn same_tag(left: &str, right: &str) -> bool {
    left.len() == right.len()
        && left
            .bytes()
            .zip(right.bytes())
            .all(|(a, b)| a == b || matches!((a, b), (b'-', b'_') | (b'_', b'-')))
}

pub(super) fn observations(candidate: &CandidateInput) -> ParsedRelease {
    candidate.parsed.clone().unwrap_or_else(|| {
        let mut parsed = super::parse_release_title(&candidate.title);
        parsed.estimate(candidate.size_bytes, Default::default());
        parsed
    })
}

fn preference(names: &[String], matches: impl Fn(&str) -> bool) -> i32 {
    names
        .iter()
        .position(|name| matches(name))
        .map_or(0, |index| 40 - index.min(39) as i32)
}

fn language(preferred: &[String], observed: &[String]) -> i32 {
    preference(preferred, |name| {
        normalize_language(name).is_some_and(|code| {
            observed.iter().any(|value| {
                normalize_language(value).is_some_and(|observed| {
                    observed == code
                        || observed
                            .strip_prefix(&code)
                            .is_some_and(|suffix| suffix.starts_with('-'))
                })
            })
        })
    })
}

pub(super) fn bonus(profile: &RankingProfileConfig, parsed: &ParsedRelease) -> i32 {
    language(&profile.preferred_audio_languages, &parsed.audio_languages)
        + language(
            &profile.preferred_subtitle_languages,
            &parsed.subtitle_languages,
        )
        + preference(&profile.preferred_groups, |wanted| {
            parsed
                .release_group
                .as_ref()
                .is_some_and(|value| value.eq_ignore_ascii_case(wanted))
        })
}

pub(super) fn badges(parsed: &ParsedRelease) -> Vec<String> {
    let mut badges = Vec::new();
    if let Some(bits) = parsed.bit_depth {
        badges.push(format!("{bits}-bit"));
    }
    if let Some(dv) = parsed.dolby_vision_profile {
        badges.push(
            match dv {
                DolbyVision::Required => "DV only",
                DolbyVision::Hdr10Base => "DV + HDR10",
            }
            .into(),
        );
    }
    for (tag, display) in [
        ("cam", "CAM"),
        ("ts", "TS"),
        ("hardsub", "Hardsub"),
        ("season_pack", "Pack"),
        ("atmos", "Atmos"),
    ] {
        if parsed.tags.iter().any(|value| value == tag) {
            badges.push(display.to_owned());
        }
    }
    if let Some(revision) = &parsed.revision_tag {
        badges.push(revision.clone());
    }
    badges
}
