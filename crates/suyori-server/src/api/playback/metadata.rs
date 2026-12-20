//! Normalize typed indexer observations and title hints once for ranking,
//! downstream plugin requests and public stream options.
use super::{helpers::safe_label, source::hdr_profile, transform::hdr_name};
use suyori_contracts::buffa::EnumValue;
use suyori_contracts::suyori::common::v1::{DolbyVisionProfile, HdrProfile};
use suyori_contracts::suyori::plugin::v1::ReleaseCandidate;
use suyori_domain::playback::{DolbyVision, ParsedRelease, parse_release_title};

fn label(raw: &Option<String>) -> Option<String> {
    raw.as_deref()
        .map(safe_label)
        .filter(|s| !s.is_empty() && !s.chars().any(char::is_control))
}

pub(super) fn observations(item: &ReleaseCandidate) -> ParsedRelease {
    let mut parsed = parse_release_title(&item.title);
    let mut tags = item.tags.clone();
    let hdr = item
        .hdr_profile
        .and_then(|v| v.as_known())
        .filter(|v| *v != HdrProfile::HDR_PROFILE_UNSPECIFIED);
    if hdr == Some(HdrProfile::HDR_PROFILE_SDR) {
        tags.push("sdr".to_owned());
    }
    let dv = match item.dolby_vision_profile.and_then(|v| v.as_known()) {
        Some(DolbyVisionProfile::DOLBY_VISION_PROFILE_DV_ONLY) => Some(DolbyVision::Required),
        Some(DolbyVisionProfile::DOLBY_VISION_PROFILE_DV_HDR10) => Some(DolbyVision::Hdr10Base),
        _ => None,
    };
    parsed.include(ParsedRelease {
        release_group: label(&item.release_group),
        revision_tag: label(&item.revision_tag).map(|s| s.to_ascii_lowercase()),
        source_tier: label(&item.source_tier).map(|s| s.to_ascii_lowercase()),
        bitrate_kbps: item.bitrate_kbps,
        bit_depth: item.bit_depth.filter(|n| (1..=32).contains(n)),
        audio_languages: item.audio_languages.clone(),
        subtitle_languages: item.subtitle_languages.clone(),
        hdr_profile: hdr.map(hdr_name).unwrap_or_default().to_owned(),
        dolby_vision_profile: dv,
        is_season_pack: item.is_season_pack,
        per_episode_size_bytes: item.per_episode_size_bytes,
        tags,
        ..Default::default()
    });
    parsed
}

pub(super) fn vision(parsed: &ParsedRelease) -> Option<EnumValue<DolbyVisionProfile>> {
    parsed.dolby_vision_profile.map(|profile| match profile {
        DolbyVision::Required => DolbyVisionProfile::DOLBY_VISION_PROFILE_DV_ONLY.into(),
        DolbyVision::Hdr10Base => DolbyVisionProfile::DOLBY_VISION_PROFILE_DV_HDR10.into(),
    })
}

pub(super) fn hdr(parsed: &ParsedRelease) -> Option<EnumValue<HdrProfile>> {
    (parsed.hdr_profile != "sdr" || parsed.tags.iter().any(|s| s == "sdr"))
        .then(|| hdr_profile(&parsed.hdr_profile).into())
}

pub(super) fn publish(item: &mut ReleaseCandidate, parsed: &ParsedRelease) {
    item.audio_languages.clone_from(&parsed.audio_languages);
    item.subtitle_languages
        .clone_from(&parsed.subtitle_languages);
    item.release_group.clone_from(&parsed.release_group);
    item.revision_tag.clone_from(&parsed.revision_tag);
    item.source_tier.clone_from(&parsed.source_tier);
    item.tags.clone_from(&parsed.tags);
    item.bit_depth = parsed.bit_depth;
    item.bitrate_kbps = parsed.bitrate_kbps;
    item.per_episode_size_bytes = parsed.per_episode_size_bytes;
    item.is_season_pack = parsed.is_season_pack;
    item.hdr_profile = hdr(parsed);
    item.dolby_vision_profile = vision(parsed);
}
