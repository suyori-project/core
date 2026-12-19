//! Pure helper functions for playback matching, sidecar subtitles, and container normalization.

use suyori_contracts::buffa::EnumValue;
use suyori_contracts::connectrpc::ConnectError;
use suyori_contracts::suyori::plugin::v1::{ReleaseProtocol, StorageItem};
use suyori_domain::media::{CanonicalEpisode, CanonicalMedia};
use uuid::Uuid;

pub(super) fn parse_uuid(raw: &str, field: &str) -> Result<Uuid, ConnectError> {
    Uuid::parse_str(raw.trim())
        .map_err(|_| ConnectError::invalid_argument(format!("{field} must be a valid UUID")))
}

pub(super) fn resolve_target_episode(
    requested: &Option<String>,
    episodes: &[CanonicalEpisode],
) -> Result<Option<CanonicalEpisode>, ConnectError> {
    if let Some(raw) = requested.as_deref().filter(|s| !s.trim().is_empty()) {
        let ep_id = parse_uuid(raw, "canonical_episode_id")?;
        return episodes
            .iter()
            .find(|e| e.canonical_episode_id == ep_id)
            .cloned()
            .map(Some)
            .ok_or_else(|| {
                ConnectError::invalid_argument("episode does not belong to this media")
            });
    }
    Ok(episodes.first().cloned())
}

pub(super) fn is_video_path(path: &str) -> bool {
    matches!(
        file_extension(path),
        Some("mp4" | "mkv" | "webm" | "m4v" | "mov")
    )
}

pub(super) fn is_subtitle_path(path: &str) -> bool {
    matches!(file_extension(path), Some("vtt" | "ass" | "ssa" | "srt"))
}

pub(super) fn file_extension(path: &str) -> Option<&str> {
    let (_, ext) = path.rsplit_once('.')?;
    let trimmed = ext.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed)
    }
}

pub(super) fn normalize_container(raw: &str) -> String {
    match raw.to_ascii_lowercase().as_str() {
        "matroska" | "x-matroska" => "mkv".into(),
        "fmp4" => "mp4".into(),
        other => other.to_owned(),
    }
}

pub(super) fn match_storage_videos(
    items: &[StorageItem],
    media: &CanonicalMedia,
    episode: Option<&CanonicalEpisode>,
) -> Vec<StorageItem> {
    let title_tokens: Vec<_> = media
        .primary_title
        .split(|c: char| !c.is_alphanumeric())
        .filter(|tok| tok.chars().count() >= 3)
        .map(str::to_lowercase)
        .collect();

    items
        .iter()
        .filter(|item| {
            if !is_video_path(&item.path) {
                return false;
            }
            let path = item.path.to_lowercase();
            let tokens: Vec<_> = path
                .split(|c: char| !c.is_alphanumeric())
                .filter(|t| !t.is_empty())
                .collect();
            let id_match = media.external_ids.iter().any(|id| {
                id.domain == media.domain
                    && !id.value.is_empty()
                    && tokens.contains(&id.value.to_lowercase().as_str())
            });
            let title_match = !title_tokens.is_empty()
                && title_tokens.iter().all(|t| tokens.contains(&t.as_str()));
            if !id_match && !title_match {
                return false;
            }
            let Some(ep) = episode else { return true };
            let numbered: Vec<_> = tokens
                .iter()
                .filter_map(|token| {
                    let (season, number) = token.split_once('e')?;
                    let season = if season.is_empty() || season == "episod" {
                        None
                    } else {
                        Some(season.strip_prefix('s')?.parse::<u32>().ok()?)
                    };
                    Some((season, number.parse::<u32>().ok()?))
                })
                .collect();
            if !numbered.is_empty() {
                return numbered.iter().any(|&(season, n)| {
                    n == ep.episode_number
                        && season.is_none_or(|s| ep.season_number.unwrap_or(1) == s)
                });
            }
            let n = ep.episode_number;
            tokens.contains(&format!("{n:02}").as_str())
                || tokens.contains(&format!("episode{n:02}").as_str())
                || media.total_episodes == Some(1)
        })
        .cloned()
        .collect()
}

pub(super) fn match_sidecar_subtitles(items: &[StorageItem], video_path: &str) -> Vec<StorageItem> {
    let stem = video_path
        .rsplit_once('.')
        .map(|(s, _)| s)
        .unwrap_or(video_path)
        .to_ascii_lowercase();
    items
        .iter()
        .filter(|i| is_subtitle_path(&i.path))
        .filter(|i| {
            i.path
                .to_ascii_lowercase()
                .strip_prefix(&stem)
                .is_some_and(|suffix| suffix.starts_with('.') && !suffix.contains('/'))
        })
        .cloned()
        .collect()
}

pub(super) fn infer_subtitle_lang(path: &str) -> String {
    let lower = path.to_ascii_lowercase();
    if lower.contains(".en.") || lower.contains(".eng.") {
        "en".into()
    } else if lower.contains(".ja.") || lower.contains(".jpn.") {
        "ja".into()
    } else if lower.contains(".tr.") || lower.contains(".tur.") {
        "tr".into()
    } else {
        "en".into()
    }
}

pub(super) fn protocol_name(proto: EnumValue<ReleaseProtocol>) -> &'static str {
    match proto.as_known() {
        Some(ReleaseProtocol::RELEASE_PROTOCOL_BITTORRENT) => "bittorrent",
        Some(ReleaseProtocol::RELEASE_PROTOCOL_USENET_NZB) => "usenet_nzb",
        Some(ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT) => "http_direct",
        Some(ReleaseProtocol::RELEASE_PROTOCOL_STORAGE_PATH) => "storage_path",
        _ => "unknown",
    }
}

pub(super) fn valid_url(url: &str) -> bool {
    reqwest::Url::parse(url).is_ok_and(|u| {
        matches!(u.scheme(), "http" | "https")
            && u.has_host()
            && u.username().is_empty()
            && u.password().is_none()
            && u.fragment().is_none()
    })
}

pub(super) fn safe_label(raw: &str) -> String {
    if raw.contains("://") || raw.contains('?') || raw.contains('=') {
        return String::new();
    }
    raw.rsplit(['/', '\\'])
        .next()
        .unwrap_or_default()
        .trim()
        .chars()
        .take(256)
        .collect()
}

pub(super) fn option_id(kind: &str, plugin: &str, id: &str) -> String {
    hex::encode(crate::store::hash_token(&format!("{kind}:{plugin}:{id}")))
}
