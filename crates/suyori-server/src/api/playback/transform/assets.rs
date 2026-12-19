//! Extracted assets must stay within the worker's published origin and session lifetime.

use reqwest::Url;
use suyori_contracts::suyori::api::v1::ResolvePlaybackResponse;
use suyori_contracts::suyori::plugin::v1::StartTransformSessionResponse;

use super::super::helpers::{option_id, valid_url};

pub(super) fn assets(
    opened: StartTransformSessionResponse,
    plugin: &str,
    stream: &str,
    source: &str,
) -> Option<ResolvePlaybackResponse> {
    let origin = Url::parse(stream).ok()?.origin();
    let valid = |url: &str| {
        url != source
            && url != stream
            && valid_url(url)
            && Url::parse(url).is_ok_and(|u| u.origin() == origin)
    };

    let mut result = ResolvePlaybackResponse::default();
    for mut track in opened.embedded_subtitles {
        if !valid(track.url.as_deref()?) || !track.font_urls.iter().all(|s| valid(s)) {
            return None;
        }
        for font in &track.font_urls {
            if !result.font_urls.contains(font) {
                result.font_urls.push(font.clone());
            }
        }
        track.source_plugin_id = plugin.to_owned();
        track.track_id = option_id("embedded", plugin, track.url.as_deref()?);
        result.subtitles.push(track);
    }
    for chapter in opened.chapters {
        if !chapter.start_seconds.is_finite()
            || !chapter.end_seconds.is_finite()
            || chapter.start_seconds < 0.0
            || chapter.end_seconds <= chapter.start_seconds
        {
            return None;
        }
        result.chapters.push(chapter);
    }
    result
        .chapters
        .sort_by(|a, b| a.start_seconds.total_cmp(&b.start_seconds));

    if let Some(sheet) = opened.trickplay.as_option()
        && (sheet.interval_seconds == 0
            || sheet.tile_width == 0
            || sheet.tile_height == 0
            || sheet.columns == 0
            || sheet.rows == 0
            || sheet.sprite_urls.is_empty()
            || !sheet.sprite_urls.iter().all(|url| valid(url))
            || sheet.vtt_url.as_deref().is_some_and(|url| !valid(url)))
    {
        return None;
    }
    result.trickplay = opened.trickplay;
    Some(result)
}
