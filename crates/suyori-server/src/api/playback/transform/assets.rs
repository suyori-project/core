//! Extracted assets must stay within the worker's published origin and session lifetime,
//! and are always exposed to clients exclusively through signed `/media/assets/` tickets.

use std::collections::{BTreeMap, HashMap};

use reqwest::Url;
use suyori_contracts::suyori::api::v1::ResolvePlaybackResponse;
use suyori_contracts::suyori::plugin::v1::StartTransformSessionResponse;
use time::OffsetDateTime;

use crate::relay::{GrantAudience, GrantRequest, TicketKind, UpstreamTimeoutProfile, issue_grant};
use crate::state::CoreState;

use super::super::cleanup::PendingPlayback;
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

/// Replace every validated worker asset URL (subtitles, embedded fonts, trickplay VTT/sprites)
/// with a signed public `/media/assets/` relay ticket bound to `pending.id.id`.
pub(super) async fn relay_assets(
    state: &CoreState,
    pending: &mut PendingPlayback,
    mut response: ResolvePlaybackResponse,
    expires_at: Option<OffsetDateTime>,
) -> Option<ResolvePlaybackResponse> {
    let mut font_map: HashMap<String, String> = HashMap::new();
    let mut relayed_fonts = Vec::with_capacity(response.font_urls.len());
    for raw_font in &response.font_urls {
        let relayed = mint_worker_asset(state, pending, raw_font, None, expires_at).await?;
        font_map.insert(raw_font.clone(), relayed.clone());
        relayed_fonts.push(relayed);
    }
    response.font_urls = relayed_fonts;

    for track in &mut response.subtitles {
        if let Some(raw_url) = track.url.take() {
            let content_type = match track.format.trim().to_ascii_lowercase().as_str() {
                "vtt" | "webvtt" => Some("text/vtt; charset=utf-8".to_owned()),
                _ => Some("text/plain; charset=utf-8".to_owned()),
            };
            let relayed =
                mint_worker_asset(state, pending, &raw_url, content_type, expires_at).await?;
            track.url = Some(relayed);
        }
        let mut mapped_fonts = Vec::with_capacity(track.font_urls.len());
        for raw_font in &track.font_urls {
            if let Some(existing) = font_map.get(raw_font) {
                mapped_fonts.push(existing.clone());
            } else {
                let relayed = mint_worker_asset(state, pending, raw_font, None, expires_at).await?;
                font_map.insert(raw_font.clone(), relayed.clone());
                mapped_fonts.push(relayed);
            }
        }
        track.font_urls = mapped_fonts;
    }

    if let Some(mut sheet) = response.trickplay.take() {
        if let Some(raw_vtt) = sheet.vtt_url.take() {
            let relayed = mint_worker_asset(
                state,
                pending,
                &raw_vtt,
                Some("text/vtt; charset=utf-8".to_owned()),
                expires_at,
            )
            .await?;
            sheet.vtt_url = Some(relayed);
        }
        let mut relayed_sprites = Vec::with_capacity(sheet.sprite_urls.len());
        for raw_sprite in &sheet.sprite_urls {
            let relayed = mint_worker_asset(
                state,
                pending,
                raw_sprite,
                Some("image/jpeg".to_owned()),
                expires_at,
            )
            .await?;
            relayed_sprites.push(relayed);
        }
        sheet.sprite_urls = relayed_sprites;
        response.trickplay = Some(sheet).into();
    }

    Some(response)
}

async fn mint_worker_asset(
    state: &CoreState,
    pending: &mut PendingPlayback,
    upstream_url: &str,
    content_type: Option<String>,
    upstream_expires_at: Option<OffsetDateTime>,
) -> Option<String> {
    let minted = issue_grant(
        state,
        GrantRequest {
            session_id: pending.id.id,
            kind: TicketKind::Asset,
            audience: GrantAudience::Public,
            upstream_url: upstream_url.to_owned(),
            upstream_headers: BTreeMap::new(),
            content_type,
            content_length: None,
            supports_byte_range: true,
            upstream_expires_at,
            session_expires_at: None,
            allow_private_upstream: true,
            timeout_profile: UpstreamTimeoutProfile::ProgressiveTransform,
            renewal: None,
            path_suffix: None,
            max_concurrent_streams: None,
        },
    )
    .await
    .ok()?;
    pending.has_relay_grants = true;
    Some(minted.url)
}
