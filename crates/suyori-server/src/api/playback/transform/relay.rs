//! Mint signed `/media/streams/` relay grants and map containers to MIME types.

use suyori_contracts::suyori::common::v1::DeliveryMode as WireMode;
use suyori_contracts::suyori::plugin::v1::MediaStreamDescriptor;

use time::OffsetDateTime;

use crate::api::conversions::proto_ts_to_offset;
use crate::registry::chrono_to_proto_ts;
use crate::relay::{GrantAudience, GrantRequest, TicketKind, UpstreamTimeoutProfile, issue_grant};
use crate::state::CoreState;

use super::super::cleanup::PendingPlayback;
use super::super::helpers::normalize_container;
use super::super::source::OpenedSource;

/// Concurrency headroom for HLS stream grants so players can fetch playlists,
/// init segments, and media segments concurrently without hitting 429.
pub(super) const HLS_MAX_CONCURRENT_STREAMS: u32 = 8;
const HLS_CONTENT_TYPE: &str = "application/vnd.apple.mpegurl";

/// Extract a safe `.m3u8` playlist basename (e.g. `index.m3u8`) when a stream is HLS,
/// preserving the upstream basename so RFC 3986 relative resolution stays under `{ticket}/`.
pub(super) fn hls_playlist_basename(container: &str, upstream_url: &str) -> Option<String> {
    let url_basename = reqwest::Url::parse(upstream_url)
        .ok()
        .and_then(|url| {
            url.path_segments()
                .and_then(|mut segments| segments.next_back())
                .map(str::to_owned)
        })
        .filter(|seg| {
            !seg.is_empty()
                && seg != "."
                && seg != ".."
                && seg.to_ascii_lowercase().ends_with(".m3u8")
                && seg
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
        });
    if let Some(name) = url_basename {
        return Some(name);
    }
    if normalize_container(container) == "hls" {
        return Some("index.m3u8".to_owned());
    }
    None
}

/// Mint a signed `/media/streams/` grant for an upstream descriptor and return a scrubbed copy
/// containing ZERO upstream URLs or upstream headers.
pub(in crate::api::playback) async fn mint_stream_grant(
    state: &CoreState,
    pending: &mut PendingPlayback,
    source: &OpenedSource,
    audience: GrantAudience,
) -> Result<MediaStreamDescriptor, String> {
    let hls_suffix =
        hls_playlist_basename(&source.descriptor.container, &source.descriptor.stream_url);
    let is_hls = hls_suffix.is_some();
    let content_type = if is_hls {
        Some(HLS_CONTENT_TYPE.to_owned())
    } else {
        container_content_type(&source.descriptor.container)
    };
    let minted = issue_grant(
        state,
        GrantRequest {
            session_id: pending.id.id,
            kind: TicketKind::Stream,
            audience,
            upstream_url: source.descriptor.stream_url.clone(),
            upstream_headers: source
                .descriptor
                .required_headers
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
            content_type,
            content_length: (source.descriptor.size_bytes > 0)
                .then_some(source.descriptor.size_bytes),
            // Forward client Range requests for non-HLS streams even when a source plugin
            // leaves proto3 `supports_byte_range` unset; RFC 9110 upstreams that do not
            // support Range safely ignore it and return 200 OK.
            supports_byte_range: source.descriptor.supports_byte_range || !is_hls,
            upstream_expires_at: source
                .descriptor
                .expires_at
                .as_option()
                .and_then(proto_ts_to_offset),
            session_expires_at: None,
            allow_private_upstream: source.allow_private_upstream,
            timeout_profile: UpstreamTimeoutProfile::Direct,
            renewal: source.renewal.clone(),
            path_suffix: hls_suffix,
            max_concurrent_streams: is_hls.then_some(HLS_MAX_CONCURRENT_STREAMS),
        },
    )
    .await?;
    pending.has_relay_grants = true;
    let mut relayed = source.descriptor.clone();
    relayed.stream_url = minted.url;
    relayed.required_headers.clear();
    relayed.delivery_mode = WireMode::DELIVERY_MODE_DIRECT_STREAM.into();
    relayed.expires_at = Some(chrono_to_proto_ts(minted.expires_at)).into();
    if audience == GrantAudience::Internal {
        relayed.session_id.clear();
    }
    Ok(relayed)
}

/// Mint a signed public `/media/streams/` grant for a transform worker output descriptor.
/// HLS outputs emit `/media/streams/{ticket}/{basename}` with concurrency headroom `8`.
pub(super) async fn mint_transform_stream_grant(
    state: &CoreState,
    pending: &mut PendingPlayback,
    mut raw_stream: MediaStreamDescriptor,
) -> Result<(MediaStreamDescriptor, OffsetDateTime), String> {
    let raw_stream_url = raw_stream.stream_url.clone();
    let worker_expires = raw_stream
        .expires_at
        .as_option()
        .and_then(proto_ts_to_offset);
    let hls_suffix = hls_playlist_basename(&raw_stream.container, &raw_stream_url);
    let is_hls = hls_suffix.is_some();
    let content_type = if is_hls {
        Some(HLS_CONTENT_TYPE.to_owned())
    } else {
        container_content_type(&raw_stream.container)
    };
    let minted = issue_grant(
        state,
        GrantRequest {
            session_id: pending.id.id,
            kind: TicketKind::Stream,
            audience: GrantAudience::Public,
            upstream_url: raw_stream_url,
            upstream_headers: raw_stream
                .required_headers
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
            content_type,
            content_length: (raw_stream.size_bytes > 0).then_some(raw_stream.size_bytes),
            // Progressive transform outputs accept bounded Range requests while writing
            // and full byte-range seeks once finalized; forward Range through media-relay.
            supports_byte_range: raw_stream.supports_byte_range || !is_hls,
            upstream_expires_at: worker_expires,
            session_expires_at: None,
            allow_private_upstream: true,
            timeout_profile: UpstreamTimeoutProfile::ProgressiveTransform,
            renewal: None,
            path_suffix: hls_suffix,
            max_concurrent_streams: is_hls.then_some(HLS_MAX_CONCURRENT_STREAMS),
        },
    )
    .await?;
    pending.has_relay_grants = true;
    raw_stream.stream_url = minted.url;
    raw_stream.required_headers.clear();
    raw_stream.expires_at = Some(chrono_to_proto_ts(minted.expires_at)).into();
    Ok((raw_stream, minted.expires_at))
}

pub(super) fn container_content_type(container: &str) -> Option<String> {
    let mime = match normalize_container(container).as_str() {
        "mp4" | "fmp4" => "video/mp4",
        "mkv" => "video/x-matroska",
        "webm" => "video/webm",
        "ts" | "mpegts" => "video/mp2t",
        "hls" => HLS_CONTENT_TYPE,
        _ => return None,
    };
    Some(mime.to_owned())
}
