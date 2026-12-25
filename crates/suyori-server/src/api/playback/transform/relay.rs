//! Mint signed `/media/streams/` relay grants and map containers to MIME types.

use suyori_contracts::suyori::common::v1::DeliveryMode as WireMode;
use suyori_contracts::suyori::plugin::v1::MediaStreamDescriptor;

use crate::api::conversions::proto_ts_to_offset;
use crate::registry::chrono_to_proto_ts;
use crate::relay::{GrantAudience, GrantRequest, TicketKind, UpstreamTimeoutProfile, issue_grant};
use crate::state::CoreState;

use super::super::cleanup::PendingPlayback;
use super::super::helpers::normalize_container;
use super::super::source::OpenedSource;

/// Mint a signed `/media/streams/` grant for an upstream descriptor and return a scrubbed copy
/// containing ZERO upstream URLs or upstream headers.
pub(in crate::api::playback) async fn mint_stream_grant(
    state: &CoreState,
    pending: &mut PendingPlayback,
    source: &OpenedSource,
    audience: GrantAudience,
) -> Result<MediaStreamDescriptor, String> {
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
            content_type: container_content_type(&source.descriptor.container),
            content_length: (source.descriptor.size_bytes > 0)
                .then_some(source.descriptor.size_bytes),
            // Forward client Range requests for non-HLS streams even when a source plugin
            // leaves proto3 `supports_byte_range` unset; RFC 9110 upstreams that do not
            // support Range safely ignore it and return 200 OK.
            supports_byte_range: source.descriptor.supports_byte_range
                || !normalize_container(&source.descriptor.container).eq_ignore_ascii_case("hls"),
            upstream_expires_at: source
                .descriptor
                .expires_at
                .as_option()
                .and_then(proto_ts_to_offset),
            session_expires_at: None,
            allow_private_upstream: source.allow_private_upstream,
            timeout_profile: UpstreamTimeoutProfile::Direct,
            renewal: source.renewal.clone(),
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

pub(super) fn container_content_type(container: &str) -> Option<String> {
    let mime = match normalize_container(container).as_str() {
        "mp4" | "fmp4" => "video/mp4",
        "mkv" => "video/x-matroska",
        "webm" => "video/webm",
        "ts" | "mpegts" => "video/mp2t",
        _ => return None,
    };
    Some(mime.to_owned())
}
