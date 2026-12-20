//! Materialize selected releases through the originating plugin. Core never
//! dereferences an indexer URL or forwards that capability to a media player.

use super::discovery::ReleaseRoute;
use crate::registry::PluginRegistry;
use crate::state::CoreState;
use suyori_contracts::suyori::plugin::v1::{
    FetchReleasePayloadRequest, FetchReleasePayloadResponse, IndexerPluginServiceClient,
    ReleaseCandidate, ReleaseProtocol,
};

const MAX_BYTES: usize = 16 * 1024 * 1024;

pub(super) async fn materialize(
    state: &CoreState,
    route: &ReleaseRoute,
) -> Result<(ReleaseCandidate, Vec<u8>), ()> {
    let mut candidate = route.candidate.clone();
    let protocol = candidate.protocol.as_known().ok_or(())?;
    match protocol {
        ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT => return Ok((candidate, vec![])),
        ReleaseProtocol::RELEASE_PROTOCOL_BITTORRENT
            if candidate.payload_uri.starts_with("magnet:") =>
        {
            let uri = std::mem::take(&mut candidate.payload_uri);
            return magnet(candidate, &uri).ok_or(());
        }
        ReleaseProtocol::RELEASE_PROTOCOL_BITTORRENT if candidate.payload_uri.is_empty() => {
            let hash = &candidate.info_hash;
            if !(hash.len() == 40 || (hash.len() == 68 && hash.starts_with("1220")))
                || !hash.bytes().all(|b| b.is_ascii_hexdigit())
            {
                return Err(());
            }
            return Ok((candidate, vec![]));
        }
        ReleaseProtocol::RELEASE_PROTOCOL_BITTORRENT
        | ReleaseProtocol::RELEASE_PROTOCOL_USENET_NZB => {}
        _ => return Err(()),
    }
    if candidate.payload_uri.trim().is_empty() {
        return Err(());
    }
    let req = FetchReleasePayloadRequest {
        candidate_id: candidate.candidate_id.clone(),
        payload_uri: std::mem::take(&mut candidate.payload_uri),
        ..Default::default()
    };
    state
        .plugins
        .execute_guarded(&route.indexer, |cfg| async move {
            let client = IndexerPluginServiceClient::new(
                PluginRegistry::http_client_for(&cfg)?,
                // Bound the decoded protobuf before buffering payload bytes.
                cfg.with_default_max_message_size(MAX_BYTES + 1024),
            );
            let response = client
                .fetch_release_payload(req)
                .await
                .map_err(|_| "indexer payload unavailable")?
                .into_view()
                .to_owned_message();
            validated(candidate, response).ok_or_else(|| "invalid release payload".into())
        })
        .await
        .map_err(|_| ())
}

fn validated(
    candidate: ReleaseCandidate,
    response: FetchReleasePayloadResponse,
) -> Option<(ReleaseCandidate, Vec<u8>)> {
    use ReleaseProtocol::*;
    let mime = response
        .content_type
        .split(';')
        .next()?
        .trim()
        .to_ascii_lowercase();
    let bytes = response.payload;
    if bytes.is_empty() || bytes.len() > MAX_BYTES {
        return None;
    }
    match (candidate.protocol.as_known()?, mime.as_str()) {
        (RELEASE_PROTOCOL_BITTORRENT, "application/x-bittorrent")
        | (RELEASE_PROTOCOL_USENET_NZB, "application/x-nzb") => Some((candidate, bytes)),
        (RELEASE_PROTOCOL_BITTORRENT, "text/uri-list") => {
            let uri = std::str::from_utf8(&bytes).ok()?.strip_suffix("\r\n")?;
            magnet(candidate, uri)
        }
        _ => None,
    }
}

/// Accept one normalized exact topic, never trackers, nested URLs or
/// credentials. Validate direct magnets and redirects using the same rules.
fn magnet(mut candidate: ReleaseCandidate, uri: &str) -> Option<(ReleaseCandidate, Vec<u8>)> {
    let digest = if let Some(hash) = uri
        .strip_prefix("magnet:?xt=urn:btih:")
        .filter(|v| v.len() == 40)
    {
        hash
    } else {
        uri.strip_prefix("magnet:?xt=urn:btmh:")
            .filter(|v| v.starts_with("1220") && v.len() == 68)?
    };
    if !digest.bytes().all(|b| b.is_ascii_hexdigit())
        || (!candidate.info_hash.is_empty() && !candidate.info_hash.eq_ignore_ascii_case(digest))
    {
        return None;
    }
    candidate.info_hash = digest.to_ascii_lowercase();
    candidate.payload_uri = uri.to_owned();
    Some((candidate, Vec::new()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use ReleaseProtocol::*;

    fn parse(
        p: ReleaseProtocol,
        mime: &str,
        content: &[u8],
    ) -> Option<(ReleaseCandidate, Vec<u8>)> {
        validated(
            ReleaseCandidate {
                protocol: p.into(),
                ..Default::default()
            },
            FetchReleasePayloadResponse {
                content_type: mime.into(),
                payload: content.to_vec(),
                ..Default::default()
            },
        )
    }
    #[test]
    fn honors_protocol_and_nzb_bytes() {
        let xml = b"<nzb/>";
        let nzb = RELEASE_PROTOCOL_USENET_NZB;
        assert_eq!(
            parse(nzb, "application/x-nzb; charset=utf-8", xml)
                .unwrap()
                .1,
            xml
        );
        assert!(parse(nzb, "application/x-bittorrent", xml).is_none());
        assert!(parse(nzb, "application/x-nzb", &[]).is_none());
        assert!(parse(RELEASE_PROTOCOL_BITTORRENT, "text/html", b"bad gateway").is_none());
    }

    #[test]
    fn rejects_over_limit_source_payloads() {
        for (protocol, mime) in [
            (RELEASE_PROTOCOL_USENET_NZB, "application/x-nzb"),
            (RELEASE_PROTOCOL_BITTORRENT, "application/x-bittorrent"),
        ] {
            let oversized = FetchReleasePayloadResponse {
                content_type: mime.into(),
                payload: vec![0; MAX_BYTES + 1],
                ..Default::default()
            };
            assert!(
                validated(
                    ReleaseCandidate {
                        protocol: protocol.into(),
                        ..Default::default()
                    },
                    oversized
                )
                .is_none()
            );
        }
    }

    #[test]
    fn one_normalized_magnet_or_nothing() {
        let magnet = |s: &str| parse(RELEASE_PROTOCOL_BITTORRENT, "text/uri-list", s.as_bytes());
        let uri = format!("magnet:?xt=urn:btih:{}", "a".repeat(40));
        let (release, raw) = magnet(&format!("{uri}\r\n")).unwrap();
        assert_eq!(release.payload_uri, uri);
        assert!(raw.is_empty());
        for bad in [
            format!("{uri}&tr=private\r\n"),
            format!("{uri}\r\n{uri}\r\n"),
            uri,
            "https://example.org/\r\n".into(),
        ] {
            assert!(magnet(&bad).is_none());
        }
        assert!(magnet(&format!("magnet:?xt=urn:btmh:1220{}\r\n", "ab".repeat(32))).is_some());
    }
}
