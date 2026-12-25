//! Server-mediated `/media/` relay grant issuance, active revocation, and
//! `suyori.relay.v1.RelayControlService` (ADR-0011).

mod service;
pub(crate) mod store;
pub mod ticket;

use std::collections::BTreeMap;
use std::net::IpAddr;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use suyori_contracts::suyori::common::v1::EpisodeRef;
use suyori_contracts::suyori::plugin::v1::ReleaseCandidate;
use suyori_contracts::suyori::relay::v1::RelayGrant;
use suyori_infra::{ClientTransport, EventEnvelope};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::state::CoreState;

pub use service::{
    RelayControlServiceImpl, build_relay_control_axum_router, build_relay_control_router,
};
pub(crate) use store::{
    RelayGrantMeta, RenewalRecipe, StoredDestinationPolicy, StoredGrantLimits, StoredRelayGrant,
    prune_relay_tables,
};
pub use ticket::{TicketClaims, TicketError, TicketKind, TicketSigner};

pub(crate) const RELAY_REVOCATION_TOPIC: &str = "relay:revocations";
/// Default sliding playback session lease duration (30 minutes, extended on progress).
pub(crate) const DEFAULT_PLAYBACK_SESSION_LEASE_SECS: i64 = 1800;
/// Hard ceiling for immutable signed renewable `/media/` tickets (24 hours) so
/// progress-extended watch sessions >30m do not fail local `claims.exp` verification
/// while active revocation and `is_playback_session_live` still govern liveness.
pub(crate) const MAX_RENEWABLE_TICKET_LEASE_SECS: i64 = 24 * 3600;

/// Result of minting a signed `/media/` relay grant and opaque URL.
#[derive(Debug, Clone)]
pub(crate) struct MintedGrant {
    pub url: String,
    pub expires_at: OffsetDateTime,
}

/// Audience controlling whether `public_base_url` or `internal_base_url` is emitted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum GrantAudience {
    /// Emitted to end-user playback clients (Web, Desktop, Android, bridges).
    Public,
    /// Emitted strictly to internal server-side consumers such as `worker-ffmpeg`.
    Internal,
}

/// Upstream origin profile governing `RelayDestinationPolicy.upstream_timeout_ms`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum UpstreamTimeoutProfile {
    /// Ordinary direct source or storage origin (tight default timeout).
    #[default]
    Direct,
    /// Progressive transform stream or worker-served subtitle/asset origin.
    ProgressiveTransform,
}

/// Specification for issuing one opaque `/media/` stream or asset grant.
pub(crate) struct GrantRequest {
    pub session_id: Uuid,
    pub kind: TicketKind,
    pub audience: GrantAudience,
    pub upstream_url: String,
    pub upstream_headers: BTreeMap<String, String>,
    pub content_type: Option<String>,
    pub content_length: Option<u64>,
    pub supports_byte_range: bool,
    pub upstream_expires_at: Option<OffsetDateTime>,
    pub session_expires_at: Option<OffsetDateTime>,
    pub allow_private_upstream: bool,
    pub timeout_profile: UpstreamTimeoutProfile,
    pub renewal: Option<RenewalRecipe>,
    /// Optional safe trailing path segment appended after `{ticket}` (e.g. `"index.m3u8"`
    /// for prefix-scoped HLS playlists so RFC 3986 relative URLs resolve under `{ticket}/`).
    pub path_suffix: Option<String>,
    /// Optional explicit per-grant concurrent stream cap (defaults to 4 for streams, 8 for assets).
    pub max_concurrent_streams: Option<u32>,
}

/// Return `true` when `upstream_url` shares the same HTTP(S) origin or host as the
/// operator-configured `plugins[].endpoint` for `plugin_id` in `ServerConfig`.
pub(crate) fn upstream_matches_plugin_endpoint(
    state: &CoreState,
    plugin_id: &str,
    upstream_url: &str,
) -> bool {
    let Some(plugin_cfg) = state
        .effective_config
        .config
        .plugins
        .iter()
        .find(|p| p.id == plugin_id)
    else {
        return false;
    };
    let (Ok(endpoint), Ok(upstream)) = (
        reqwest::Url::parse(&plugin_cfg.endpoint),
        reqwest::Url::parse(upstream_url),
    ) else {
        return false;
    };
    if endpoint.origin() == upstream.origin() {
        return true;
    }
    match (endpoint.host_str(), upstream.host_str()) {
        (Some(a), Some(b)) => a.eq_ignore_ascii_case(b),
        _ => false,
    }
}

/// Build a [`RenewalRecipe::Source`] safely from a candidate, optional indexer, and payload.
pub(crate) fn source_renewal_recipe(
    plugin: &str,
    indexer_plugin_id: Option<&str>,
    candidate: &ReleaseCandidate,
    raw_payload: &[u8],
    episode: Option<&EpisodeRef>,
    allow_uncached: bool,
) -> Option<RenewalRecipe> {
    let candidate_json = serde_json::to_string(candidate).ok()?;
    let episode_json = episode.map(serde_json::to_string).transpose().ok()?;
    Some(RenewalRecipe::Source {
        plugin: plugin.to_owned(),
        indexer_plugin_id: indexer_plugin_id
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned),
        candidate_json,
        raw_payload_b64: BASE64_STANDARD.encode(raw_payload),
        episode_json,
        allow_uncached,
    })
}

/// Persist an AEAD-encrypted relay grant and return its signed opaque `/media/` URL.
pub(crate) async fn issue_grant(
    state: &CoreState,
    req: GrantRequest,
) -> Result<MintedGrant, String> {
    let relay_cfg = state
        .effective_config
        .config
        .media_relay
        .as_ref()
        .ok_or_else(|| "media_relay is not configured".to_owned())?;
    let signer = state
        .relay_signer
        .as_ref()
        .ok_or_else(|| "media_relay ticket signing key is unavailable".to_owned())?;

    let now = OffsetDateTime::now_utc();
    let session_exp = req
        .session_expires_at
        .unwrap_or_else(|| now + time::Duration::seconds(DEFAULT_PLAYBACK_SESSION_LEASE_SECS));
    let renewable_ttl_exp = now + time::Duration::seconds(relay_cfg.ticket_ttl_seconds as i64);

    // Decouple signed ticket lifetime, sliding session lease, and upstream renewal cadence:
    // - Renewable grants carry a 24h hard ceiling on `TicketClaims.exp` so progress-extended
    //   sessions >30m never hit local 401 before `RenewRelayGrant`, return the 30m sliding
    //   `session_exp` on `MintedGrant.expires_at` for `playback_sessions.expires_at`, and
    //   clamp `RelayGrant.expires_at` to `ticket_ttl_seconds` (or upstream expiry if sooner).
    // - Non-renewable grants (e.g. `worker-ffmpeg` outputs/assets/previews) honor the
    //   upstream/worker lease up to `session_exp` without premature 900s clamping.
    let (grant_expires_at, ticket_claims_exp, minted_expires_at) = if req.renewal.is_some() {
        let grant_exp = req
            .upstream_expires_at
            .map_or(renewable_ttl_exp, |upstream| {
                upstream.min(renewable_ttl_exp)
            })
            .min(session_exp);
        let hard_ticket_exp =
            session_exp.max(now + time::Duration::seconds(MAX_RENEWABLE_TICKET_LEASE_SECS));
        (grant_exp, hard_ticket_exp, session_exp)
    } else {
        let bound = req
            .upstream_expires_at
            .map_or(session_exp, |upstream| upstream.min(session_exp));
        (bound, bound, bound)
    };
    if grant_expires_at <= now || ticket_claims_exp <= now {
        return Err("upstream stream has already expired".into());
    }

    let grant_id = format!("rg_{}", Uuid::now_v7().simple());
    let upstream_timeout_ms = match req.timeout_profile {
        UpstreamTimeoutProfile::Direct => relay_cfg.upstream_timeout_ms,
        UpstreamTimeoutProfile::ProgressiveTransform => relay_cfg.transform_upstream_timeout_ms,
    };
    let destination_policy = derive_destination_policy(
        &req.upstream_url,
        req.allow_private_upstream,
        upstream_timeout_ms,
    );
    let payload = StoredRelayGrant {
        upstream_url: req.upstream_url,
        upstream_headers: req.upstream_headers,
        content_type: req.content_type,
        content_length: req.content_length,
        supports_byte_range: req.supports_byte_range,
        renewable: req.renewal.is_some(),
        limits: StoredGrantLimits {
            max_concurrent_streams: req
                .max_concurrent_streams
                .filter(|&n| n > 0)
                .unwrap_or(if req.kind == TicketKind::Stream { 4 } else { 8 }),
            max_response_bytes: None,
            max_bytes_per_second: None,
        },
        destination_policy,
        renewal: req.renewal,
        active_source_session: None,
    };
    let meta = RelayGrantMeta {
        grant_id: grant_id.clone(),
        session_id: req.session_id,
        kind: req.kind,
        revision: 1,
        expires_at: grant_expires_at,
        revoked_at: None,
    };
    state
        .store
        .insert_relay_grant(&meta, &payload, &state.secrets.cipher)
        .await?;

    let claims = TicketClaims {
        v: 1,
        gid: grant_id.clone(),
        sid: req.session_id.to_string(),
        k: req.kind,
        exp: ticket_claims_exp.unix_timestamp(),
        iat: Some(now.unix_timestamp()),
    };
    let ticket = signer
        .sign(&claims)
        .map_err(|_| "failed signing relay ticket".to_owned())?;
    let base = match req.audience {
        GrantAudience::Public => relay_cfg.public_base_url.as_str(),
        GrantAudience::Internal => relay_cfg
            .internal_base_url
            .as_deref()
            .unwrap_or(relay_cfg.public_base_url.as_str()),
    };
    let trimmed_base = base.trim_end_matches('/');
    let suffix = req
        .path_suffix
        .as_deref()
        .map(|s| s.trim_start_matches('/'))
        .filter(|s| !s.is_empty());
    let url = match suffix {
        Some(tail) => format!("{trimmed_base}/{}/{ticket}/{tail}", req.kind.path_segment()),
        None => format!("{trimmed_base}/{}/{ticket}", req.kind.path_segment()),
    };
    Ok(MintedGrant {
        url,
        expires_at: minted_expires_at,
    })
}

/// Immediately revoke all relay grants belonging to `session_id`, broadcast to all
/// `WatchRevocations` subscribers across replicas, and release any renewed upstream
/// source plugin sessions tracked on those grants.
pub(crate) async fn revoke_session(state: &CoreState, session_id: Uuid, reason: &str) {
    match state.store.revoke_relay_session(session_id, reason).await {
        Ok(record) => publish_revocation(state, record).await,
        Err(err) => {
            tracing::warn!(error = %err, session_id = %session_id, "failed revoking relay session");
        }
    }
    if let Ok(handles) = state
        .store
        .list_session_source_handles(session_id, &state.secrets.cipher)
        .await
    {
        for handle in handles {
            service::release_source_session(state, &handle).await;
        }
    }
}

/// Immediately revoke a single relay grant and broadcast to all `WatchRevocations` subscribers.
#[allow(dead_code)]
pub(crate) async fn revoke_grant(
    state: &CoreState,
    grant_id: &str,
    session_id: Option<Uuid>,
    reason: &str,
) {
    match state
        .store
        .revoke_relay_grant(grant_id, session_id, reason)
        .await
    {
        Ok(record) => publish_revocation(state, record).await,
        Err(err) => {
            tracing::warn!(error = %err, grant_id = %grant_id, "failed revoking relay grant");
        }
    }
}

async fn publish_revocation(state: &CoreState, record: store::RevocationRecord) {
    let Ok(payload) = serde_json::to_value(&record) else {
        return;
    };
    let envelope = EventEnvelope {
        id: Uuid::now_v7(),
        topic: RELAY_REVOCATION_TOPIC.to_owned(),
        payload,
        emitted_at: record.emitted_at,
    };
    if let Err(err) = state.event_bus.dispatch(envelope).await {
        tracing::warn!(error = %err, "failed broadcasting relay revocation");
    }
}

fn derive_destination_policy(
    upstream_url: &str,
    allow_private_upstream: bool,
    upstream_timeout_ms: u32,
) -> StoredDestinationPolicy {
    let parsed = reqwest::Url::parse(upstream_url).ok();
    let is_https = parsed
        .as_ref()
        .is_some_and(|u| u.scheme().eq_ignore_ascii_case("https"));
    let host_is_private = parsed
        .as_ref()
        .and_then(|u| u.host_str())
        .is_some_and(is_local_or_private_host);
    let allow_private_networks = allow_private_upstream || host_is_private;
    StoredDestinationPolicy {
        allow_private_networks,
        max_redirects: if allow_private_upstream { 0 } else { 5 },
        allow_cross_host_redirects: !allow_private_upstream,
        require_tls: is_https && !allow_private_upstream,
        upstream_timeout_ms,
    }
}

fn is_local_or_private_host(host: &str) -> bool {
    let trimmed = host.trim_matches(|c| c == '[' || c == ']');
    if trimmed.eq_ignore_ascii_case("localhost") || trimmed.ends_with(".local") {
        return true;
    }
    if let Ok(ip) = trimmed.parse::<IpAddr>() {
        return match ip {
            IpAddr::V4(v4) => v4.is_loopback() || v4.is_private() || v4.is_link_local(),
            IpAddr::V6(v6) => {
                v6.is_loopback() || v6.is_unique_local() || v6.is_unicast_link_local()
            }
        };
    }
    false
}

pub(super) fn build_proto_grant(meta: &RelayGrantMeta, payload: &StoredRelayGrant) -> RelayGrant {
    service::to_proto_grant(meta, payload)
}
