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
    pub allow_private_upstream: bool,
    pub renewal: Option<RenewalRecipe>,
}

/// Build a [`RenewalRecipe::Source`] safely from a candidate and payload.
pub(crate) fn source_renewal_recipe(
    plugin: &str,
    candidate: &ReleaseCandidate,
    raw_payload: &[u8],
    episode: Option<&EpisodeRef>,
    allow_uncached: bool,
) -> Option<RenewalRecipe> {
    let candidate_json = serde_json::to_string(candidate).ok()?;
    let episode_json = episode.map(serde_json::to_string).transpose().ok()?;
    Some(RenewalRecipe::Source {
        plugin: plugin.to_owned(),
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
    let configured_exp = now + time::Duration::seconds(relay_cfg.ticket_ttl_seconds as i64);
    let grant_expires_at = req
        .upstream_expires_at
        .map_or(configured_exp, |upstream| upstream.min(configured_exp));
    if grant_expires_at <= now {
        return Err("upstream stream has already expired".into());
    }
    // Renewable grants keep the full ticket TTL on the signed `/media/` token while
    // recording the shorter upstream expiry on `RelayGrant.expires_at` so `media-relay`
    // can invoke `RenewRelayGrant` transparently without dropping the client URL.
    let ticket_expires_at = if req.renewal.is_some() {
        configured_exp
    } else {
        grant_expires_at
    };

    let grant_id = format!("rg_{}", Uuid::now_v7().simple());
    let destination_policy =
        derive_destination_policy(&req.upstream_url, req.allow_private_upstream);
    let payload = StoredRelayGrant {
        upstream_url: req.upstream_url,
        upstream_headers: req.upstream_headers,
        content_type: req.content_type,
        content_length: req.content_length,
        supports_byte_range: req.supports_byte_range,
        renewable: req.renewal.is_some(),
        limits: StoredGrantLimits {
            max_concurrent_streams: if req.kind == TicketKind::Stream { 4 } else { 8 },
            max_response_bytes: None,
            max_bytes_per_second: None,
        },
        destination_policy,
        renewal: req.renewal,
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
        exp: ticket_expires_at.unix_timestamp(),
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
    let url = format!("{trimmed_base}/{}/{ticket}", req.kind.path_segment());
    Ok(MintedGrant {
        url,
        expires_at: ticket_expires_at,
    })
}

/// Immediately revoke all relay grants belonging to `session_id` and broadcast to all
/// `WatchRevocations` subscribers across replicas.
pub(crate) async fn revoke_session(state: &CoreState, session_id: Uuid, reason: &str) {
    match state.store.revoke_relay_session(session_id, reason).await {
        Ok(record) => publish_revocation(state, record).await,
        Err(err) => {
            tracing::warn!(error = %err, session_id = %session_id, "failed revoking relay session");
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
        upstream_timeout_ms: 15_000,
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
