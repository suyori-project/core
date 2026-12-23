//! Opaque signed `/media/` ticket minting and verification matching `suyori-media-relay`.
//!
//! Wire format:
//! `v1.<payload_b64url>.<sig_b64url>`
//!
//! - `payload_b64url`: URL-safe Base64 (no padding) of compact JSON [`TicketClaims`].
//! - `sig_b64url`: URL-safe Base64 (no padding) of 32-byte
//!   `HMAC-SHA256(key = trimmed_secret_bytes, msg = b"suyori.relay.ticket.v1." || payload_b64url)`.

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use suyori_contracts::suyori::relay::v1::RelayGrantKind;
use time::OffsetDateTime;

/// Wire version prefix for signed media relay tickets.
pub const TICKET_VERSION_PREFIX: &str = "v1";
/// Domain-separation prefix included in every HMAC-SHA256 signature.
pub const TICKET_DOMAIN_SEPARATOR: &[u8] = b"suyori.relay.ticket.v1.";
/// Minimum accepted key length in bytes (matches `media-relay`).
pub const MIN_TICKET_KEY_LEN: usize = 16;
/// Maximum accepted ticket length in bytes.
pub const MAX_TICKET_LEN: usize = 1024;
/// Maximum accepted grant or session identifier length in bytes.
pub const MAX_IDENTIFIER_LEN: usize = 256;

/// Endpoint scope encoded inside a signed ticket to isolate `/media/streams/` and `/media/assets/`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TicketKind {
    /// Primary or transform playback stream (`/media/streams/{ticket}`).
    Stream,
    /// Auxiliary playback asset such as subtitles, fonts, chapters, or trickplay (`/media/assets/{ticket}`).
    Asset,
}

impl TicketKind {
    /// Wire/SQL string representation (`stream` or `asset`).
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Stream => "stream",
            Self::Asset => "asset",
        }
    }

    /// URL path segment under the `/media` prefix (`streams` or `assets`).
    pub const fn path_segment(self) -> &'static str {
        match self {
            Self::Stream => "streams",
            Self::Asset => "assets",
        }
    }

    /// Parse from SQL/string representation.
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "stream" => Some(Self::Stream),
            "asset" => Some(Self::Asset),
            _ => None,
        }
    }

    /// Convert to the `suyori.relay.v1.RelayGrantKind` contract enum.
    pub const fn to_proto(self) -> RelayGrantKind {
        match self {
            Self::Stream => RelayGrantKind::RELAY_GRANT_KIND_STREAM,
            Self::Asset => RelayGrantKind::RELAY_GRANT_KIND_ASSET,
        }
    }

    /// Convert from the `suyori.relay.v1.RelayGrantKind` contract enum.
    pub const fn from_proto(kind: RelayGrantKind) -> Option<Self> {
        match kind {
            RelayGrantKind::RELAY_GRANT_KIND_STREAM => Some(Self::Stream),
            RelayGrantKind::RELAY_GRANT_KIND_ASSET => Some(Self::Asset),
            RelayGrantKind::RELAY_GRANT_KIND_UNSPECIFIED => None,
        }
    }
}

/// Verified claims encoded inside an opaque signed `/media/` ticket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TicketClaims {
    /// Ticket schema version (must be `1`).
    pub v: u8,
    /// Stable opaque grant identifier matching `RelayGrant.grant_id`.
    pub gid: String,
    /// Owning playback or transform session identifier matching `RelayGrant.session_id`.
    pub sid: String,
    /// Endpoint scope (`stream` or `asset`).
    pub k: TicketKind,
    /// Hard expiration instant as Unix timestamp in seconds.
    pub exp: i64,
    /// Optional issuance instant as Unix timestamp in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub iat: Option<i64>,
}

/// Errors raised while minting or validating a `/media/` ticket.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TicketError {
    /// Signing key missing or shorter than `MIN_TICKET_KEY_LEN`.
    InvalidKey,
    /// Ticket encoding or payload shape is invalid.
    Malformed,
    /// HMAC-SHA256 signature did not match.
    InvalidSignature,
    /// Ticket endpoint kind did not match the requested kind.
    KindMismatch,
    /// Ticket `exp` timestamp has elapsed.
    Expired,
}

/// HMAC-SHA256 signer and verifier for `/media/` tickets.
#[derive(Clone)]
pub struct TicketSigner {
    key: Vec<u8>,
}

impl TicketSigner {
    /// Build a ticket signer from shared secret bytes (trimmed key >= 16 bytes).
    pub fn new(key: Vec<u8>) -> Result<Self, TicketError> {
        if key.len() < MIN_TICKET_KEY_LEN {
            return Err(TicketError::InvalidKey);
        }
        Ok(Self { key })
    }

    /// Mint a signed opaque ticket (`v1.<payload_b64url>.<sig_b64url>`).
    pub fn sign(&self, claims: &TicketClaims) -> Result<String, TicketError> {
        validate_claims_shape(claims)?;
        let payload_json = serde_json::to_vec(claims).map_err(|_| TicketError::Malformed)?;
        let payload_b64 = URL_SAFE_NO_PAD.encode(&payload_json);
        let mac = hmac_sha256(
            &self.key,
            &[TICKET_DOMAIN_SEPARATOR, payload_b64.as_bytes()],
        );
        let sig_b64 = URL_SAFE_NO_PAD.encode(mac);
        let token = format!("{TICKET_VERSION_PREFIX}.{payload_b64}.{sig_b64}");
        if token.len() > MAX_TICKET_LEN {
            return Err(TicketError::Malformed);
        }
        Ok(token)
    }

    /// Verify signature, structure, optional expected kind, and (optionally) expiration.
    pub fn verify(
        &self,
        raw_ticket: &str,
        expected_kind: Option<TicketKind>,
        allow_expired: bool,
    ) -> Result<TicketClaims, TicketError> {
        let now = OffsetDateTime::now_utc().unix_timestamp();
        self.verify_at(raw_ticket, expected_kind, allow_expired, now)
    }

    /// Deterministic verification against an explicit Unix timestamp in seconds.
    pub fn verify_at(
        &self,
        raw_ticket: &str,
        expected_kind: Option<TicketKind>,
        allow_expired: bool,
        now_unix: i64,
    ) -> Result<TicketClaims, TicketError> {
        if raw_ticket.is_empty()
            || raw_ticket.len() > MAX_TICKET_LEN
            || raw_ticket
                .chars()
                .any(|c| c.is_control() || c.is_whitespace())
        {
            return Err(TicketError::Malformed);
        }
        let mut parts = raw_ticket.split('.');
        let version = parts.next().ok_or(TicketError::Malformed)?;
        let payload_b64 = parts.next().ok_or(TicketError::Malformed)?;
        let sig_b64 = parts.next().ok_or(TicketError::Malformed)?;
        if parts.next().is_some()
            || version != TICKET_VERSION_PREFIX
            || payload_b64.is_empty()
            || sig_b64.is_empty()
        {
            return Err(TicketError::Malformed);
        }

        // Verify signature in constant time before decoding untrusted payload JSON.
        let sig_bytes = URL_SAFE_NO_PAD
            .decode(sig_b64)
            .map_err(|_| TicketError::Malformed)?;
        if sig_bytes.len() != 32 {
            return Err(TicketError::Malformed);
        }
        let expected_mac = hmac_sha256(
            &self.key,
            &[TICKET_DOMAIN_SEPARATOR, payload_b64.as_bytes()],
        );
        if expected_mac.ct_eq(sig_bytes.as_slice()).unwrap_u8() != 1 {
            return Err(TicketError::InvalidSignature);
        }

        let payload_bytes = URL_SAFE_NO_PAD
            .decode(payload_b64)
            .map_err(|_| TicketError::Malformed)?;
        let claims: TicketClaims =
            serde_json::from_slice(&payload_bytes).map_err(|_| TicketError::Malformed)?;
        validate_claims_shape(&claims)?;

        if expected_kind.is_some_and(|k| claims.k != k) {
            return Err(TicketError::KindMismatch);
        }
        if !allow_expired && claims.exp <= now_unix {
            return Err(TicketError::Expired);
        }
        Ok(claims)
    }
}

fn validate_claims_shape(claims: &TicketClaims) -> Result<(), TicketError> {
    if claims.v != 1 || claims.exp <= 0 {
        return Err(TicketError::Malformed);
    }
    if !is_valid_id(&claims.gid) || !is_valid_id(&claims.sid) {
        return Err(TicketError::Malformed);
    }
    Ok(())
}

fn is_valid_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_IDENTIFIER_LEN
        && !value.chars().any(|c| c.is_control() || c.is_whitespace())
}

/// Standard RFC 2104 HMAC-SHA256 over one or more message slices.
fn hmac_sha256(key: &[u8], chunks: &[&[u8]]) -> [u8; 32] {
    const BLOCK_LEN: usize = 64;
    let mut k_block = [0u8; BLOCK_LEN];
    if key.len() > BLOCK_LEN {
        let hashed = Sha256::digest(key);
        k_block[..32].copy_from_slice(&hashed);
    } else {
        k_block[..key.len()].copy_from_slice(key);
    }

    let mut ipad = [0x36u8; BLOCK_LEN];
    let mut opad = [0x5cu8; BLOCK_LEN];
    for i in 0..BLOCK_LEN {
        ipad[i] ^= k_block[i];
        opad[i] ^= k_block[i];
    }

    let mut inner = Sha256::new();
    inner.update(ipad);
    for chunk in chunks {
        inner.update(chunk);
    }
    let inner_hash = inner.finalize();

    let mut outer = Sha256::new();
    outer.update(opad);
    outer.update(inner_hash);
    let digest = outer.finalize();
    let mut out = [0u8; 32];
    out.copy_from_slice(&digest);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ticket_sign_verify_and_rfc2104_vector() {
        // RFC 4231 Test Case 2: key = "Jefe", data = "what do ya want for nothing?"
        let mac = hmac_sha256(b"Jefe", &[b"what do ya want for nothing?"]);
        assert_eq!(
            hex::encode(mac),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );

        let signer = TicketSigner::new(b"suyori-test-signing-key-32-bytes!".to_vec()).unwrap();
        let claims = TicketClaims {
            v: 1,
            gid: "grant-123".into(),
            sid: "session-456".into(),
            k: TicketKind::Stream,
            exp: 2_000_000_000,
            iat: Some(1_999_999_000),
        };
        let token = signer.sign(&claims).unwrap();
        assert!(token.starts_with("v1."));
        assert_eq!(
            signer
                .verify_at(&token, Some(TicketKind::Stream), false, 1_999_999_500)
                .unwrap(),
            claims
        );
        assert_eq!(
            signer.verify_at(&token, Some(TicketKind::Asset), false, 1_999_999_500),
            Err(TicketError::KindMismatch)
        );
        assert_eq!(
            signer.verify_at(&token, Some(TicketKind::Stream), false, 2_000_000_000),
            Err(TicketError::Expired)
        );
        assert_eq!(
            signer
                .verify_at(&token, Some(TicketKind::Stream), true, 2_000_000_000)
                .unwrap(),
            claims
        );
    }
}
