//! AES-256-GCM AEAD envelope encryption for stored tracker OAuth tokens,
//! SHA-256 token digests, CSPRNG token generation, and constant-time comparisons.

use aes_gcm::aead::{Aead, KeyInit, Payload};
use aes_gcm::{Aes256Gcm, Nonce};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use rand::RngCore;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

/// AES-256-GCM key wrapper derived deterministically from the operator's KEK material.
#[derive(Clone)]
pub struct SecretCipher {
    key: [u8; 32],
}

impl std::fmt::Debug for SecretCipher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SecretCipher([REDACTED])")
    }
}

impl SecretCipher {
    /// Derive a 256-bit AES-GCM key from raw KEK bytes via SHA-256.
    pub fn from_key_material(material: &[u8]) -> Self {
        let digest = Sha256::digest(material);
        let mut key = [0u8; 32];
        key.copy_from_slice(&digest);
        Self { key }
    }

    /// Encrypt `plaintext` with a fresh 96-bit CSPRNG nonce and associated data `aad`.
    pub fn encrypt(&self, plaintext: &[u8], aad: &[u8]) -> Result<(Vec<u8>, Vec<u8>), String> {
        let cipher = Aes256Gcm::new_from_slice(&self.key)
            .map_err(|err| format!("failed initializing AES-256-GCM cipher: {err}"))?;
        let mut nonce_bytes = [0u8; 12];
        rand::rngs::OsRng.fill_bytes(&mut nonce_bytes);
        let nonce = Nonce::from_slice(&nonce_bytes);
        let ciphertext = cipher
            .encrypt(
                nonce,
                Payload {
                    msg: plaintext,
                    aad,
                },
            )
            .map_err(|_| "AEAD encryption failed".to_string())?;
        Ok((ciphertext, nonce_bytes.to_vec()))
    }

    /// Decrypt `ciphertext` using `nonce_bytes` and associated data `aad`.
    pub fn decrypt(
        &self,
        ciphertext: &[u8],
        nonce_bytes: &[u8],
        aad: &[u8],
    ) -> Result<Vec<u8>, String> {
        if nonce_bytes.len() != 12 {
            return Err("invalid AEAD nonce length".into());
        }
        let cipher = Aes256Gcm::new_from_slice(&self.key)
            .map_err(|err| format!("failed initializing AES-256-GCM cipher: {err}"))?;
        let nonce = Nonce::from_slice(nonce_bytes);
        cipher
            .decrypt(
                nonce,
                Payload {
                    msg: ciphertext,
                    aad,
                },
            )
            .map_err(|_| "AEAD decryption failed (wrong key or tampered ciphertext)".to_string())
    }
}

/// Generate a cryptographically random URL-safe base64 token (`num_bytes` bytes of entropy).
pub fn generate_random_token(num_bytes: usize) -> String {
    let mut buf = vec![0u8; num_bytes.max(16)];
    rand::rngs::OsRng.fill_bytes(&mut buf);
    URL_SAFE_NO_PAD.encode(buf)
}

/// Compute SHA-256 digest of a bearer/session token for storage and lookup.
pub fn hash_token(token: &str) -> Vec<u8> {
    Sha256::digest(token.as_bytes()).to_vec()
}

/// Constant-time equality check for bearer secrets (e.g. inbound SCIM token).
pub fn constant_time_eq(a: &str, b: &str) -> bool {
    let a_bytes = a.as_bytes();
    let b_bytes = b.as_bytes();
    if a_bytes.len() != b_bytes.len() {
        return false;
    }
    bool::from(a_bytes.ct_eq(b_bytes))
}
