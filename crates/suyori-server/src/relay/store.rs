//! AEAD-encrypted relay grant persistence and cross-replica revocation log.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Row};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::store::{DataStore, SecretCipher};

use super::ticket::TicketKind;

/// Tracked upstream source session allocated by `RenewRelayGrant` so superseded,
/// CAS-losing, and torn-down sessions are released cleanly via `ReleaseSourceSession`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceSessionHandle {
    /// Source plugin ID owning `session_id`.
    pub plugin: String,
    /// Upstream source session ID returned by `ResolveStream`.
    pub session_id: String,
}

/// Sealed renewal recipe stored inside `relay_grants` so `RenewRelayGrant` can
/// transparently refresh expired or upstream-rejected grants without exposing
/// provider credentials to clients or `media-relay`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RenewalRecipe {
    /// Re-sign a storage item via `StoragePluginService.GetStorageDirectUrl`.
    Storage {
        /// Storage plugin ID.
        plugin: String,
        /// Storage item ID.
        item_id: String,
    },
    /// Re-resolve a source stream via `SourcePluginService.ResolveStream`.
    Source {
        /// Source plugin ID.
        plugin: String,
        /// Optional originating indexer plugin ID used to re-materialize `raw_payload` when omitted.
        #[serde(default)]
        indexer_plugin_id: Option<String>,
        /// JSON-encoded `ReleaseCandidate` message.
        candidate_json: String,
        /// Base64-encoded raw payload bytes (may be empty if `indexer_plugin_id` + `payload_uri` re-materializes).
        raw_payload_b64: String,
        /// Optional JSON-encoded `EpisodeRef` message.
        episode_json: Option<String>,
        /// Whether uncached acquisition was permitted.
        allow_uncached: bool,
    },
}

/// Generic destination safeguards stored alongside an authorized relay grant.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredDestinationPolicy {
    /// Permit private/loopback/link-local targets (internal storage/worker services).
    pub allow_private_networks: bool,
    /// Maximum HTTP 3xx redirects to follow.
    pub max_redirects: u32,
    /// Permit following redirects to a different host.
    pub allow_cross_host_redirects: bool,
    /// Require HTTPS on the upstream target and every redirect hop.
    pub require_tls: bool,
    /// Upstream connect/header timeout in milliseconds.
    pub upstream_timeout_ms: u32,
}

/// Resource limits stored alongside an authorized relay grant.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct StoredGrantLimits {
    /// Maximum concurrent in-flight HTTP requests for this grant/session.
    pub max_concurrent_streams: u32,
    /// Optional upper bound on total response bytes per request.
    pub max_response_bytes: Option<u64>,
    /// Optional bandwidth ceiling in bytes per second.
    pub max_bytes_per_second: Option<u64>,
}

/// AEAD-encrypted relay grant payload stored at rest in `relay_grants`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredRelayGrant {
    /// Upstream origin URL fetched exclusively by `media-relay`.
    pub upstream_url: String,
    /// Upstream headers attached only on the initial origin hop.
    pub upstream_headers: BTreeMap<String, String>,
    /// Optional fallback MIME type.
    pub content_type: Option<String>,
    /// Optional expected total content length in bytes.
    pub content_length: Option<u64>,
    /// Whether upstream supports HTTP byte-range requests.
    pub supports_byte_range: bool,
    /// Whether `RenewRelayGrant` may refresh this grant.
    pub renewable: bool,
    /// Per-grant resource bounds.
    pub limits: StoredGrantLimits,
    /// Generic SSRF/TLS/redirect policy.
    pub destination_policy: StoredDestinationPolicy,
    /// Optional upstream renewal recipe.
    pub renewal: Option<RenewalRecipe>,
    /// Upstream source session allocated on the latest renewal (released on turnover/teardown).
    #[serde(default)]
    pub active_source_session: Option<SourceSessionHandle>,
}

/// Unencrypted metadata columns for a `relay_grants` row.
#[derive(Debug, Clone)]
pub struct RelayGrantMeta {
    /// Stable opaque grant identifier.
    pub grant_id: String,
    /// Owning playback/transform session UUID.
    pub session_id: Uuid,
    /// Endpoint kind (`stream` or `asset`).
    pub kind: TicketKind,
    /// Monotonically increasing grant revision.
    pub revision: u64,
    /// Hard expiration instant.
    pub expires_at: OffsetDateTime,
    /// Set once this grant or its owning session has been revoked.
    pub revoked_at: Option<OffsetDateTime>,
}

/// Persisted revocation log record shared across Core replicas.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RevocationRecord {
    /// Monotonic global sequence number.
    pub sequence: u64,
    /// `"session_revoked"` or `"grant_revoked"`.
    pub kind: String,
    /// Revoked session ID (if any).
    pub session_id: String,
    /// Revoked grant ID (if any).
    pub grant_id: String,
    /// Non-sensitive diagnostic reason (`"session_stopped"`, `"failover"`, `"expired"`).
    pub reason: String,
    /// UTC emission timestamp.
    #[serde(with = "time::serde::rfc3339")]
    pub emitted_at: OffsetDateTime,
}

/// Outcome of querying missed revocation records for a reconnecting `media-relay` replica.
#[derive(Debug, Clone)]
pub enum ReplayOutcome {
    /// Ordered missed revocation events plus the current head sequence.
    Events {
        /// Missed events with `sequence > after_sequence`.
        events: Vec<RevocationRecord>,
        /// Current stream head sequence.
        head_sequence: u64,
    },
    /// Replica fell behind `replay_buffer_size`; must flush its entire grant cache.
    FullClear {
        /// Current stream head sequence.
        head_sequence: u64,
    },
}

#[cfg(test)]
#[derive(Debug, Clone)]
pub(crate) struct MemoryRelayGrant {
    pub meta: RelayGrantMeta,
    pub grant_aead: Vec<u8>,
    pub nonce: Vec<u8>,
}

fn grant_aad(grant_id: &str, session_id: Uuid, kind: TicketKind) -> Vec<u8> {
    format!("relay-grant:{grant_id}:{session_id}:{}", kind.as_str()).into_bytes()
}

fn seal_grant(
    cipher: &SecretCipher,
    grant_id: &str,
    session_id: Uuid,
    kind: TicketKind,
    payload: &StoredRelayGrant,
) -> Result<(Vec<u8>, Vec<u8>), String> {
    let raw = serde_json::to_vec(payload).map_err(|_| "relay grant serialization failed")?;
    cipher.encrypt(&raw, &grant_aad(grant_id, session_id, kind))
}

fn unseal_grant(
    cipher: &SecretCipher,
    meta: &RelayGrantMeta,
    aead: &[u8],
    nonce: &[u8],
) -> Result<StoredRelayGrant, String> {
    let raw = cipher.decrypt(
        aead,
        nonce,
        &grant_aad(&meta.grant_id, meta.session_id, meta.kind),
    )?;
    serde_json::from_slice(&raw).map_err(|_| "invalid relay grant payload".into())
}

impl DataStore {
    /// Persist a newly minted AEAD-encrypted relay grant.
    pub(crate) async fn insert_relay_grant(
        &self,
        meta: &RelayGrantMeta,
        payload: &StoredRelayGrant,
        cipher: &SecretCipher,
    ) -> Result<(), String> {
        let (aead, nonce) =
            seal_grant(cipher, &meta.grant_id, meta.session_id, meta.kind, payload)?;
        match self {
            Self::Postgres(pool) => {
                sqlx::query(
                    "INSERT INTO relay_grants
                        (grant_id, session_id, kind, revision, grant_aead, nonce, expires_at)
                     VALUES ($1, $2, $3, $4, $5, $6, $7)",
                )
                .bind(&meta.grant_id)
                .bind(meta.session_id)
                .bind(meta.kind.as_str())
                .bind(meta.revision as i64)
                .bind(aead)
                .bind(nonce)
                .bind(meta.expires_at)
                .execute(pool)
                .await
                .map_err(|_| "failed storing relay grant".to_owned())?;
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                lock.write().await.relay_grants.insert(
                    meta.grant_id.clone(),
                    MemoryRelayGrant {
                        meta: meta.clone(),
                        grant_aead: aead,
                        nonce,
                    },
                );
            }
        }
        Ok(())
    }

    /// Look up and decrypt a relay grant by `grant_id`.
    pub(crate) async fn get_relay_grant(
        &self,
        grant_id: &str,
        cipher: &SecretCipher,
    ) -> Result<Option<(RelayGrantMeta, StoredRelayGrant)>, String> {
        match self {
            Self::Postgres(pool) => {
                let row = sqlx::query(
                    "SELECT grant_id, session_id, kind, revision, grant_aead, nonce, expires_at, revoked_at
                     FROM relay_grants WHERE grant_id = $1",
                )
                .bind(grant_id)
                .fetch_optional(pool)
                .await
                .map_err(|_| "failed reading relay grant".to_owned())?;
                let Some(row) = row else {
                    return Ok(None);
                };
                let kind_raw: String = row.try_get("kind").map_err(|_| "invalid grant kind")?;
                let kind = TicketKind::parse(&kind_raw).ok_or("unknown grant kind")?;
                let rev: i64 = row
                    .try_get("revision")
                    .map_err(|_| "invalid grant revision")?;
                let meta = RelayGrantMeta {
                    grant_id: row.try_get("grant_id").map_err(|_| "missing grant_id")?,
                    session_id: row
                        .try_get("session_id")
                        .map_err(|_| "missing session_id")?,
                    kind,
                    revision: u64::try_from(rev).unwrap_or(1),
                    expires_at: row
                        .try_get("expires_at")
                        .map_err(|_| "missing expires_at")?,
                    revoked_at: row
                        .try_get("revoked_at")
                        .map_err(|_| "invalid revoked_at")?,
                };
                let aead: Vec<u8> = row
                    .try_get("grant_aead")
                    .map_err(|_| "missing grant_aead")?;
                let nonce: Vec<u8> = row.try_get("nonce").map_err(|_| "missing nonce")?;
                let payload = unseal_grant(cipher, &meta, &aead, &nonce)?;
                Ok(Some((meta, payload)))
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let guard = lock.read().await;
                let Some(entry) = guard.relay_grants.get(grant_id) else {
                    return Ok(None);
                };
                let payload = unseal_grant(cipher, &entry.meta, &entry.grant_aead, &entry.nonce)?;
                Ok(Some((entry.meta.clone(), payload)))
            }
        }
    }

    /// Atomically update a renewed grant using optimistic revision CAS so concurrent
    /// renewals never clobber a newer revision. Returns `Ok(Some(new_revision))` on success,
    /// or `Ok(None)` if a concurrent renewal or revocation changed the row first.
    pub(crate) async fn update_renewed_relay_grant(
        &self,
        meta: &RelayGrantMeta,
        expected_revision: u64,
        payload: &StoredRelayGrant,
        new_expires_at: OffsetDateTime,
        cipher: &SecretCipher,
    ) -> Result<Option<u64>, String> {
        let next_revision = expected_revision.saturating_add(1);
        let (aead, nonce) =
            seal_grant(cipher, &meta.grant_id, meta.session_id, meta.kind, payload)?;
        match self {
            Self::Postgres(pool) => {
                let result = sqlx::query(
                    "UPDATE relay_grants
                     SET revision = $2, grant_aead = $3, nonce = $4, expires_at = $5
                     WHERE grant_id = $1 AND revision = $6 AND revoked_at IS NULL",
                )
                .bind(&meta.grant_id)
                .bind(next_revision as i64)
                .bind(aead)
                .bind(nonce)
                .bind(new_expires_at)
                .bind(expected_revision as i64)
                .execute(pool)
                .await
                .map_err(|_| "failed updating renewed relay grant".to_owned())?;
                Ok((result.rows_affected() == 1).then_some(next_revision))
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let mut guard = lock.write().await;
                let Some(entry) = guard.relay_grants.get_mut(&meta.grant_id) else {
                    return Ok(None);
                };
                if entry.meta.revoked_at.is_some() || entry.meta.revision != expected_revision {
                    return Ok(None);
                }
                entry.meta.revision = next_revision;
                entry.meta.expires_at = new_expires_at;
                entry.grant_aead = aead;
                entry.nonce = nonce;
                Ok(Some(next_revision))
            }
        }
    }

    /// Verify whether the owning playback session is still active (not stopped or expired).
    pub(crate) async fn is_playback_session_live(&self, session_id: Uuid) -> Result<bool, String> {
        match self {
            Self::Postgres(pool) => {
                let exists: bool = sqlx::query_scalar(
                    "SELECT EXISTS (
                        SELECT 1 FROM playback_sessions
                        WHERE session_id = $1 AND expires_at > NOW() AND stopping_until IS NULL
                    )",
                )
                .bind(session_id)
                .fetch_one(pool)
                .await
                .map_err(|_| "playback session liveness check failed".to_owned())?;
                Ok(exists)
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let guard = lock.read().await;
                Ok(guard
                    .playback_sessions
                    .get(&session_id)
                    .is_some_and(|s| s.is_live()))
            }
        }
    }

    /// Revoke all grants belonging to `session_id` and append a monotonic revocation event.
    pub(crate) async fn revoke_relay_session(
        &self,
        session_id: Uuid,
        reason: &str,
    ) -> Result<RevocationRecord, String> {
        let sid = session_id.to_string();
        match self {
            Self::Postgres(pool) => {
                let mut tx = pool
                    .begin()
                    .await
                    .map_err(|_| "cannot begin relay revocation")?;
                sqlx::query(
                    "UPDATE relay_grants SET revoked_at = NOW()
                     WHERE session_id = $1 AND revoked_at IS NULL",
                )
                .bind(session_id)
                .execute(&mut *tx)
                .await
                .map_err(|_| "failed revoking session relay grants")?;
                let row = sqlx::query(
                    "INSERT INTO relay_revocations (kind, session_id, grant_id, reason)
                     VALUES ('session_revoked', $1, '', $2)
                     RETURNING sequence, kind, session_id, grant_id, reason, emitted_at",
                )
                .bind(&sid)
                .bind(reason)
                .fetch_one(&mut *tx)
                .await
                .map_err(|_| "failed appending session revocation event")?;
                tx.commit()
                    .await
                    .map_err(|_| "failed committing session revocation")?;
                revocation_from_row(&row)
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let mut guard = lock.write().await;
                let now = OffsetDateTime::now_utc();
                for entry in guard.relay_grants.values_mut() {
                    if entry.meta.session_id == session_id && entry.meta.revoked_at.is_none() {
                        entry.meta.revoked_at = Some(now);
                    }
                }
                guard.relay_revocation_seq = guard.relay_revocation_seq.saturating_add(1);
                let rec = RevocationRecord {
                    sequence: guard.relay_revocation_seq,
                    kind: "session_revoked".into(),
                    session_id: sid,
                    grant_id: String::new(),
                    reason: reason.to_owned(),
                    emitted_at: now,
                };
                guard.relay_revocations.push_back(rec.clone());
                Ok(rec)
            }
        }
    }

    /// Revoke a single grant by `grant_id` and append a monotonic revocation event.
    pub(crate) async fn revoke_relay_grant(
        &self,
        grant_id: &str,
        session_id: Option<Uuid>,
        reason: &str,
    ) -> Result<RevocationRecord, String> {
        let sid = session_id.map(|id| id.to_string()).unwrap_or_default();
        match self {
            Self::Postgres(pool) => {
                let mut tx = pool
                    .begin()
                    .await
                    .map_err(|_| "cannot begin relay grant revocation")?;
                sqlx::query(
                    "UPDATE relay_grants SET revoked_at = NOW()
                     WHERE grant_id = $1 AND revoked_at IS NULL",
                )
                .bind(grant_id)
                .execute(&mut *tx)
                .await
                .map_err(|_| "failed revoking relay grant")?;
                let row = sqlx::query(
                    "INSERT INTO relay_revocations (kind, session_id, grant_id, reason)
                     VALUES ('grant_revoked', $1, $2, $3)
                     RETURNING sequence, kind, session_id, grant_id, reason, emitted_at",
                )
                .bind(&sid)
                .bind(grant_id)
                .bind(reason)
                .fetch_one(&mut *tx)
                .await
                .map_err(|_| "failed appending grant revocation event")?;
                tx.commit()
                    .await
                    .map_err(|_| "failed committing grant revocation")?;
                revocation_from_row(&row)
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let mut guard = lock.write().await;
                let now = OffsetDateTime::now_utc();
                if let Some(entry) = guard.relay_grants.get_mut(grant_id)
                    && entry.meta.revoked_at.is_none()
                {
                    entry.meta.revoked_at = Some(now);
                }
                guard.relay_revocation_seq = guard.relay_revocation_seq.saturating_add(1);
                let rec = RevocationRecord {
                    sequence: guard.relay_revocation_seq,
                    kind: "grant_revoked".into(),
                    session_id: sid,
                    grant_id: grant_id.to_owned(),
                    reason: reason.to_owned(),
                    emitted_at: now,
                };
                guard.relay_revocations.push_back(rec.clone());
                Ok(rec)
            }
        }
    }

    /// Return all renewed upstream source session handles attached to grants for `session_id`
    /// so session teardown releases them cleanly via `ReleaseSourceSession`.
    pub(crate) async fn list_session_source_handles(
        &self,
        session_id: Uuid,
        cipher: &SecretCipher,
    ) -> Result<Vec<SourceSessionHandle>, String> {
        let mut handles = Vec::new();
        match self {
            Self::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT grant_id, session_id, kind, revision, grant_aead, nonce, expires_at, revoked_at
                     FROM relay_grants WHERE session_id = $1",
                )
                .bind(session_id)
                .fetch_all(pool)
                .await
                .map_err(|_| "failed listing session relay grants".to_owned())?;
                for row in rows {
                    let kind_raw: String = row.try_get("kind").map_err(|_| "invalid grant kind")?;
                    let Some(kind) = TicketKind::parse(&kind_raw) else {
                        continue;
                    };
                    let rev: i64 = row.try_get("revision").unwrap_or(1);
                    let meta = RelayGrantMeta {
                        grant_id: row.try_get("grant_id").map_err(|_| "missing grant_id")?,
                        session_id,
                        kind,
                        revision: u64::try_from(rev).unwrap_or(1),
                        expires_at: row
                            .try_get("expires_at")
                            .map_err(|_| "missing expires_at")?,
                        revoked_at: row.try_get("revoked_at").unwrap_or(None),
                    };
                    let aead: Vec<u8> = row
                        .try_get("grant_aead")
                        .map_err(|_| "missing grant_aead")?;
                    let nonce: Vec<u8> = row.try_get("nonce").map_err(|_| "missing nonce")?;
                    if let Ok(payload) = unseal_grant(cipher, &meta, &aead, &nonce)
                        && let Some(handle) = payload.active_source_session
                        && !handles.contains(&handle)
                    {
                        handles.push(handle);
                    }
                }
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let guard = lock.read().await;
                for entry in guard.relay_grants.values() {
                    if entry.meta.session_id == session_id
                        && let Ok(payload) =
                            unseal_grant(cipher, &entry.meta, &entry.grant_aead, &entry.nonce)
                        && let Some(handle) = payload.active_source_session
                        && !handles.contains(&handle)
                    {
                        handles.push(handle);
                    }
                }
            }
        }
        Ok(handles)
    }

    /// Fetch the current monotonic revocation sequence head (0 when empty).
    pub(crate) async fn relay_revocation_head(&self) -> Result<u64, String> {
        match self {
            Self::Postgres(pool) => {
                let head: Option<i64> =
                    sqlx::query_scalar("SELECT MAX(sequence) FROM relay_revocations")
                        .fetch_one(pool)
                        .await
                        .map_err(|_| "failed reading relay revocation head")?;
                Ok(head.and_then(|v| u64::try_from(v).ok()).unwrap_or(0))
            }
            #[cfg(test)]
            Self::Memory(lock) => Ok(lock.read().await.relay_revocation_seq),
        }
    }

    /// Fetch missed revocation events after `after_sequence`, or signal `FullClear`
    /// if the replica fell behind `replay_buffer_size`.
    pub(crate) async fn relay_revocations_since(
        &self,
        after_sequence: u64,
        replay_buffer_size: usize,
    ) -> Result<ReplayOutcome, String> {
        let limit = replay_buffer_size.max(64);
        match self {
            Self::Postgres(pool) => {
                let stats = sqlx::query(
                    "SELECT MIN(sequence) AS min_seq, MAX(sequence) AS max_seq
                     FROM relay_revocations",
                )
                .fetch_one(pool)
                .await
                .map_err(|_| "failed reading relay revocation bounds")?;
                let min_seq: Option<i64> = stats.try_get("min_seq").unwrap_or(None);
                let max_seq: Option<i64> = stats.try_get("max_seq").unwrap_or(None);
                let head = max_seq.and_then(|v| u64::try_from(v).ok()).unwrap_or(0);
                if after_sequence == 0 || head <= after_sequence {
                    return Ok(ReplayOutcome::Events {
                        events: Vec::new(),
                        head_sequence: head,
                    });
                }
                if let Some(min_val) = min_seq.and_then(|v| u64::try_from(v).ok())
                    && min_val > after_sequence.saturating_add(1)
                {
                    return Ok(ReplayOutcome::FullClear {
                        head_sequence: head,
                    });
                }
                let rows = sqlx::query(
                    "SELECT sequence, kind, session_id, grant_id, reason, emitted_at
                     FROM relay_revocations
                     WHERE sequence > $1
                     ORDER BY sequence ASC
                     LIMIT $2",
                )
                .bind(after_sequence as i64)
                .bind((limit + 1) as i64)
                .fetch_all(pool)
                .await
                .map_err(|_| "failed reading relay revocations")?;
                if rows.len() > limit {
                    return Ok(ReplayOutcome::FullClear {
                        head_sequence: head,
                    });
                }
                let events = rows
                    .iter()
                    .map(revocation_from_row)
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(ReplayOutcome::Events {
                    events,
                    head_sequence: head,
                })
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let guard = lock.read().await;
                let head = guard.relay_revocation_seq;
                if after_sequence == 0 || head <= after_sequence {
                    return Ok(ReplayOutcome::Events {
                        events: Vec::new(),
                        head_sequence: head,
                    });
                }
                if let Some(oldest) = guard.relay_revocations.front()
                    && oldest.sequence > after_sequence.saturating_add(1)
                {
                    return Ok(ReplayOutcome::FullClear {
                        head_sequence: head,
                    });
                }
                let events: Vec<RevocationRecord> = guard
                    .relay_revocations
                    .iter()
                    .filter(|r| r.sequence > after_sequence)
                    .cloned()
                    .collect();
                if events.len() > limit {
                    return Ok(ReplayOutcome::FullClear {
                        head_sequence: head,
                    });
                }
                Ok(ReplayOutcome::Events {
                    events,
                    head_sequence: head,
                })
            }
        }
    }
}

/// Prune expired/revoked `relay_grants` and cap `relay_revocations` to `replay_buffer_size`.
pub(crate) async fn prune_relay_tables(
    pool: &PgPool,
    replay_buffer_size: usize,
) -> Result<(), &'static str> {
    sqlx::query(
        "DELETE FROM relay_grants WHERE ctid IN (
            SELECT ctid FROM relay_grants
            WHERE expires_at <= NOW() - INTERVAL '1 hour'
               OR revoked_at <= NOW() - INTERVAL '1 hour'
            LIMIT 1000 FOR UPDATE SKIP LOCKED
        )",
    )
    .execute(pool)
    .await
    .map_err(|_| "relay grant pruning failed")?;

    let keep = replay_buffer_size.max(64) as i64;
    sqlx::query(
        "DELETE FROM relay_revocations
         WHERE sequence < COALESCE(
             (SELECT sequence FROM relay_revocations ORDER BY sequence DESC OFFSET $1 LIMIT 1),
             0
         )",
    )
    .bind(keep)
    .execute(pool)
    .await
    .map_err(|_| "relay revocation pruning failed")?;
    Ok(())
}

fn revocation_from_row(row: &sqlx::postgres::PgRow) -> Result<RevocationRecord, String> {
    let seq: i64 = row
        .try_get("sequence")
        .map_err(|_| "invalid revocation sequence")?;
    Ok(RevocationRecord {
        sequence: u64::try_from(seq).unwrap_or(0),
        kind: row.try_get("kind").map_err(|_| "missing revocation kind")?,
        session_id: row
            .try_get("session_id")
            .map_err(|_| "missing revocation session_id")?,
        grant_id: row
            .try_get("grant_id")
            .map_err(|_| "missing revocation grant_id")?,
        reason: row
            .try_get("reason")
            .map_err(|_| "missing revocation reason")?,
        emitted_at: row
            .try_get("emitted_at")
            .map_err(|_| "missing revocation emitted_at")?,
    })
}
