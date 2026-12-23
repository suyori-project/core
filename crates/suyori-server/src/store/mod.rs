//! Authoritative persistence layer backed by PostgreSQL (`DataStore::Postgres`),
//! with an explicit in-memory implementation reserved strictly for unit tests.

pub(crate) mod acquisition_pg;
pub(crate) mod catalog_pg;
mod conflicts;
pub mod crypto;
pub mod library_pg;
pub(crate) mod library_write;
pub mod media_pg;
pub mod oauth_state_pg;
pub(crate) mod playback_pg;
pub(crate) mod presence_pg;
pub mod profiles_pg;
pub(crate) mod progress_pg;
pub(crate) mod reconcile_pg;
mod rooms_pg;
mod rotation;
pub mod runtime_pg;
pub(crate) mod scim_pg;
mod sessions_pg;
pub mod sync_pg;
mod tracker_links_pg;
pub mod users_pg;

use std::collections::BTreeSet;
#[cfg(test)]
use std::collections::{BTreeMap, HashMap, VecDeque};
#[cfg(test)]
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use sqlx::PgPool;
#[cfg(test)]
use suyori_domain::playback::FallbackTraceRecord;
#[cfg(test)]
use suyori_domain::smart_view::InMemoryDataset;
use suyori_domain::sync::LibraryEntryState;
#[cfg(test)]
use suyori_domain::watch_together::WatchTogetherRoomState;
use time::OffsetDateTime;
#[cfg(test)]
use tokio::sync::RwLock;
use uuid::Uuid;

pub use crypto::{SecretCipher, constant_time_eq, generate_random_token, hash_token};
pub use progress_pg::{EntryPlaybackProgress, PlaybackResumeRecord};

/// Persistent authenticated user identity record.
#[derive(Debug, Clone)]
pub struct UserRecord {
    /// Internal stable user UUIDv7.
    pub user_id: Uuid,
    /// Identity plugin ID (`identity_oidc`, etc.).
    pub identity_plugin_id: String,
    /// External provider subject (`sub`).
    pub external_subject: String,
    /// Preferred username.
    pub username: String,
    /// Display name.
    pub display_name: String,
    /// Email address if available.
    pub email: String,
    /// Whether the account is active (deactivated via SCIM blocks login/sessions).
    pub active: bool,
    /// Resolved RBAC role names.
    pub roles: BTreeSet<String>,
}

#[cfg(test)]
use sessions_pg::SessionRecord;
pub(crate) use sessions_pg::{Credential, NewSession, SessionGrants};

/// Pending OIDC PKCE + nonce login state (single-use).
#[derive(Debug, Clone)]
pub struct OidcAuthState {
    /// Random state string sent to OIDC provider.
    pub state: String,
    /// Target identity plugin ID.
    pub plugin_id: String,
    /// Server-generated nonce validated against `id_token.nonce`.
    pub nonce: String,
    /// Bound redirect URI.
    pub redirect_uri: String,
    /// Bound PKCE code challenge.
    pub code_challenge: String,
    /// State expiration timestamp.
    pub expires_at: OffsetDateTime,
}

/// Pending profile tracker OAuth state (single-use).
#[derive(Debug, Clone)]
pub struct TrackerOAuthState {
    /// One-way digest of the random state sent to the client.
    pub state: String,
    /// Owning profile UUID.
    pub profile_id: Uuid,
    /// Owning user UUID.
    pub user_id: Uuid,
    /// Target library plugin ID.
    pub plugin_id: String,
    /// Bound redirect URI.
    pub redirect_uri: String,
    /// Encrypted per-flow verifier, including the authentication tag.
    pub flow_ciphertext: Vec<u8>,
    /// Unique AEAD nonce for the verifier.
    pub flow_nonce: Vec<u8>,
    /// Expiration timestamp.
    pub expires_at: OffsetDateTime,
}

/// How this profile starts playback.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StreamSelection {
    /// Resolve the highest-ranked option immediately.
    #[default]
    AutoBest,
    /// Show available options first.
    AlwaysChoose,
}

/// Profile record managed by core (1 User -> 1-to-N Profiles).
#[derive(Debug, Clone)]
pub struct ProfileRecord {
    /// Profile UUIDv7.
    pub profile_id: Uuid,
    /// Owning User UUID.
    pub user_id: Uuid,
    /// Display name.
    pub name: String,
    /// True if default profile for this user.
    pub is_default: bool,
    /// Optional browsing default, independent of the playback preferences.
    pub default_domain: Option<suyori_domain::media::MediaDomain>,
    /// RBAC roles resolved from the owning user.
    pub roles: BTreeSet<String>,
    /// Personal playback preferences.
    pub preferred_audio_languages: Vec<String>,
    /// Preferred subtitle languages.
    pub preferred_subtitle_languages: Vec<String>,
    /// Auto-skip intro segments when available.
    pub auto_skip_intro: bool,
    /// Auto-skip outro segments when available.
    pub auto_skip_outro: bool,
    /// Prefer original audio track.
    pub prefer_original_audio: bool,
    /// How to select a stream for this profile.
    pub stream_selection_mode: StreamSelection,
    /// Explicit playback sharing destination selected by this profile's owner.
    pub presence_plugin_id: Option<String>,
    /// Linked external trackers summary (tokens are never exposed).
    pub tracker_links: Vec<TrackerLinkInfo>,
}

/// Summary metadata for a profile's linked external tracker.
#[derive(Debug, Clone)]
pub struct TrackerLinkInfo {
    /// Target `library` plugin ID.
    pub plugin_id: String,
    /// Account display handle on remote tracker.
    pub account_handle: String,
    /// True if managed via declarative operator config rather than user OAuth.
    pub declaratively_managed: bool,
    /// Last successful sync timestamp.
    pub last_synced_at: Option<OffsetDateTime>,
}

/// Full encrypted tracker link record including AEAD ciphertext & watermark.
#[derive(Debug, Clone)]
pub struct StoredTrackerLink {
    /// Owning profile UUID.
    pub profile_id: Uuid,
    /// Library plugin ID.
    pub plugin_id: String,
    /// Account handle.
    pub account_handle: String,
    /// AEAD-encrypted JSON [`TrackerTokenSecret`].
    pub encrypted_tokens_aead: Vec<u8>,
    /// 12-byte AES-256-GCM nonce.
    pub aead_nonce: Vec<u8>,
    /// Whether declaratively managed.
    pub declaratively_managed: bool,
    /// Optional incremental sync watermark.
    pub last_watermark: Option<String>,
    /// Optional last successful sync timestamp.
    pub last_synced_at: Option<OffsetDateTime>,
}

/// Plaintext OAuth credentials serialized before AEAD encryption (never persisted in plaintext).
#[derive(Clone, Serialize, Deserialize)]
pub struct TrackerTokenSecret {
    /// Exact callback registered during linking, also needed to rotate some grants.
    #[serde(default)]
    pub redirect_uri: String,
    /// Access token issued by external tracker.
    pub access_token: String,
    /// Optional refresh token.
    #[serde(default)]
    pub refresh_token: Option<String>,
    /// Optional Unix expiration seconds.
    #[serde(default)]
    pub expires_at_unix: Option<i64>,
}

/// Stored 3-way sync baseline snapshot for `(profile_id, plugin_id, canonical_media_id)`.
#[derive(Debug, Clone)]
pub struct SyncSnapshotRecord {
    /// Profile UUID.
    pub profile_id: Uuid,
    /// Library plugin ID.
    pub plugin_id: String,
    /// Canonical media UUID.
    pub canonical_media_id: Uuid,
    /// Remote tracker's entry ID (needed for remote deletion).
    pub remote_entry_id: String,
    /// Baseline library entry state at last convergence.
    pub state: LibraryEntryState,
    /// Timestamp when snapshot was recorded.
    pub synced_at: OffsetDateTime,
}

/// Stored open sync conflict surfaced to both Profile owners and read-only `OpsService`.
#[derive(Debug, Clone)]
pub struct OpenSyncConflict {
    /// Conflict UUIDv7.
    pub conflict_id: Uuid,
    /// Profile UUID.
    pub profile_id: Uuid,
    /// Canonical media UUID.
    pub canonical_media_id: Uuid,
    /// Source library plugin ID.
    pub plugin_id: String,
    /// Conflicting field name.
    pub field_name: String,
    /// Local canonical value.
    pub local_value: String,
    /// Remote tracker value.
    pub remote_value: String,
    /// Detection timestamp.
    pub detected_at: OffsetDateTime,
}

/// Watched episode progress state.
#[derive(Debug, Clone)]
pub struct WatchedEpisodeRecord {
    /// Profile UUID.
    pub profile_id: Uuid,
    /// Canonical media UUID.
    pub canonical_media_id: Uuid,
    /// Canonical episode UUID.
    pub canonical_episode_id: Uuid,
    /// Last playback position in seconds.
    pub position_seconds: f64,
    /// Known episode duration in seconds.
    pub duration_seconds: f64,
    /// True once episode met completion threshold or was manually marked watched.
    pub completed: bool,
    /// Timestamp when last updated.
    pub watched_at: OffsetDateTime,
}

/// Playback preferences JSON stored inside `profiles.playback_prefs_json`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(crate) struct PlaybackPrefsJson {
    #[serde(default)]
    pub preferred_audio_languages: Vec<String>,
    #[serde(default)]
    pub preferred_subtitle_languages: Vec<String>,
    #[serde(default)]
    pub auto_skip_intro: bool,
    #[serde(default)]
    pub auto_skip_outro: bool,
    #[serde(default)]
    pub prefer_original_audio: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream_selection_mode: Option<StreamSelection>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub presence_plugin_id: Option<String>,
}

#[cfg(test)]
/// Unit-test-only in-memory store (never silently used when PostgreSQL is configured).
#[derive(Debug, Default)]
pub struct RuntimeStore {
    /// Canonical media + library dataset.
    pub dataset: InMemoryDataset,
    /// Per-field episode metadata origins for the reference store.
    pub(crate) episode_fields: HashMap<Uuid, std::collections::BTreeMap<String, String>>,
    /// Ingestion provenance for isolated store tests.
    pub(crate) metadata: HashMap<Uuid, media_pg::MetadataRecord>,
    /// Watched episodes keyed by `(profile_id, canonical_episode_id)`.
    pub watched_episodes: HashMap<(Uuid, Uuid), WatchedEpisodeRecord>,
    /// Title-level playback progress keyed by `(profile_id, canonical_media_id)`.
    pub playback_progress: HashMap<(Uuid, Uuid), PlaybackResumeRecord>,
    /// Users keyed by `user_id`.
    pub users: BTreeMap<Uuid, UserRecord>,
    /// Sessions keyed by `session_id`.
    sessions: BTreeMap<Uuid, SessionRecord>,
    /// Pending OIDC auth states keyed by `state`.
    pub oidc_auth_states: HashMap<String, OidcAuthState>,
    /// Pending tracker OAuth states keyed by `state`.
    pub tracker_oauth_states: HashMap<String, TrackerOAuthState>,
    /// Profiles keyed by `profile_id`.
    pub profiles: BTreeMap<Uuid, ProfileRecord>,
    /// Encrypted tracker links keyed by `(profile_id, plugin_id)`.
    pub tracker_links: HashMap<(Uuid, String), StoredTrackerLink>,
    /// 3-way sync snapshots keyed by `(profile_id, plugin_id, canonical_media_id)`.
    pub sync_snapshots: HashMap<(Uuid, String, Uuid), SyncSnapshotRecord>,
    /// Open sync conflicts keyed by `conflict_id`.
    pub open_conflicts: BTreeMap<Uuid, OpenSyncConflict>,
    /// Active Watch Together rooms keyed by `room_id`.
    pub watch_together_rooms: HashMap<Uuid, WatchTogetherRoomState>,
    pub(crate) playback_sessions: HashMap<Uuid, playback_pg::MemorySession>,
    pub(crate) relay_grants: HashMap<String, crate::relay::store::MemoryRelayGrant>,
    pub(crate) relay_revocations: VecDeque<crate::relay::store::RevocationRecord>,
    pub(crate) relay_revocation_seq: u64,
    /// Recent playback negotiation fallback traces.
    pub playback_traces: VecDeque<FallbackTraceRecord>,
    /// Processed mutation idempotency keys.
    pub seen_idempotency_keys: BTreeSet<String>,
}

/// Unified authoritative data store (`Postgres` in production, `Memory` for unit tests).
#[derive(Clone)]
pub enum DataStore {
    /// Authoritative PostgreSQL persistence.
    Postgres(PgPool),
    #[cfg(test)]
    /// In-memory store strictly for unit tests with `ha_mode: false`.
    Memory(Arc<RwLock<RuntimeStore>>),
}

impl DataStore {
    /// Construct a PostgreSQL-backed store.
    pub fn postgres(pool: PgPool) -> Self {
        Self::Postgres(pool)
    }

    #[cfg(test)]
    /// Construct an in-memory unit-test store.
    pub fn memory() -> Self {
        #[cfg(test)]
        Self::Memory(Arc::new(RwLock::new(RuntimeStore::default())))
    }

    /// Return the underlying `PgPool` if PostgreSQL-backed.
    pub fn pg_pool(&self) -> Option<&PgPool> {
        match self {
            Self::Postgres(pool) => Some(pool),
            #[cfg(test)]
            Self::Memory(_) => None,
        }
    }

    /// Verify live database readiness (`SELECT 1` on PostgreSQL; always true in memory tests).
    pub async fn ping(&self) -> Result<(), String> {
        match self {
            Self::Postgres(pool) => sqlx::query("SELECT 1")
                .execute(pool)
                .await
                .map(|_| ())
                .map_err(|err| format!("PostgreSQL readiness check failed: {err}")),
            #[cfg(test)]
            Self::Memory(_) => Ok(()),
        }
    }
}
