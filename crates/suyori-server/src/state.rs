//! Shared runtime state for `suyori-core`, wiring validated declarative config,
//! presentation bundles, infrastructure backends, plugin registry, and canonical state.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::path::Path;
use std::sync::Arc;

use sqlx::PgPool;
use suyori_config::{
    CatalogBundle, CatalogDefinition, ConfigError, EffectiveConfig, LayoutDefinition, ShelfBundle,
    ShelfPolicy, SmartViewBundle, SmartViewDefinition,
};
use suyori_domain::media::{CanonicalEpisode, CanonicalMedia};
use suyori_domain::playback::FallbackTraceRecord;
use suyori_domain::smart_view::InMemoryDataset;
use suyori_domain::sync::LibraryEntryState;
use suyori_domain::watch_together::WatchTogetherRoomState;
use suyori_infra::memory::{
    InMemoryCache, InMemoryClientTransport, InMemoryEventBus, InMemoryLeaseCoordinator,
    InMemoryOutbox, InMemoryPresenceStore,
};
use suyori_infra::{
    BackendCapabilities, ClientTransport, DistributedCache, EventBus, LeaseCoordinator,
    OutboxQueue, PresenceStore, verify_ha_capabilities,
};
use time::OffsetDateTime;
use tokio::sync::RwLock;
use uuid::Uuid;

use crate::metrics::MetricsRegistry;
use crate::registry::PluginRegistry;

const MAX_STORED_TRACES: usize = 256;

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
    /// RBAC roles resolved from identity provider claims.
    pub roles: BTreeSet<String>,
    /// Personal playback preferences (user-configurable).
    pub preferred_audio_languages: Vec<String>,
    /// Preferred subtitle languages.
    pub preferred_subtitle_languages: Vec<String>,
    /// Auto-skip intro segments when available.
    pub auto_skip_intro: bool,
    /// Auto-skip outro segments when available.
    pub auto_skip_outro: bool,
    /// Prefer original audio track.
    pub prefer_original_audio: bool,
    /// Linked external trackers summary (tokens are never stored in plain text).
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

/// Loaded presentation bundles (Catalogs, SmartViews, Shelves).
#[derive(Debug, Clone)]
pub struct LoadedPresentation {
    /// Raw catalog definitions keyed by ID.
    pub catalogs: BTreeMap<String, CatalogDefinition>,
    /// SmartView AST definitions keyed by ID.
    pub smart_views: BTreeMap<String, SmartViewDefinition>,
    /// Placement layouts keyed by placement name (`home`, `anime_home`, etc.).
    pub layouts: BTreeMap<String, LayoutDefinition>,
    /// Operator shelf override policy.
    pub shelf_policy: ShelfPolicy,
}

impl Default for LoadedPresentation {
    fn default() -> Self {
        Self {
            catalogs: BTreeMap::new(),
            smart_views: BTreeMap::new(),
            layouts: BTreeMap::new(),
            shelf_policy: ShelfPolicy {
                allow_profile_overrides: true,
                locked_shelf_ids: Vec::new(),
            },
        }
    }
}

impl LoadedPresentation {
    /// Load and JSON-Schema validate every presentation YAML bundle referenced in config.
    pub fn load_from_paths(
        base_dir: &Path,
        catalog_files: &[String],
        smart_view_files: &[String],
        shelf_files: &[String],
    ) -> Result<Self, ConfigError> {
        let mut loaded = Self::default();

        for rel in catalog_files {
            let full = resolve_path(base_dir, rel);
            let raw = std::fs::read_to_string(&full).map_err(|source| ConfigError::Io {
                path: full.display().to_string(),
                source,
            })?;
            let bundle = CatalogBundle::from_yaml_str(&raw)?;
            for cat in bundle.catalogs {
                loaded.catalogs.insert(cat.id.clone(), cat);
            }
        }

        for rel in smart_view_files {
            let full = resolve_path(base_dir, rel);
            let raw = std::fs::read_to_string(&full).map_err(|source| ConfigError::Io {
                path: full.display().to_string(),
                source,
            })?;
            let bundle = SmartViewBundle::from_yaml_str(&raw)?;
            for view in bundle.views {
                loaded.smart_views.insert(view.id.clone(), view);
            }
        }

        for rel in shelf_files {
            let full = resolve_path(base_dir, rel);
            let raw = std::fs::read_to_string(&full).map_err(|source| ConfigError::Io {
                path: full.display().to_string(),
                source,
            })?;
            let bundle = ShelfBundle::from_yaml_str(&raw)?;
            loaded.shelf_policy = bundle.policy;
            for layout in bundle.layouts {
                loaded.layouts.insert(layout.placement.clone(), layout);
            }
        }

        Ok(loaded)
    }
}

fn resolve_path(base_dir: &Path, path_str: &str) -> std::path::PathBuf {
    let p = Path::new(path_str);
    if p.is_absolute() {
        p.to_path_buf()
    } else {
        base_dir.join(p)
    }
}

/// Mutable runtime data store (authoritative in-memory store for single-node/tests,
/// paired with PostgreSQL pool when connected).
#[derive(Debug, Default)]
pub struct RuntimeStore {
    /// Canonical media + library dataset evaluated by SmartViews and Shelves.
    pub dataset: InMemoryDataset,
    /// Canonical episodes keyed by `canonical_media_id`.
    pub episodes_by_media: HashMap<Uuid, Vec<CanonicalEpisode>>,
    /// Watched episode sets keyed by `(profile_id, canonical_media_id)`.
    pub watched_episodes: HashMap<(Uuid, Uuid), BTreeSet<Uuid>>,
    /// Profiles keyed by `profile_id`.
    pub profiles: BTreeMap<Uuid, ProfileRecord>,
    /// Open sync conflicts keyed by `conflict_id`.
    pub open_conflicts: BTreeMap<Uuid, OpenSyncConflict>,
    /// Active Watch Together rooms keyed by `room_id`.
    pub watch_together_rooms: HashMap<Uuid, WatchTogetherRoomState>,
    /// Ring buffer of recent playback negotiation fallback traces.
    pub playback_traces: VecDeque<FallbackTraceRecord>,
    /// Active playback sessions tracked for diagnostics.
    pub active_playback_sessions: BTreeSet<String>,
    /// Processed mutation idempotency keys.
    pub seen_idempotency_keys: BTreeSet<String>,
}

/// Shared application state injected into Public API and OpsService handlers.
pub struct CoreState {
    /// Active validated declarative configuration and redacted YAML.
    pub effective_config: EffectiveConfig,
    /// Server startup timestamp.
    pub started_at: OffsetDateTime,
    /// Loaded presentation catalogs, SmartViews, and shelves.
    pub presentation: RwLock<LoadedPresentation>,
    /// Resilient out-of-process ConnectRPC plugin registry.
    pub plugins: PluginRegistry,
    /// Prometheus telemetry registry.
    pub metrics: MetricsRegistry,
    /// Reported infrastructure backend capabilities for `OpsService.GetInfrastructureStatus`.
    pub infra_capabilities: Vec<(&'static str, BackendCapabilities)>,
    /// Event bus used by Watch Together and library mutation events.
    pub event_bus: InMemoryEventBus,
    /// Optional PostgreSQL pool (required when `ha_mode` or postgres backends are active).
    pub pg_pool: Option<PgPool>,
    /// Mutable canonical media, profile, library, conflict, and room state.
    pub store: RwLock<RuntimeStore>,
}

impl CoreState {
    /// Build a single-node or Postgres-backed [`CoreState`] after verifying HA capabilities.
    pub fn new(
        effective_config: EffectiveConfig,
        presentation: LoadedPresentation,
        pg_pool: Option<PgPool>,
    ) -> Result<Arc<Self>, String> {
        let metrics = MetricsRegistry::new();
        let plugins =
            PluginRegistry::from_config(&effective_config.config.plugins, metrics.clone());

        let event_bus = InMemoryEventBus::new(256);
        let client_transport = InMemoryClientTransport::new(event_bus.clone());
        let cache = InMemoryCache::default();
        let presence = InMemoryPresenceStore::default();
        let outbox = InMemoryOutbox::default();
        let lease = InMemoryLeaseCoordinator::default();

        let infra_capabilities = if pg_pool.is_some() {
            vec![
                (
                    "event_bus",
                    BackendCapabilities {
                        implementation: "postgres_listen_notify",
                        supports_ha: true,
                        durable: false,
                        ordered: true,
                    },
                ),
                ("client_transport", client_transport.capabilities()),
                (
                    "distributed_cache",
                    BackendCapabilities {
                        implementation: "postgres_unlogged_cache",
                        supports_ha: true,
                        durable: false,
                        ordered: false,
                    },
                ),
                (
                    "presence_store",
                    BackendCapabilities {
                        implementation: "postgres_unlogged_presence",
                        supports_ha: true,
                        durable: false,
                        ordered: false,
                    },
                ),
                (
                    "outbox_queue",
                    BackendCapabilities {
                        implementation: "postgres_skip_locked_outbox",
                        supports_ha: true,
                        durable: true,
                        ordered: true,
                    },
                ),
                (
                    "lease_coordinator",
                    BackendCapabilities {
                        implementation: "postgres_row_leases",
                        supports_ha: true,
                        durable: true,
                        ordered: true,
                    },
                ),
            ]
        } else {
            vec![
                ("event_bus", event_bus.capabilities()),
                ("client_transport", client_transport.capabilities()),
                ("distributed_cache", cache.capabilities()),
                ("presence_store", presence.capabilities()),
                ("outbox_queue", outbox.capabilities()),
                ("lease_coordinator", lease.capabilities()),
            ]
        };

        verify_ha_capabilities(effective_config.config.server.ha_mode, &infra_capabilities)
            .map_err(|err| err.to_string())?;

        Ok(Arc::new(Self {
            effective_config,
            started_at: OffsetDateTime::now_utc(),
            presentation: RwLock::new(presentation),
            plugins,
            metrics,
            infra_capabilities,
            event_bus,
            pg_pool,
            store: RwLock::new(RuntimeStore::default()),
        }))
    }

    /// Record a playback negotiation trace into the bounded diagnostics ring buffer.
    pub async fn record_playback_trace(&self, trace: FallbackTraceRecord) {
        let mut store = self.store.write().await;
        if store.playback_traces.len() >= MAX_STORED_TRACES {
            store.playback_traces.pop_front();
        }
        store.playback_traces.push_back(trace);
    }

    /// Seed or upsert a canonical media item and optional episodes into runtime store.
    pub async fn upsert_canonical_media(
        &self,
        media: CanonicalMedia,
        episodes: Vec<CanonicalEpisode>,
    ) {
        let id = media.canonical_id;
        let mut store = self.store.write().await;
        store.dataset.media.insert(id, media);
        if !episodes.is_empty() {
            store.episodes_by_media.insert(id, episodes);
        }
    }

    /// Upsert a profile library entry in the runtime store.
    pub async fn upsert_library_entry(
        &self,
        profile_id: Uuid,
        canonical_media_id: Uuid,
        entry: LibraryEntryState,
    ) {
        let mut store = self.store.write().await;
        store
            .dataset
            .libraries
            .entry(profile_id)
            .or_default()
            .insert(canonical_media_id, entry);
    }
}
