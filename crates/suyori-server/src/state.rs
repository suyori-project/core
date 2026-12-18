//! Shared runtime state for `suyori-core`, wiring validated declarative config,
//! real PostgreSQL HA infrastructure, plugin registry, AEAD cipher, and persistent `DataStore`.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use sqlx::PgPool;
use suyori_config::{
    CatalogBundle, CatalogDefinition, ConfigError, EffectiveConfig, InfraBackendKind,
    LayoutDefinition, ShelfBundle, ShelfPolicy, SmartViewBundle, SmartViewDefinition,
};
use suyori_domain::media::{CanonicalEpisode, CanonicalMedia};
use suyori_domain::playback::FallbackTraceRecord;
use suyori_domain::sync::LibraryEntryState;
use suyori_infra::memory::{
    InMemoryCache, InMemoryClientTransport, InMemoryEventBus, InMemoryLeaseCoordinator,
    InMemoryOutbox, InMemoryPresenceStore,
};
use suyori_infra::postgres::{
    PostgresCache, PostgresEventBus, PostgresLeaseCoordinator, PostgresOutbox,
    PostgresPresenceStore,
};
use suyori_infra::{
    BackendCapabilities, ClientTransport, DistributedCache, EventBus, EventEnvelope,
    LeaseCoordinator, OutboxQueue, PresenceStore, verify_ha_capabilities,
};
use time::OffsetDateTime;
use tokio::sync::RwLock;
use uuid::Uuid;

use crate::metrics::MetricsRegistry;
use crate::registry::PluginRegistry;
use crate::store::{DataStore, SecretCipher};

/// Active event bus implementation (real PostgreSQL LISTEN/NOTIFY or single-node in-memory).
#[derive(Clone)]
pub enum ActiveEventBus {
    /// Multi-replica PostgreSQL `LISTEN/NOTIFY`.
    Postgres(PostgresEventBus),
    /// Single-node in-memory broadcast channel.
    Memory(InMemoryEventBus),
}

impl ActiveEventBus {
    /// Publish an event envelope to all subscribers / replicas.
    pub async fn publish(&self, event: EventEnvelope) {
        let res = match self {
            Self::Postgres(pg) => pg.publish(event).await,
            Self::Memory(mem) => mem.publish(event).await,
        };
        if let Err(err) = res {
            tracing::warn!(error = %err, "event bus publish failed");
        }
    }

    /// Report genuine backend capabilities from the concrete instantiated implementation.
    pub fn capabilities(&self) -> BackendCapabilities {
        match self {
            Self::Postgres(pg) => pg.capabilities(),
            Self::Memory(mem) => mem.capabilities(),
        }
    }
}

/// Cached reference to a resolved subtitle track so `FetchSubtitle` can retrieve bytes safely.
#[derive(Debug, Clone)]
pub struct ResolvedSubtitleRef {
    /// Track identifier exposed in `ResolvePlaybackResponse`.
    pub track_id: String,
    /// Owning profile UUID.
    pub profile_id: Uuid,
    /// Subtitle format (`vtt`, `srt`, `ass`).
    pub format: String,
    /// Language code (`en`, `ja`, etc.).
    pub language: String,
    /// Optional direct HTTP URL (e.g. sidecar file from `plugin-storage-local`).
    pub direct_url: Option<String>,
    /// Optional subtitles plugin ID if backed by `SubtitlesPluginService`.
    pub plugin_id: Option<String>,
    /// Optional provider-specific subtitle ID passed to `SubtitlesPluginService::fetch_subtitle`.
    pub provider_subtitle_id: Option<String>,
}

/// Tracked playback session metadata for clean teardown on `StopPlaybackSession`.
#[derive(Debug, Clone)]
pub struct ActivePlaybackSession {
    /// Profile owning this playback session.
    pub profile_id: Uuid,
    /// Source plugin ID if backed by `SourcePluginService`.
    pub source_plugin_id: Option<String>,
    /// Upstream source session ID to pass to `ReleaseSourceSession`.
    pub source_session_id: Option<String>,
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

/// Runtime secrets loaded strictly from `file://` URIs at startup.
#[derive(Clone)]
pub struct CoreSecrets {
    /// AES-256-GCM cipher derived from `security.token_encryption_key_file`.
    pub cipher: SecretCipher,
    /// Optional inbound SCIM 2.0 bearer token loaded from `identity.scim_bearer_token_file`.
    pub scim_bearer_token: Option<String>,
}

impl Default for CoreSecrets {
    fn default() -> Self {
        Self {
            cipher: SecretCipher::from_key_material(b"suyori-unit-test-ephemeral-kek"),
            scim_bearer_token: None,
        }
    }
}

/// Shared application state injected into Public API, HTTP routes, and OpsService handlers.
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
    /// Genuine instantiated infrastructure backend capabilities for `OpsService`.
    pub infra_capabilities: Vec<(&'static str, BackendCapabilities)>,
    /// Real event bus used by Watch Together and library events.
    pub event_bus: ActiveEventBus,
    /// Authoritative persistence store (`Postgres` in production, `Memory` in unit tests).
    pub store: DataStore,
    /// Cryptographic keys and inbound SCIM bearer secret.
    pub secrets: CoreSecrets,
    /// HTTP client used for fetching sidecar subtitles cleanly.
    pub http_client: reqwest::Client,
    /// Active playback sessions keyed by `playback_session_id`.
    pub active_playback_sessions: RwLock<HashMap<String, ActivePlaybackSession>>,
    /// Resolved subtitle references keyed by `(profile_id, track_id)`.
    pub subtitle_refs: RwLock<HashMap<(Uuid, String), ResolvedSubtitleRef>>,
}

impl CoreState {
    /// Construct a PostgreSQL-backed [`CoreState`] with real HA infrastructure backends.
    pub async fn connect_postgres(
        effective_config: EffectiveConfig,
        presentation: LoadedPresentation,
        pg_pool: PgPool,
        secrets: CoreSecrets,
    ) -> Result<Arc<Self>, String> {
        let infra_cfg = &effective_config.config.infrastructure;
        let mem_bus = InMemoryEventBus::new(256);

        let event_bus = if infra_cfg.event_bus.backend == InfraBackendKind::Postgres {
            ActiveEventBus::Postgres(
                PostgresEventBus::connect(pg_pool.clone(), 256)
                    .await
                    .map_err(|e| format!("failed starting PostgresEventBus: {e}"))?,
            )
        } else {
            ActiveEventBus::Memory(mem_bus.clone())
        };

        let client_transport = InMemoryClientTransport::new(mem_bus);
        let cache_caps = if infra_cfg.distributed_cache.backend == InfraBackendKind::Postgres {
            PostgresCache::new(pg_pool.clone()).capabilities()
        } else {
            InMemoryCache::default().capabilities()
        };
        let presence_caps = if infra_cfg.presence_store.backend == InfraBackendKind::Postgres {
            PostgresPresenceStore::new(pg_pool.clone()).capabilities()
        } else {
            InMemoryPresenceStore::default().capabilities()
        };
        let outbox_caps = if infra_cfg.outbox_queue.backend == "postgres" {
            PostgresOutbox::new(pg_pool.clone()).capabilities()
        } else {
            InMemoryOutbox::default().capabilities()
        };
        let lease_caps = if infra_cfg.lease_coordinator.backend == InfraBackendKind::Postgres {
            PostgresLeaseCoordinator::new(pg_pool.clone()).capabilities()
        } else {
            InMemoryLeaseCoordinator::default().capabilities()
        };

        let infra_capabilities = vec![
            ("event_bus", event_bus.capabilities()),
            ("client_transport", client_transport.capabilities()),
            ("distributed_cache", cache_caps),
            ("presence_store", presence_caps),
            ("outbox_queue", outbox_caps),
            ("lease_coordinator", lease_caps),
        ];

        Self::assemble(
            effective_config,
            presentation,
            DataStore::postgres(pg_pool),
            event_bus,
            infra_capabilities,
            secrets,
        )
    }

    /// Construct an explicit in-memory [`CoreState`] strictly for unit tests (`ha_mode: false`).
    pub fn new_in_memory(
        effective_config: EffectiveConfig,
        presentation: LoadedPresentation,
        secrets: CoreSecrets,
    ) -> Result<Arc<Self>, String> {
        let mem_bus = InMemoryEventBus::new(256);
        let client_transport = InMemoryClientTransport::new(mem_bus.clone());
        let cache = InMemoryCache::default();
        let presence = InMemoryPresenceStore::default();
        let outbox = InMemoryOutbox::default();
        let lease = InMemoryLeaseCoordinator::default();
        let event_bus = ActiveEventBus::Memory(mem_bus);

        let infra_capabilities = vec![
            ("event_bus", event_bus.capabilities()),
            ("client_transport", client_transport.capabilities()),
            ("distributed_cache", cache.capabilities()),
            ("presence_store", presence.capabilities()),
            ("outbox_queue", outbox.capabilities()),
            ("lease_coordinator", lease.capabilities()),
        ];

        Self::assemble(
            effective_config,
            presentation,
            DataStore::memory(),
            event_bus,
            infra_capabilities,
            secrets,
        )
    }

    fn assemble(
        effective_config: EffectiveConfig,
        presentation: LoadedPresentation,
        store: DataStore,
        event_bus: ActiveEventBus,
        infra_capabilities: Vec<(&'static str, BackendCapabilities)>,
        secrets: CoreSecrets,
    ) -> Result<Arc<Self>, String> {
        verify_ha_capabilities(effective_config.config.server.ha_mode, &infra_capabilities)
            .map_err(|err| err.to_string())?;

        let metrics = MetricsRegistry::new();
        let plugins =
            PluginRegistry::from_config(&effective_config.config.plugins, metrics.clone());
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let http_client = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .build()
            .map_err(|err| format!("failed constructing HTTP client: {err}"))?;

        Ok(Arc::new(Self {
            effective_config,
            started_at: OffsetDateTime::now_utc(),
            presentation: RwLock::new(presentation),
            plugins,
            metrics,
            infra_capabilities,
            event_bus,
            store,
            secrets,
            http_client,
            active_playback_sessions: RwLock::new(HashMap::new()),
            subtitle_refs: RwLock::new(HashMap::new()),
        }))
    }

    /// Resolve RBAC roles for a user from external OIDC/SCIM group claims.
    pub fn resolve_roles_from_groups(&self, groups: &[String]) -> BTreeSet<String> {
        let mut roles = BTreeSet::new();
        for group in groups {
            if let Some(mapped) = self
                .effective_config
                .config
                .identity
                .rbac
                .group_mappings
                .get(group)
            {
                roles.extend(mapped.iter().cloned());
            }
        }
        roles
    }

    /// Persist a playback negotiation trace into PostgreSQL / store.
    pub async fn record_playback_trace(
        &self,
        profile_id: Option<Uuid>,
        canonical_media_id: Option<Uuid>,
        trace: FallbackTraceRecord,
    ) {
        if let Err(err) = self
            .store
            .record_playback_trace(profile_id, canonical_media_id, trace)
            .await
        {
            tracing::warn!(error = %err, "failed persisting playback trace");
        }
    }

    /// Upsert canonical media + episodes into authoritative storage.
    pub async fn upsert_canonical_media(
        &self,
        media: CanonicalMedia,
        episodes: Vec<CanonicalEpisode>,
    ) -> Result<(), String> {
        self.store.upsert_canonical_media(media, episodes).await
    }

    /// Upsert a profile library entry into authoritative storage.
    pub async fn upsert_library_entry(
        &self,
        profile_id: Uuid,
        canonical_media_id: Uuid,
        entry: LibraryEntryState,
    ) -> Result<(), String> {
        self.store
            .upsert_library_entry(profile_id, canonical_media_id, entry, None)
            .await
    }
}
