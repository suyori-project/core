//! Shared runtime state for `suyori-core`, wiring validated declarative config,
//! real PostgreSQL HA infrastructure, plugin registry, AEAD cipher, and persistent `DataStore`.

mod backends;
mod presentation;
mod realtime;
use backends::{ActiveBackends, ActiveCache, ActiveLeases, ActiveOutbox};
pub use presentation::LoadedPresentation;
pub(crate) use presentation::visible as shelf_visible;
pub use realtime::{ActiveEventBus, ActivePresence};

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use sqlx::PgPool;
use suyori_config::{EffectiveConfig, InfraBackendKind};
use suyori_domain::media::{CanonicalEpisode, CanonicalMedia};
use suyori_domain::playback::FallbackTraceRecord;
use suyori_domain::sync::LibraryEntryState;
use suyori_infra::memory::{
    InMemoryCache, InMemoryEventBus, InMemoryLeaseCoordinator, InMemoryPresenceStore,
};
use suyori_infra::postgres::{
    PostgresCache, PostgresEventBus, PostgresLeaseCoordinator, PostgresOutbox,
    PostgresPresenceStore,
};
use suyori_infra::{
    BackendCapabilities, ClientTransport, DistributedCache, LeaseCoordinator, PresenceStore,
    verify_ha_capabilities,
};
use time::OffsetDateTime;
use tokio::sync::RwLock;
use uuid::Uuid;

use crate::metrics::MetricsRegistry;
use crate::registry::PluginRegistry;
use crate::relay::TicketSigner;
use crate::store::{DataStore, SecretCipher};

/// Runtime secrets loaded strictly from `file://` URIs at startup.
#[derive(Clone)]
pub struct CoreSecrets {
    /// AES-256-GCM cipher derived from `security.token_encryption_key_file`.
    pub cipher: SecretCipher,
    /// Optional inbound SCIM 2.0 bearer token loaded from `identity.scim_bearer_token_file`.
    pub scim_bearer_token: Option<String>,
    /// Optional HMAC-SHA256 signing key loaded from `media_relay.ticket_signing_key_file`.
    pub relay_ticket_signing_key: Option<Vec<u8>>,
    /// Optional internal bearer token loaded from `media_relay.control_auth_token_file`.
    pub relay_control_auth_token: Option<String>,
}

#[cfg(test)]
impl Default for CoreSecrets {
    fn default() -> Self {
        Self {
            cipher: SecretCipher::from_key_material(b"suyori-unit-test-ephemeral-kek"),
            scim_bearer_token: None,
            relay_ticket_signing_key: Some(b"suyori-unit-test-relay-signing-key-32b!".to_vec()),
            relay_control_auth_token: None,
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
    /// Live viewer presence, refreshed by authenticated WebSockets.
    pub presence: ActivePresence,
    pub(crate) cache: ActiveCache,
    pub(crate) outbox: ActiveOutbox,
    pub(crate) leases: ActiveLeases,
    /// Authoritative persistence store (`Postgres` in production, `Memory` in unit tests).
    pub store: DataStore,
    /// Cryptographic keys and inbound SCIM / relay control secrets.
    pub secrets: CoreSecrets,
    /// Optional HMAC-SHA256 signer for opaque `/media/` relay tickets.
    pub relay_signer: Option<TicketSigner>,
    /// Broadcast signal closed/set to `true` when the server begins graceful shutdown.
    shutdown_tx: tokio::sync::watch::Sender<bool>,
    /// HTTP client used for fetching sidecar subtitles cleanly.
    pub http_client: reqwest::Client,
    pub(crate) prewarm_slots: Arc<tokio::sync::Semaphore>,
    pub(crate) discovery_coalescer: crate::api::playback::discovery::DiscoveryCoalescer,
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
        if !matches!(
            infra_cfg.distributed_cache.backend,
            InfraBackendKind::Postgres | InfraBackendKind::InMemory
        ) || !matches!(
            infra_cfg.lease_coordinator.backend,
            InfraBackendKind::Postgres | InfraBackendKind::InMemory
        ) || infra_cfg.outbox_queue.backend != "postgres"
        {
            return Err("configured infrastructure adapter is unavailable in this server".into());
        }
        let event_bus = match infra_cfg.event_bus.backend {
            InfraBackendKind::Postgres => ActiveEventBus::Postgres(
                PostgresEventBus::connect(pg_pool.clone(), 256)
                    .await
                    .map_err(|e| format!("failed starting PostgresEventBus: {e}"))?,
            ),
            InfraBackendKind::InMemory => ActiveEventBus::Memory(InMemoryEventBus::new(256)),
            _ => return Err("unsupported event bus backend".into()),
        };
        let presence = match infra_cfg.presence_store.backend {
            InfraBackendKind::Postgres => {
                ActivePresence::Postgres(PostgresPresenceStore::new(pg_pool.clone()))
            }
            InfraBackendKind::InMemory => ActivePresence::Memory(InMemoryPresenceStore::default()),
            _ => return Err("unsupported presence backend".into()),
        };
        let cache = if infra_cfg.distributed_cache.backend == InfraBackendKind::Postgres {
            ActiveCache::Postgres(PostgresCache::new(pg_pool.clone()))
        } else {
            ActiveCache::Memory(InMemoryCache::default())
        };
        let outbox = ActiveOutbox::Postgres(PostgresOutbox::new(pg_pool.clone()));
        let leases = if infra_cfg.lease_coordinator.backend == InfraBackendKind::Postgres {
            ActiveLeases::Postgres(PostgresLeaseCoordinator::new(pg_pool.clone()))
        } else {
            ActiveLeases::Memory(InMemoryLeaseCoordinator::default())
        };

        let state = Self::assemble(
            effective_config,
            presentation,
            DataStore::postgres(pg_pool),
            ActiveBackends {
                event_bus,
                presence,
                cache,
                outbox,
                leases,
            },
            secrets,
        )?;
        crate::api::auth::bootstrap(&state).await?;
        Ok(state)
    }

    #[cfg(test)]
    /// Construct an explicit in-memory [`CoreState`] strictly for unit tests (`ha_mode: false`).
    pub fn new_in_memory(
        effective_config: EffectiveConfig,
        presentation: LoadedPresentation,
        secrets: CoreSecrets,
    ) -> Result<Arc<Self>, String> {
        Self::assemble(
            effective_config,
            presentation,
            DataStore::memory(),
            ActiveBackends {
                event_bus: ActiveEventBus::Memory(InMemoryEventBus::new(256)),
                presence: ActivePresence::Memory(InMemoryPresenceStore::default()),
                cache: ActiveCache::Memory(InMemoryCache::default()),
                outbox: ActiveOutbox::Memory(suyori_infra::memory::InMemoryOutbox::default()),
                leases: ActiveLeases::Memory(InMemoryLeaseCoordinator::default()),
            },
            secrets,
        )
    }

    fn assemble(
        effective_config: EffectiveConfig,
        presentation: LoadedPresentation,
        store: DataStore,
        backends: ActiveBackends,
        secrets: CoreSecrets,
    ) -> Result<Arc<Self>, String> {
        let ActiveBackends {
            event_bus,
            presence,
            cache,
            outbox,
            leases,
        } = backends;
        let infra_capabilities = vec![
            ("event_bus", event_bus.capabilities()),
            (
                "client_transport",
                ClientTransport::capabilities(&event_bus),
            ),
            ("distributed_cache", cache.capabilities()),
            ("presence_store", presence.capabilities()),
            ("outbox_queue", outbox.capabilities()),
            ("lease_coordinator", leases.capabilities()),
        ];
        verify_ha_capabilities(effective_config.config.server.ha_mode, &infra_capabilities)
            .map_err(|err| err.to_string())?;

        let metrics = MetricsRegistry::new();
        let plugins =
            PluginRegistry::from_config(&effective_config.config.plugins, metrics.clone());
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let http_client = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|err| format!("failed constructing HTTP client: {err}"))?;

        let relay_signer = if effective_config.config.media_relay.is_some() {
            let key = secrets.relay_ticket_signing_key.clone().ok_or_else(|| {
                "media_relay is configured but ticket_signing_key_file was not loaded".to_owned()
            })?;
            Some(TicketSigner::new(key).map_err(|_| {
                "media_relay.ticket_signing_key_file must contain at least 16 bytes".to_owned()
            })?)
        } else {
            None
        };

        Ok(Arc::new(Self {
            effective_config,
            started_at: OffsetDateTime::now_utc(),
            presentation: RwLock::new(presentation),
            plugins,
            metrics,
            infra_capabilities,
            event_bus,
            presence,
            cache,
            outbox,
            leases,
            store,
            secrets,
            relay_signer,
            shutdown_tx: tokio::sync::watch::channel(false).0,
            http_client,
            prewarm_slots: Arc::new(tokio::sync::Semaphore::new(16)),
            discovery_coalescer: crate::api::playback::discovery::DiscoveryCoalescer::default(),
        }))
    }

    /// Signal long-lived server streams (such as `WatchRevocations`) to drain immediately.
    pub fn signal_shutdown(&self) {
        let _ = self.shutdown_tx.send(true);
    }

    /// Subscribe to server graceful shutdown notifications.
    pub(crate) fn subscribe_shutdown(&self) -> tokio::sync::watch::Receiver<bool> {
        self.shutdown_tx.subscribe()
    }

    #[cfg(test)]
    pub(crate) fn discovery_inflight_followers(&self) -> usize {
        self.discovery_coalescer.total_followers()
    }

    pub(crate) async fn prune_local_backends(&self) {
        if let ActiveCache::Memory(cache) = &self.cache {
            cache.prune_expired().await;
        }
        if let ActiveLeases::Memory(leases) = &self.leases {
            leases.prune_expired().await;
        }
        if let ActivePresence::Memory(presence) = &self.presence {
            presence.prune_expired().await;
        }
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
