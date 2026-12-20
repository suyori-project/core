//! Declarative YAML configuration loader, Draft 2020-12 JSON Schema validator,
//! fail-fast HA capability checker, and secret-redacted effective config renderer.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod ast;
pub mod error;
pub mod schema;
pub mod server_config;

pub use ast::{
    CatalogBundle, CatalogDefinition, CatalogSource, DeduplicateBy, LayoutDefinition, Predicate,
    RelationPredicate, ScoringRule, ShelfBundle, ShelfDefinition, ShelfPolicy, ShelfSource,
    SmartViewBundle, SmartViewDefinition, SortRule,
};
pub use error::ConfigError;
pub use server_config::{
    CircuitBreakerConfig, ClientConditions, ClientVariant, DatabaseConfig, DeliveryPolicyConfig,
    EffectiveConfig, IdentityConfig, IndexerBudget, InfraBackendKind, InfraBackendRef,
    InfrastructureConfig, LibrarySyncConfig, MetadataConfig, PluginBindingConfig, PolicyBinding,
    PresentationConfig, ProvisioningMode, RankingProfileConfig, RbacConfig, RbacRoleConfig,
    SecurityConfig, ServerConfig, ServerListenerConfig, TrackerSyncConfig,
};
