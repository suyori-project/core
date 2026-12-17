//! Typed declarative Catalog, SmartView AST, and Shelf models validated against v1 JSON Schemas.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::ConfigError;
use crate::schema::{
    CATALOG_BUNDLE_SCHEMA_JSON, SHELF_BUNDLE_SCHEMA_JSON, SMART_VIEW_BUNDLE_SCHEMA_JSON,
    validate_against_schema,
};

/// Top-level `CatalogBundle` document (`suyori.io/v1`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CatalogBundle {
    /// Must be `suyori.io/v1`.
    #[serde(rename = "apiVersion")]
    pub api_version: String,
    /// Must be `CatalogBundle`.
    pub kind: String,
    /// Declared raw catalog sources.
    pub catalogs: Vec<CatalogDefinition>,
}

/// Single raw catalog definition.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CatalogDefinition {
    /// Unique catalog ID.
    pub id: String,
    /// Human-readable title.
    pub title: String,
    /// Media domain (`anime`, `show`, `movie`).
    pub domain: String,
    /// Fresh cache TTL seconds.
    #[serde(default = "default_catalog_ttl")]
    pub cache_ttl_seconds: u64,
    /// Stale-while-revalidate window seconds.
    #[serde(default = "default_catalog_swr")]
    pub stale_while_revalidate_seconds: u64,
    /// Backing source.
    pub source: CatalogSource,
}

/// Backing provider for a catalog.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum CatalogSource {
    /// External `catalog` plugin feed.
    PluginCatalog {
        /// Plugin ID.
        plugin_id: String,
        /// Remote catalog identifier.
        remote_catalog_id: String,
        /// Optional provider-specific filters.
        #[serde(default)]
        filters: BTreeMap<String, String>,
    },
    /// External `recommendation` plugin feed seeded from profile library.
    PluginRecommendation {
        /// Plugin ID.
        plugin_id: String,
        /// Seed watch statuses.
        #[serde(default)]
        seed_statuses: Vec<String>,
        /// Minimum normalized score (0-100) for seed entries.
        #[serde(default)]
        min_seed_score: Option<u32>,
    },
    /// Local canonical PostgreSQL media dataset.
    LocalCanonical,
}

impl CatalogBundle {
    /// Parse and JSON-Schema validate a `CatalogBundle` YAML string.
    pub fn from_yaml_str(raw: &str) -> Result<Self, ConfigError> {
        let json_val: serde_json::Value = serde_norway::from_str(raw)?;
        validate_against_schema(
            "catalog-bundle.schema.json",
            CATALOG_BUNDLE_SCHEMA_JSON,
            &json_val,
        )?;
        Ok(serde_json::from_value(json_val)?)
    }
}

/// Top-level `SmartViewBundle` document (`suyori.io/v1`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SmartViewBundle {
    /// Must be `suyori.io/v1`.
    #[serde(rename = "apiVersion")]
    pub api_version: String,
    /// Must be `SmartViewBundle`.
    pub kind: String,
    /// Declared reusable SmartViews.
    pub views: Vec<SmartViewDefinition>,
}

/// Reusable typed SmartView query definition.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SmartViewDefinition {
    /// Unique view ID.
    pub id: String,
    /// Human-readable title.
    pub title: String,
    /// Target domain (`anime`, `show`, `movie`, `mixed`).
    pub domain: String,
    /// Intended contexts (`home`, `discovery`, `collection`, `notification`, `automation`).
    pub uses: Vec<String>,
    /// Optional built-in semantic preset (`continue_watching`, `next_up`, `missed_sequels`).
    #[serde(default)]
    pub builtin: Option<String>,
    /// Optional base catalog reference.
    #[serde(default)]
    pub base_catalog_ref: Option<String>,
    /// Optional base view reference for composition.
    #[serde(default)]
    pub base_view_ref: Option<String>,
    /// Typed predicate AST filter.
    #[serde(default)]
    pub filter: Option<Predicate>,
    /// Weighted scoring boosts.
    #[serde(default)]
    pub scoring: Vec<ScoringRule>,
    /// Deterministic sort clauses.
    #[serde(default)]
    pub sort: Vec<SortRule>,
    /// Deduplication grouping key.
    #[serde(default)]
    pub deduplicate_by: DeduplicateBy,
    /// Maximum returned items.
    #[serde(default = "default_view_limit")]
    pub limit: u32,
}

/// Deduplication strategy for SmartView results.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeduplicateBy {
    /// Deduplicate by canonical UUID.
    #[default]
    CanonicalId,
    /// Collapse entries belonging to the same franchise root.
    FranchiseRoot,
}

/// Weighted score adjustment applied when a predicate holds.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScoringRule {
    /// Predicate triggering the boost.
    pub when: Predicate,
    /// Additive score delta.
    pub weight: f64,
}

/// Sort specification.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SortRule {
    /// Allowed typed sort field.
    pub by: String,
    /// `asc` or `desc`.
    pub direction: String,
}

/// Relationship-graph traversal predicate (e.g., *Missed Sequels*).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RelationPredicate {
    /// Directed relation type (`prequel`, `sequel`, `side_story`, etc.).
    pub relation_type: String,
    /// Traversal hop depth (1..=5).
    #[serde(default = "default_max_depth")]
    pub max_depth: u32,
    /// Nested predicate evaluated on related target media + profile library entry.
    #[serde(rename = "where")]
    pub target_where: Box<Predicate>,
}

/// Typed, recursive SmartView predicate AST (Navidrome `.nsp`-inspired).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Predicate {
    /// Logical AND over child predicates.
    All {
        /// Child predicates that must all hold.
        all: Vec<Predicate>,
    },
    /// Logical OR over child predicates.
    Any {
        /// Child predicates where at least one must hold.
        any: Vec<Predicate>,
    },
    /// Logical NOT over a child predicate.
    Not {
        /// Negated predicate.
        not: Box<Predicate>,
    },
    /// Relation-graph traversal predicate.
    RelationExists {
        /// Traversal specification.
        relation_exists: RelationPredicate,
    },
    /// Composable membership check against another SmartView.
    InView {
        /// Referenced SmartView ID.
        in_view: String,
    },
    /// Leaf comparison against a whitelisted canonical field.
    Field {
        /// Whitelisted field path (`media.*` or `library.*`).
        field: String,
        /// Typed operator (`eq`, `ne`, `in`, `not_in`, `gt`, `gte`, `lt`, `lte`, `contains`, `is_null`).
        op: String,
        /// Optional comparison literal.
        #[serde(default)]
        value: Option<serde_json::Value>,
    },
}

impl SmartViewBundle {
    /// Parse and JSON-Schema validate a `SmartViewBundle` YAML string.
    pub fn from_yaml_str(raw: &str) -> Result<Self, ConfigError> {
        let json_val: serde_json::Value = serde_norway::from_str(raw)?;
        validate_against_schema(
            "smart-view-bundle.schema.json",
            SMART_VIEW_BUNDLE_SCHEMA_JSON,
            &json_val,
        )?;
        Ok(serde_json::from_value(json_val)?)
    }
}

/// Top-level `ShelfBundle` presentation document (`suyori.io/v1`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShelfBundle {
    /// Must be `suyori.io/v1`.
    #[serde(rename = "apiVersion")]
    pub api_version: String,
    /// Must be `ShelfBundle`.
    pub kind: String,
    /// Profile presentation override policy.
    pub policy: ShelfPolicy,
    /// Placement layouts (`home`, `anime_home`, `shows_home`, `movies_home`, `discover`).
    pub layouts: Vec<LayoutDefinition>,
}

/// Operator policy governing per-profile presentation overrides.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShelfPolicy {
    /// Whether profiles may pin, hide, or reorder declared shelves.
    pub allow_profile_overrides: bool,
    /// Shelf IDs that cannot be hidden or moved even when overrides are allowed.
    #[serde(default)]
    pub locked_shelf_ids: Vec<String>,
}

/// Ordered shelves for a specific client placement.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LayoutDefinition {
    /// Placement name (`home`, `anime_home`, etc.).
    pub placement: String,
    /// Ordered shelves in this placement.
    pub shelves: Vec<ShelfDefinition>,
}

/// Presentation shelf binding a SmartView or Catalog onto a layout.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShelfDefinition {
    /// Unique shelf ID.
    pub id: String,
    /// Display heading.
    pub title: String,
    /// Source view or catalog.
    pub source: ShelfSource,
    /// Maximum items rendered on the shelf.
    #[serde(default = "default_shelf_max")]
    pub max_items: u32,
    /// Cross-shelf deduplication exclusions (omit items already shown in referenced shelves).
    #[serde(default)]
    pub exclude_items_from_shelves: Vec<String>,
    /// Optional RBAC roles permitted to see this shelf.
    #[serde(default)]
    pub visible_to_roles: Vec<String>,
    /// `hide` or `show_empty`.
    #[serde(default = "default_hide")]
    pub empty_behavior: String,
    /// `serve_stale` or `hide`.
    #[serde(default = "default_serve_stale")]
    pub degraded_behavior: String,
}

/// Shelf data source reference.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ShelfSource {
    /// Backed by a reusable `SmartView`.
    SmartView {
        /// SmartView ID.
        smart_view_ref: String,
    },
    /// Backed directly by a raw `Catalog`.
    Catalog {
        /// Catalog ID.
        catalog_ref: String,
    },
}

impl ShelfBundle {
    /// Parse and JSON-Schema validate a `ShelfBundle` YAML string.
    pub fn from_yaml_str(raw: &str) -> Result<Self, ConfigError> {
        let json_val: serde_json::Value = serde_norway::from_str(raw)?;
        validate_against_schema(
            "shelf-bundle.schema.json",
            SHELF_BUNDLE_SCHEMA_JSON,
            &json_val,
        )?;
        Ok(serde_json::from_value(json_val)?)
    }
}

const fn default_catalog_ttl() -> u64 {
    1_800
}
const fn default_catalog_swr() -> u64 {
    86_400
}
const fn default_view_limit() -> u32 {
    50
}
const fn default_max_depth() -> u32 {
    1
}
const fn default_shelf_max() -> u32 {
    20
}
fn default_hide() -> String {
    "hide".into()
}
fn default_serve_stale() -> String {
    "serve_stale".into()
}
