//! Declarative playback policy definitions and reference validation.

use super::{ConfigError, ServerConfig, default_true};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// Per-profile search deadline. The plugin deadline still applies.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct IndexerBudget {
    /// Maximum search duration in milliseconds.
    pub timeout_ms: u64,
}

const fn default_discovery_ttl() -> u64 {
    180
}

/// Release ranking and acquisition guardrails.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RankingProfileConfig {
    /// Hard guardrail disallowing uncached acquisition unless explicitly disabled.
    #[serde(default = "default_true")]
    pub cached_only: bool,
    /// Optional maximum release size in bytes.
    #[serde(default)]
    pub max_size_bytes: Option<u64>,
    /// Fresh discovery lifetime in seconds. Zero disables reuse.
    #[serde(default = "default_discovery_ttl")]
    pub discovery_cache_ttl_seconds: u64,
    /// Optional stricter per-indexer search deadlines.
    #[serde(default)]
    pub indexer_budgets: BTreeMap<String, IndexerBudget>,
    /// Permitted release protocols.
    #[serde(default)]
    pub allowed_protocols: Vec<String>,
    /// Rule packs requested from `release_intelligence` plugins.
    #[serde(default)]
    pub rule_packs: Vec<String>,
    /// Custom signal weights applied during ranking.
    #[serde(default)]
    pub signal_weights: BTreeMap<String, i32>,
}

impl Default for RankingProfileConfig {
    fn default() -> Self {
        Self {
            cached_only: true,
            max_size_bytes: None,
            discovery_cache_ttl_seconds: default_discovery_ttl(),
            indexer_budgets: BTreeMap::new(),
            allowed_protocols: Vec::new(),
            rule_packs: Vec::new(),
            signal_weights: BTreeMap::new(),
        }
    }
}

/// Playback delivery and optional transform worker policy.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeliveryPolicyConfig {
    /// Prefer direct CDN redirects without server proxying.
    #[serde(default = "default_true")]
    pub prefer_direct_redirect: bool,
    /// Allow lossless container remuxing via optional transform worker.
    #[serde(default = "default_true")]
    pub allow_lossless_remux: bool,
    /// Allow audio-only transcoding via optional transform worker.
    #[serde(default = "default_true")]
    pub allow_audio_transcode: bool,
    /// Allow full video transcoding as a last resort.
    #[serde(default)]
    pub allow_video_transcode: bool,
    /// Preserve ASS/SSA subtitle styling wherever possible.
    #[serde(default = "default_true")]
    pub preserve_ass_subtitles: bool,
    /// Preserve embedded fonts.
    #[serde(default = "default_true")]
    pub preserve_embedded_fonts: bool,
    /// Preserve chapter marks.
    #[serde(default = "default_true")]
    pub preserve_chapters: bool,
    /// Preserve HDR metadata.
    #[serde(default = "default_true")]
    pub preserve_hdr_metadata: bool,
    /// Ordered hardware acceleration preference (`qsv`, `vaapi`, `nvenc`, `none`).
    #[serde(default)]
    pub preferred_hw_accel: Vec<String>,
    /// Maximum concurrent transform sessions allowed under this policy.
    #[serde(default = "default_max_transforms")]
    pub max_concurrent_transforms: u32,
}

impl Default for DeliveryPolicyConfig {
    fn default() -> Self {
        Self {
            prefer_direct_redirect: true,
            allow_lossless_remux: true,
            allow_audio_transcode: true,
            allow_video_transcode: false,
            preserve_ass_subtitles: true,
            preserve_embedded_fonts: true,
            preserve_chapters: true,
            preserve_hdr_metadata: true,
            preferred_hw_accel: vec!["none".into()],
            max_concurrent_transforms: default_max_transforms(),
        }
    }
}

const fn default_max_transforms() -> u32 {
    2
}

/// Replacement policies explicitly chosen by the operator.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PolicyBinding {
    /// Optional release ranking profile ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ranking_profile: Option<String>,
    /// Optional delivery policy ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery_policy: Option<String>,
}

/// A policy adjustment selected by untrusted client traits.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientVariant {
    /// Unique variant name.
    pub id: String,
    /// Match all supplied traits, ignoring ASCII case.
    #[serde(rename = "match")]
    pub conditions: ClientConditions,
    /// Variant policies can only narrow a profile's guardrails.
    #[serde(flatten)]
    pub policies: PolicyBinding,
}

/// Optional client traits for variant matching.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientConditions {
    /// Exact platform string.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub platform: Option<String>,
    /// Exact player engine name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub player_engine: Option<String>,
    /// Literal substring of the HTTP User-Agent header.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_agent_contains: Option<String>,
}

impl ServerConfig {
    pub(super) fn validate_playback(&self) -> Result<(), ConfigError> {
        for ranking in self.ranking_profiles.values() {
            for id in ranking.indexer_budgets.keys() {
                if !self.plugins.iter().any(|plugin| {
                    plugin.id == *id
                        && plugin
                            .categories
                            .iter()
                            .any(|category| category == "indexer")
                }) {
                    return Err(ConfigError::InvalidPlaybackBinding(format!(
                        "unknown indexer `{id}`"
                    )));
                }
            }
        }
        let validate = |rank: &Option<String>, delivery: &Option<String>| {
            if let Some(id) = rank
                && !self.ranking_profiles.contains_key(id)
            {
                return Err(ConfigError::InvalidPlaybackBinding(format!(
                    "unknown ranking_profile `{id}`"
                )));
            }
            if let Some(id) = delivery
                && !self.delivery_policies.contains_key(id)
            {
                return Err(ConfigError::InvalidPlaybackBinding(format!(
                    "unknown delivery_policy `{id}`"
                )));
            }
            Ok(())
        };
        for role in self.identity.rbac.roles.values() {
            validate(&role.ranking_profile, &role.delivery_policy)?;
        }
        for binding in self.profile_policy_overrides.values() {
            validate(&binding.ranking_profile, &binding.delivery_policy)?;
        }
        let mut ids = BTreeSet::new();
        for variant in &self.client_variants {
            if !ids.insert(&variant.id) {
                return Err(ConfigError::InvalidPlaybackBinding(format!(
                    "duplicate client variant `{}`",
                    variant.id
                )));
            }
            validate(
                &variant.policies.ranking_profile,
                &variant.policies.delivery_policy,
            )?;
        }
        Ok(())
    }
}
