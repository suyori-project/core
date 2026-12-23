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
    /// Release traits that disqualify a candidate.
    #[serde(default)]
    pub exclude_tags: Vec<String>,
    /// Audio language preferences in descending order.
    #[serde(default)]
    pub preferred_audio_languages: Vec<String>,
    /// Subtitle language preferences in descending order.
    #[serde(default)]
    pub preferred_subtitle_languages: Vec<String>,
    /// Release groups in descending preference order.
    #[serde(default)]
    pub preferred_groups: Vec<String>,
    /// Excluded release groups, including preferred groups.
    #[serde(default)]
    pub blocked_groups: Vec<String>,
    /// Minimum known bytes per episode or film.
    #[serde(default)]
    pub min_episode_size_bytes: Option<u64>,
    /// Maximum known bytes per episode or film, independent of the whole release cap.
    #[serde(default)]
    pub max_episode_size_bytes: Option<u64>,
    /// Minimum known bitrate in kilobits per second.
    #[serde(default)]
    pub min_bitrate_kbps: Option<u32>,
    /// Maximum known bitrate in kilobits per second.
    #[serde(default)]
    pub max_bitrate_kbps: Option<u32>,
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
            exclude_tags: Vec::new(),
            preferred_audio_languages: Vec::new(),
            preferred_subtitle_languages: Vec::new(),
            preferred_groups: Vec::new(),
            blocked_groups: Vec::new(),
            min_episode_size_bytes: None,
            max_episode_size_bytes: None,
            min_bitrate_kbps: None,
            max_bitrate_kbps: None,
            discovery_cache_ttl_seconds: default_discovery_ttl(),
            indexer_budgets: BTreeMap::new(),
            allowed_protocols: Vec::new(),
            rule_packs: Vec::new(),
            signal_weights: BTreeMap::new(),
        }
    }
}

impl RankingProfileConfig {
    /// Size and bitrate intervals must remain nonempty after policy intersection.
    pub fn valid_bounds(&self) -> bool {
        self.min_episode_size_bytes
            .zip(self.max_episode_size_bytes)
            .is_none_or(|(min, max)| min <= max)
            && self
                .min_bitrate_kbps
                .zip(self.max_bitrate_kbps)
                .is_none_or(|(min, max)| min <= max)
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
    /// Optional upper bound in kilobits per second for video transcoding.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_video_bitrate_kbps: Option<u32>,
    /// Maximum candidate resolution and failover attempts permitted within a single `ResolvePlayback`.
    #[serde(default = "default_max_failover_attempts")]
    pub max_failover_attempts: u32,
    /// Total wall-clock budget in milliseconds for a single `ResolvePlayback` sequence.
    #[serde(default = "default_resolution_deadline_ms")]
    pub resolution_deadline_ms: u64,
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
            max_video_bitrate_kbps: None,
            max_failover_attempts: default_max_failover_attempts(),
            resolution_deadline_ms: default_resolution_deadline_ms(),
        }
    }
}

const fn default_max_transforms() -> u32 {
    2
}
const fn default_max_failover_attempts() -> u32 {
    3
}
const fn default_resolution_deadline_ms() -> u64 {
    15_000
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
            if !ranking.valid_bounds() {
                return Err(ConfigError::InvalidPlaybackBinding(
                    "ranking_profiles contains a minimum larger than its maximum".into(),
                ));
            }
            for id in ranking.indexer_budgets.keys() {
                if !self.plugins.iter().any(|plugin| {
                    plugin.id == *id
                        && plugin
                            .categories
                            .iter()
                            .any(|category| category == "indexer")
                }) {
                    return Err(ConfigError::InvalidPlaybackBinding(
                        "ranking_profiles.indexer_budgets references an unknown indexer".into(),
                    ));
                }
            }
        }
        let validate = |section: &str, rank: &Option<String>, delivery: &Option<String>| {
            if let Some(id) = rank
                && !self.ranking_profiles.contains_key(id)
            {
                return Err(ConfigError::InvalidPlaybackBinding(format!(
                    "unknown ranking_profile reference in {section}"
                )));
            }
            if let Some(id) = delivery
                && !self.delivery_policies.contains_key(id)
            {
                return Err(ConfigError::InvalidPlaybackBinding(format!(
                    "unknown delivery_policy reference in {section}"
                )));
            }
            Ok(())
        };
        for role in self.identity.rbac.roles.values() {
            validate(
                "identity.rbac.roles",
                &role.ranking_profile,
                &role.delivery_policy,
            )?;
        }
        for binding in self.profile_policy_overrides.values() {
            validate(
                "profile_policy_overrides",
                &binding.ranking_profile,
                &binding.delivery_policy,
            )?;
        }
        let mut ids = BTreeSet::new();
        for (index, variant) in self.client_variants.iter().enumerate() {
            if !ids.insert(&variant.id) {
                return Err(ConfigError::InvalidPlaybackBinding(format!(
                    "duplicate id at client_variants[{index}].id"
                )));
            }
            validate(
                &format!("client_variants[{index}]"),
                &variant.policies.ranking_profile,
                &variant.policies.delivery_policy,
            )?;
        }
        Ok(())
    }
}
