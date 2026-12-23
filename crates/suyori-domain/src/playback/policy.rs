//! Resolve operator policy bindings separately from untrusted client adjustments.

use std::collections::{BTreeMap, BTreeSet};

use suyori_config::{DeliveryPolicyConfig, RankingProfileConfig, ServerConfig};
use uuid::Uuid;

use crate::DomainError;

/// Effective policy for one authenticated viewer and playback client.
#[derive(Debug, Clone, Default)]
pub struct PlaybackPolicy {
    /// Release scoring rules and acquisition limits.
    pub ranking: RankingProfileConfig,
    /// Delivery permissions and fidelity constraints.
    pub delivery: DeliveryPolicyConfig,
    /// The first matching client variant, if configured.
    pub variant_id: Option<String>,
}

/// Pick a variant from untrusted client hints. User-Agent is an HTTP header, never a body field.
pub fn matching_variant<'a>(
    config: &'a ServerConfig,
    platform: &str,
    engine: &str,
    user_agent: &str,
) -> Option<&'a str> {
    config
        .client_variants
        .iter()
        .find(|v| {
            let tests = &v.conditions;
            tests
                .platform
                .as_ref()
                .is_none_or(|s| s.eq_ignore_ascii_case(platform))
                && tests
                    .player_engine
                    .as_ref()
                    .is_none_or(|s| s.eq_ignore_ascii_case(engine))
                && tests.user_agent_contains.as_ref().is_none_or(|s| {
                    user_agent
                        .to_ascii_lowercase()
                        .contains(&s.to_ascii_lowercase())
                })
        })
        .map(|v| v.id.as_str())
}

/// Bind a profile's operator overrides or role defaults, then narrow them with a variant.
/// Stored playback sessions carry only the variant ID, never raw request headers or configuration.
pub fn effective_policy(
    config: &ServerConfig,
    profile: Uuid,
    roles: &BTreeSet<String>,
    variant_id: Option<&str>,
) -> Result<PlaybackPolicy, DomainError> {
    let binding = config.profile_policy_overrides.get(&profile);
    let defaults = roles
        .iter()
        .filter_map(|r| config.identity.rbac.roles.get(r));
    let mut ranks = bindings(
        &config.ranking_profiles,
        binding.and_then(|b| b.ranking_profile.as_ref()),
        defaults.clone().filter_map(|r| r.ranking_profile.as_ref()),
    )?;
    let mut deliveries = bindings(
        &config.delivery_policies,
        binding.and_then(|b| b.delivery_policy.as_ref()),
        defaults.filter_map(|r| r.delivery_policy.as_ref()),
    )?;

    let mut ranking = ranks.next().cloned().unwrap_or_default();
    for role in ranks {
        restrict_ranking(&mut ranking, role)?;
    }
    let mut delivery = deliveries.next().cloned().unwrap_or_default();
    for role in deliveries {
        restrict_delivery(&mut delivery, role);
    }

    if let Some(id) = variant_id {
        let variant = &config
            .client_variants
            .iter()
            .find(|v| v.id == id)
            .ok_or_else(missing_binding)?
            .policies;
        if let Some(rank) = &variant.ranking_profile {
            let mut adjusted = config
                .ranking_profiles
                .get(rank)
                .ok_or_else(missing_binding)?
                .clone();
            restrict_ranking(&mut adjusted, &ranking)?;
            ranking = adjusted;
        }
        if let Some(policy) = &variant.delivery_policy {
            let mut adjusted = config
                .delivery_policies
                .get(policy)
                .ok_or_else(missing_binding)?
                .clone();
            restrict_delivery(&mut adjusted, &delivery);
            delivery = adjusted;
        }
    }
    Ok(PlaybackPolicy {
        ranking,
        delivery,
        variant_id: variant_id.map(str::to_owned),
    })
}

fn missing_binding() -> DomainError {
    DomainError::Forbidden("playback binding no longer available".into())
}

fn bindings<'a, T>(
    rules: &'a BTreeMap<String, T>,
    profile: Option<&String>,
    roles: impl Iterator<Item = &'a String>,
) -> Result<std::vec::IntoIter<&'a T>, DomainError> {
    let get = |key: &String| rules.get(key).ok_or_else(missing_binding);
    let mut chosen = if let Some(key) = profile {
        vec![get(key)?]
    } else {
        roles.map(get).collect::<Result<Vec<_>, _>>()?
    };
    if chosen.is_empty() {
        if let Some(default) = rules.get("default") {
            chosen.push(default);
        } else {
            // A single legacy policy applies as-is. Multiple unbound policies
            // must agree on hard limits before a release can pass.
            chosen.extend(rules.values());
        }
    }
    Ok(chosen.into_iter())
}

fn cap<T: Ord>(left: Option<T>, right: Option<T>) -> Option<T> {
    left.into_iter().chain(right).min()
}

fn restrict_ranking(
    choice: &mut RankingProfileConfig,
    limits: &RankingProfileConfig,
) -> Result<(), DomainError> {
    choice.cached_only |= limits.cached_only;
    choice.discovery_cache_ttl_seconds = choice
        .discovery_cache_ttl_seconds
        .min(limits.discovery_cache_ttl_seconds);
    for (id, budget) in &limits.indexer_budgets {
        let selected = choice.indexer_budgets.entry(id.clone()).or_insert(*budget);
        selected.timeout_ms = selected.timeout_ms.min(budget.timeout_ms);
    }
    choice.max_size_bytes = cap(choice.max_size_bytes, limits.max_size_bytes);
    choice.min_episode_size_bytes = choice
        .min_episode_size_bytes
        .max(limits.min_episode_size_bytes);
    choice.max_episode_size_bytes =
        cap(choice.max_episode_size_bytes, limits.max_episode_size_bytes);
    choice.min_bitrate_kbps = choice.min_bitrate_kbps.max(limits.min_bitrate_kbps);
    choice.max_bitrate_kbps = cap(choice.max_bitrate_kbps, limits.max_bitrate_kbps);
    if !choice.valid_bounds() {
        return Err(DomainError::Forbidden(
            "no permitted episode size or bitrate".into(),
        ));
    }
    for (fields, required) in [
        (&mut choice.exclude_tags, &limits.exclude_tags),
        (&mut choice.blocked_groups, &limits.blocked_groups),
    ] {
        for value in required {
            if !fields.iter().any(|old| old.eq_ignore_ascii_case(value)) {
                fields.push(value.clone());
            }
        }
    }
    for (fields, fallback) in [
        (&mut choice.preferred_groups, &limits.preferred_groups),
        (
            &mut choice.preferred_audio_languages,
            &limits.preferred_audio_languages,
        ),
        (
            &mut choice.preferred_subtitle_languages,
            &limits.preferred_subtitle_languages,
        ),
    ] {
        if fields.is_empty() {
            fields.clone_from(fallback);
        }
    }
    if choice.allowed_protocols.is_empty() {
        choice
            .allowed_protocols
            .clone_from(&limits.allowed_protocols);
    } else if !limits.allowed_protocols.is_empty() {
        choice
            .allowed_protocols
            .retain(|p| limits.allowed_protocols.contains(p));
        if choice.allowed_protocols.is_empty() {
            // An empty list means unrestricted in the declarative schema.
            return Err(DomainError::Forbidden(
                "no permitted playback protocols".into(),
            ));
        }
    }
    Ok(())
}

fn restrict_delivery(choice: &mut DeliveryPolicyConfig, limits: &DeliveryPolicyConfig) {
    choice.allow_lossless_remux &= limits.allow_lossless_remux;
    choice.allow_audio_transcode &= limits.allow_audio_transcode;
    choice.allow_video_transcode &= limits.allow_video_transcode;
    choice.prefer_direct_redirect &= limits.prefer_direct_redirect;
    choice.preserve_ass_subtitles |= limits.preserve_ass_subtitles;
    choice.preserve_embedded_fonts |= limits.preserve_embedded_fonts;
    choice.preserve_chapters |= limits.preserve_chapters;
    choice.preserve_hdr_metadata |= limits.preserve_hdr_metadata;
    choice.max_concurrent_transforms = choice
        .max_concurrent_transforms
        .min(limits.max_concurrent_transforms);
    choice.max_failover_attempts = choice
        .max_failover_attempts
        .min(limits.max_failover_attempts);
    choice.resolution_deadline_ms = choice
        .resolution_deadline_ms
        .min(limits.resolution_deadline_ms);
}
