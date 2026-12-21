mod traits;
use std::collections::BTreeMap;
use suyori_config::{DeliveryPolicyConfig, RankingProfileConfig};

use super::{
    CandidateAvailabilityState, CandidateInput, ClientProfile, DeliveryMode,
    FallbackDecisionRecord, IntelSignal, RankedCandidate, StreamSpec,
    delivery::predict_delivery_mode, parse_release_title,
};

impl RankedCandidate {
    /// Stable order for initial discoveries and for subsequently measured choices.
    pub fn preference_order(&self, other: &Self) -> std::cmp::Ordering {
        other.total_score.cmp(&self.total_score).then_with(|| {
            self.candidate
                .candidate_id
                .cmp(&other.candidate.candidate_id)
        })
    }
}

/// Filter candidates by hard declarative guardrails and rank the survivors deterministically.
pub fn rank_candidates(
    candidates: &[CandidateInput],
    signals: &[IntelSignal],
    profile: &RankingProfileConfig,
    client: &ClientProfile,
    delivery_policy: &DeliveryPolicyConfig,
) -> (Vec<RankedCandidate>, Vec<FallbackDecisionRecord>) {
    let mut decisions = Vec::new();
    let mut signal_index: BTreeMap<&str, Vec<&IntelSignal>> = BTreeMap::new();
    for sig in signals {
        if let Some(pack) = &sig.pack_id
            && !profile.rule_packs.is_empty()
            && !profile.rule_packs.contains(pack)
        {
            continue;
        }
        signal_index
            .entry(sig.candidate_id.as_str())
            .or_default()
            .push(sig);
    }

    let mut ranked = Vec::new();
    for cand in candidates {
        // Hard guardrail 1: cached_only
        if profile.cached_only
            && !matches!(
                cand.availability,
                CandidateAvailabilityState::InstantCached
                    | CandidateAvailabilityState::OnDemandStreamable
            )
        {
            decisions.push(FallbackDecisionRecord {
                step: "guardrail".into(),
                candidate_id: cand.candidate_id.clone(),
                outcome: "rejected".into(),
                reason: "rejected by ranking_profile.cached_only=true (candidate not cached)"
                    .into(),
            });
            continue;
        }

        if cand.availability == CandidateAvailabilityState::Unavailable {
            decisions.push(FallbackDecisionRecord {
                step: "guardrail".into(),
                candidate_id: cand.candidate_id.clone(),
                outcome: "rejected".into(),
                reason: "candidate unavailable from source plugin".into(),
            });
            continue;
        }

        // Hard guardrail 2: allowed_protocols
        if !profile.allowed_protocols.is_empty()
            && !profile
                .allowed_protocols
                .iter()
                .any(|p| p.eq_ignore_ascii_case(&cand.protocol))
        {
            decisions.push(FallbackDecisionRecord {
                step: "guardrail".into(),
                candidate_id: cand.candidate_id.clone(),
                outcome: "rejected".into(),
                reason: format!("protocol `{}` excluded by ranking_profile", cand.protocol),
            });
            continue;
        }

        // Hard guardrail 3: max_size_bytes
        if let Some(max_bytes) = profile.max_size_bytes
            && (cand.size_bytes == 0 || cand.size_bytes > max_bytes)
        {
            decisions.push(FallbackDecisionRecord {
                step: "guardrail".into(),
                candidate_id: cand.candidate_id.clone(),
                outcome: "rejected".into(),
                reason: format!(
                    "size {} bytes is unknown or exceeds max_size_bytes {}",
                    cand.size_bytes, max_bytes
                ),
            });
            continue;
        }

        let parsed = traits::observations(cand);
        if let Some(reason) = traits::rejected(profile, &parsed) {
            decisions.push(FallbackDecisionRecord {
                step: "guardrail".into(),
                candidate_id: cand.candidate_id.clone(),
                outcome: "rejected".into(),
                reason,
            });
            continue;
        }
        let mut score: i32 = match cand.availability {
            CandidateAvailabilityState::InstantCached => 300,
            CandidateAvailabilityState::OnDemandStreamable => 200,
            CandidateAvailabilityState::UncachedDownloadRequired => 0,
            CandidateAvailabilityState::Unavailable => -1000,
        };

        score += traits::bonus(profile, &parsed);
        let mut badges = traits::badges(&parsed);
        if let Some(h) = parsed.height {
            badges.push(format!("{h}p"));
            if client.max_height == 0 || h <= client.max_height {
                score += match h {
                    2160 => 120,
                    1080 => 100,
                    720 => 60,
                    _ => 20,
                };
            } else {
                score -= 150;
            }
        }
        if parsed.is_dual_audio {
            badges.push("Dual Audio".into());
        }
        if parsed.is_bluray || parsed.is_remux {
            badges.push(if parsed.is_remux { "Remux" } else { "BD" }.into());
            score += 40;
        }

        // Apply release intelligence signals + operator signal_weights overrides.
        if let Some(cand_signals) = signal_index.get(cand.candidate_id.as_str()) {
            for sig in cand_signals {
                let weight = profile
                    .signal_weights
                    .get(&sig.signal_key)
                    .copied()
                    .unwrap_or(sig.score_delta_hint);
                score = score.saturating_add(weight);
                for badge in &sig.badges {
                    if !badges.contains(badge) {
                        badges.push(badge.clone());
                    }
                }
            }
        }

        // Capability-aware direct-play compatibility prediction bonus.
        let predicted_spec = StreamSpec {
            source_plugin_id: cand.source_plugin_id.clone(),
            container: parsed.container.clone().unwrap_or_default(),
            video_codec: parsed.video_codec.clone().unwrap_or_default(),
            audio_codec: parsed.audio_codec.clone().unwrap_or_default(),
            hdr_profile: parsed
                .compatible_hdr(&parsed.hdr_profile, &client.hdr_profiles)
                .into(),
            height: parsed.height.unwrap_or_default(),
            bit_depth: parsed.bit_depth,
            audio_channels: parsed.audio_channels,
            supports_direct_redirect: cand.protocol != "storage_path"
                && delivery_policy.prefer_direct_redirect,
        };
        let predicted_mode = predict_delivery_mode(&predicted_spec, client, delivery_policy);
        score = score.saturating_add(match predicted_mode {
            DeliveryMode::DirectRedirect => 150,
            DeliveryMode::DirectStream => 120,
            DeliveryMode::LosslessRemux => 40,
            DeliveryMode::AudioTranscode => 10,
            DeliveryMode::VideoTranscode | DeliveryMode::Unavailable => -100,
        });

        decisions.push(FallbackDecisionRecord {
            step: "ranking".into(),
            candidate_id: cand.candidate_id.clone(),
            outcome: "accepted".into(),
            reason: format!("scored {score} (predicted {:?})", predicted_mode),
        });

        ranked.push(RankedCandidate {
            candidate: cand.clone(),
            parsed,
            total_score: score,
            badges,
            predicted_mode,
        });
    }

    ranked.sort_by(RankedCandidate::preference_order);

    (ranked, decisions)
}
