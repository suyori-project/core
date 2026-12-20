//! Adapt richer local state to the provider's capabilities.
use super::{
    LibraryEntryState, RemotePushPayload, SyncReconcilePolicy, TrackerCapabilities,
    UnsupportedStatusStrategy,
};

/// Convert a provider-native score (e.g. 7.5/10 or 85/100) into Suyori's `0..=100` scale.
pub fn scale_score_to_normalized(raw_score: f32, score_max: u32) -> Option<u8> {
    if score_max == 0 || !raw_score.is_finite() || raw_score < 0.0 {
        return None;
    }
    let ratio = (raw_score / score_max as f32).clamp(0.0, 1.0);
    Some((ratio * 100.0).round() as u8)
}

/// Convert Suyori's `0..=100` normalized score into a provider's `(score_max, score_step)` scale.
pub fn scale_score_from_normalized(normalized: u8, score_max: u32, score_step: f32) -> Option<f32> {
    if score_max == 0 {
        return None;
    }
    let clamped = f32::from(normalized.min(100));
    let raw = (clamped / 100.0) * score_max as f32;
    let step = if score_step.is_finite() && score_step > 0.0 {
        score_step
    } else {
        1.0
    };
    let quantized = (raw / step).round() * step;
    Some(quantized.clamp(0.0, score_max as f32))
}

/// Build an outbound push payload while enforcing capability-safe degradation.
pub fn prepare_remote_push(
    state: &LibraryEntryState,
    caps: &TrackerCapabilities,
    policy: &SyncReconcilePolicy,
) -> RemotePushPayload {
    let status = if caps.supported_statuses.contains(&state.status) {
        Some(state.status)
    } else {
        match policy.unsupported_status_strategy {
            UnsupportedStatusStrategy::SkipStatusPush => None,
            UnsupportedStatusStrategy::MapToFallback => policy
                .status_fallback_map
                .get(&state.status)
                .copied()
                .filter(|mapped| caps.supported_statuses.contains(mapped)),
        }
    };

    RemotePushPayload {
        status,
        progress_count: state.progress_count,
        rewatch_count: caps.supports_rewatch_count.then_some(state.rewatch_count),
        score_normalized: if caps.score_max > 0 {
            state.score_normalized
        } else {
            None
        },
        notes: caps.supports_notes.then(|| state.notes.clone()),
        is_private: caps.supports_private_flag.then_some(state.is_private),
        custom_lists: caps
            .supports_custom_lists
            .then(|| state.custom_lists.clone()),
    }
}
