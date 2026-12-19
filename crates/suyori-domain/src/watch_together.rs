//! Infrastructure-agnostic Watch Together room state machine (ADR-0008).
//!
//! Rooms store authoritative state with monotonic playback clock projection and
//! optimistic concurrency revisions; transport delivery is delegated to `EventBus`
//! and `ClientTransport`.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::DomainError;

/// Default maximum drift before clients execute a corrective seek.
pub const DEFAULT_DRIFT_TOLERANCE_SECONDS: f64 = 0.75;

/// Authoritative Watch Together room state.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WatchTogetherRoomState {
    /// Unique room UUIDv7.
    pub room_id: Uuid,
    /// Host profile UUID controlling playback state.
    pub host_profile_id: Uuid,
    /// Canonical media UUID being watched.
    pub canonical_media_id: Uuid,
    /// Optional canonical episode UUID.
    pub canonical_episode_id: Option<Uuid>,
    /// Whether playback is currently running.
    pub playing: bool,
    /// Anchor playback position in seconds at `state_timestamp`.
    pub position_seconds: f64,
    /// Active playback speed multiplier (`0.25..=4.0`).
    pub playback_rate: f64,
    /// Monotonically increasing optimistic concurrency revision.
    pub revision: u64,
    /// UTC timestamp when `position_seconds` was recorded.
    pub state_timestamp: OffsetDateTime,
    /// Active participant profile UUIDs (always includes host while open).
    pub participants: BTreeSet<Uuid>,
}

/// Outcome of leaving a Watch Together room.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeaveOutcome {
    /// Room remains active (host unchanged or transferred).
    RemainsOpen,
    /// Last participant left; room should be closed/removed.
    ClosedEmpty,
}

impl WatchTogetherRoomState {
    /// Create a new Watch Together room paused at `0.0s` (revision 1).
    pub fn create(
        host_profile_id: Uuid,
        canonical_media_id: Uuid,
        canonical_episode_id: Option<Uuid>,
        now: OffsetDateTime,
    ) -> Self {
        let mut participants = BTreeSet::new();
        participants.insert(host_profile_id);
        Self {
            room_id: Uuid::now_v7(),
            host_profile_id,
            canonical_media_id,
            canonical_episode_id,
            playing: false,
            position_seconds: 0.0,
            playback_rate: 1.0,
            revision: 1,
            state_timestamp: now,
            participants,
        }
    }

    /// Project the authoritative playback position at `now`.
    pub fn projected_position(&self, now: OffsetDateTime) -> f64 {
        if !self.playing {
            return self.position_seconds.max(0.0);
        }
        let elapsed = (now - self.state_timestamp).as_seconds_f64();
        (self.position_seconds + elapsed.max(0.0) * self.playback_rate).max(0.0)
    }

    /// Add a participant to the room (idempotent).
    pub fn join(&mut self, profile_id: Uuid, now: OffsetDateTime) {
        if self.participants.insert(profile_id) {
            self.revision = self.revision.saturating_add(1);
            self.position_seconds = self.projected_position(now);
            self.state_timestamp = now;
        }
    }

    /// Remove a participant; cleanly transfers host if the host departs while others remain.
    pub fn leave(&mut self, profile_id: Uuid, now: OffsetDateTime) -> LeaveOutcome {
        if !self.participants.remove(&profile_id) {
            return LeaveOutcome::RemainsOpen;
        }
        self.position_seconds = self.projected_position(now);
        if self.participants.is_empty() {
            return LeaveOutcome::ClosedEmpty;
        }
        if self.host_profile_id == profile_id
            && let Some(&next_host) = self.participants.iter().next()
        {
            self.host_profile_id = next_host;
        }
        self.revision = self.revision.saturating_add(1);
        self.state_timestamp = now;
        LeaveOutcome::RemainsOpen
    }

    /// Apply a synchronized play/pause/seek/rate transition with optimistic revision locking.
    ///
    /// Only the active host may mutate playback state.
    pub fn apply_sync(
        &mut self,
        actor_profile_id: Uuid,
        playing: bool,
        position_seconds: f64,
        playback_rate: f64,
        expected_revision: u64,
        now: OffsetDateTime,
    ) -> Result<(), DomainError> {
        if actor_profile_id != self.host_profile_id {
            return Err(DomainError::Forbidden(
                "only the active Watch Together room host may update playback state".into(),
            ));
        }
        if expected_revision != self.revision {
            return Err(DomainError::RevisionMismatch {
                expected: expected_revision,
                actual: self.revision,
            });
        }
        if !position_seconds.is_finite() || position_seconds < 0.0 {
            return Err(DomainError::DomainViolation(
                "Watch Together position_seconds must be finite and non-negative".into(),
            ));
        }
        if !playback_rate.is_finite() || !(0.25..=4.0).contains(&playback_rate) {
            return Err(DomainError::DomainViolation(
                "Watch Together playback_rate must be within 0.25..=4.0".into(),
            ));
        }

        self.playing = playing;
        self.position_seconds = position_seconds;
        self.playback_rate = playback_rate;
        self.revision = self.revision.saturating_add(1);
        self.state_timestamp = now;
        Ok(())
    }
}

/// Determine whether a participant's local clock has drifted beyond tolerance.
pub fn needs_seek_correction(
    client_position_seconds: f64,
    server_projected_seconds: f64,
    tolerance_seconds: f64,
) -> bool {
    (client_position_seconds - server_projected_seconds).abs() > tolerance_seconds.max(0.0)
}
