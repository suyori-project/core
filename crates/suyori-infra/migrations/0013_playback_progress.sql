-- The episode table already retains positions. Preserve the equivalent
-- whole-title resume point when a client reports without an episode.
CREATE TABLE playback_progress (
    profile_id UUID NOT NULL REFERENCES profiles(profile_id) ON DELETE CASCADE,
    canonical_media_id UUID NOT NULL REFERENCES canonical_media(canonical_id) ON DELETE CASCADE,
    position_seconds DOUBLE PRECISION NOT NULL CHECK (position_seconds >= 0 AND position_seconds < 'Infinity'),
    duration_seconds DOUBLE PRECISION NOT NULL CHECK (duration_seconds >= 0 AND duration_seconds < 'Infinity'),
    recorded_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (profile_id, canonical_media_id)
);
