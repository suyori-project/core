-- An opaque per-playback ID permits teardown on any replica after a restart.
-- Only encrypted source / transform handles and subtitle references are retained.
CREATE TABLE playback_sessions (
    session_id UUID PRIMARY KEY,
    profile_id UUID NOT NULL REFERENCES profiles(profile_id) ON DELETE CASCADE,
    resources_aead BYTEA NOT NULL,
    nonce BYTEA NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    stopping_until TIMESTAMPTZ
);
CREATE INDEX playback_sessions_expiry ON playback_sessions (expires_at);
ALTER TABLE playback_traces ADD COLUMN selected_hw_accel TEXT NOT NULL DEFAULT 'none';
