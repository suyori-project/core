-- At most one next-episode hint per active session across all replicas.
ALTER TABLE playback_sessions ADD COLUMN prewarm_started_at TIMESTAMPTZ;
