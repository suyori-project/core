-- A reservation uses the same owner checks and cleanup path as playback.
-- The digest only locates retries. Its key, route, handles and reply stay sealed.
ALTER TABLE playback_sessions
    ADD COLUMN acquisition_scope BYTEA UNIQUE,
    ADD COLUMN acquiring BOOLEAN NOT NULL DEFAULT FALSE,
    ADD CONSTRAINT acquisition_has_scope CHECK (NOT acquiring OR acquisition_scope IS NOT NULL);
