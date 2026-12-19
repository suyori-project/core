-- Pre-upgrade sessions used access_token_hash for both the browser cookie
-- and the bearer. Keep that column for cookies so rolling upgrades preserve
-- signed-in browsers. A refresh replaces the legacy shared credential.
ALTER TABLE user_sessions
    ADD COLUMN bearer_token_hash BYTEA UNIQUE,
    ADD COLUMN bearer_expires_at TIMESTAMPTZ,
    ADD CONSTRAINT bearer_has_deadline
        CHECK ((bearer_token_hash IS NULL) = (bearer_expires_at IS NULL));
