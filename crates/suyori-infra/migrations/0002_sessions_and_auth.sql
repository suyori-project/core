-- Suyori User Sessions, OIDC/Tracker OAuth Nonce State, Playback Traces, and Idempotency Keys (v2)

ALTER TABLE users
    ADD COLUMN IF NOT EXISTS email TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS roles TEXT[] NOT NULL DEFAULT '{}';

CREATE TABLE IF NOT EXISTS user_sessions (
    session_id             UUID PRIMARY KEY,
    user_id                UUID NOT NULL REFERENCES users(user_id) ON DELETE CASCADE,
    identity_plugin_id     TEXT NOT NULL,
    access_token_hash      BYTEA NOT NULL UNIQUE,
    refresh_token_hash     BYTEA UNIQUE,
    roles                  TEXT[] NOT NULL DEFAULT '{}',
    idp_refresh_token_aead BYTEA,
    idp_refresh_nonce      BYTEA,
    expires_at             TIMESTAMPTZ NOT NULL,
    revoked_at             TIMESTAMPTZ,
    created_at             TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_seen_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_user_sessions_user ON user_sessions (user_id);
CREATE INDEX IF NOT EXISTS idx_user_sessions_expires ON user_sessions (expires_at);

CREATE TABLE IF NOT EXISTS oidc_auth_states (
    state          TEXT PRIMARY KEY,
    plugin_id      TEXT NOT NULL,
    nonce          TEXT NOT NULL,
    redirect_uri   TEXT NOT NULL,
    code_challenge TEXT NOT NULL DEFAULT '',
    expires_at     TIMESTAMPTZ NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS tracker_oauth_states (
    state        TEXT PRIMARY KEY,
    profile_id   UUID NOT NULL REFERENCES profiles(profile_id) ON DELETE CASCADE,
    user_id      UUID NOT NULL REFERENCES users(user_id) ON DELETE CASCADE,
    plugin_id    TEXT NOT NULL,
    redirect_uri TEXT NOT NULL,
    expires_at   TIMESTAMPTZ NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS playback_traces (
    trace_id                   UUID PRIMARY KEY,
    profile_id                 UUID,
    canonical_media_id         UUID,
    selected_mode              TEXT NOT NULL,
    selected_source_plugin_id  TEXT NOT NULL DEFAULT '',
    transform_worker_plugin_id TEXT NOT NULL DEFAULT '',
    decisions_json             JSONB NOT NULL DEFAULT '[]'::jsonb,
    evaluated_at               TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_playback_traces_eval ON playback_traces (evaluated_at DESC);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    idempotency_key TEXT PRIMARY KEY,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
