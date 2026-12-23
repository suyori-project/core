-- Server-mediated media-relay grants (AEAD-encrypted upstream details) and
-- monotonic revocation log shared across Core replicas (ADR-0011).

CREATE TABLE relay_grants (
    grant_id TEXT PRIMARY KEY,
    session_id UUID NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('stream', 'asset')),
    revision BIGINT NOT NULL DEFAULT 1,
    grant_aead BYTEA NOT NULL,
    nonce BYTEA NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    revoked_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX relay_grants_session_idx ON relay_grants (session_id);
CREATE INDEX relay_grants_expires_idx ON relay_grants (expires_at);

CREATE TABLE relay_revocations (
    sequence BIGSERIAL PRIMARY KEY,
    kind TEXT NOT NULL CHECK (kind IN ('session_revoked', 'grant_revoked')),
    session_id TEXT NOT NULL DEFAULT '',
    grant_id TEXT NOT NULL DEFAULT '',
    reason TEXT NOT NULL DEFAULT '',
    emitted_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX relay_revocations_emitted_idx ON relay_revocations (emitted_at);
