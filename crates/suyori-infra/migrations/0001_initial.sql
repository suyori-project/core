-- Suyori Canonical Media, Library Sync, Presence, Outbox, Leases, and Watch Together Schema (v1)
-- Operational configuration is NEVER stored in PostgreSQL (ADR-0003).

-- ---------------------------------------------------------------------------
-- 1. Canonical 3-Domain Media Graph (Anime | Show | Movie)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS canonical_media (
    canonical_id      UUID PRIMARY KEY,
    domain            TEXT NOT NULL CHECK (domain IN ('anime', 'show', 'movie')),
    anime_format      TEXT CHECK (anime_format IN ('tv', 'movie', 'ova', 'ona', 'special', 'music')),
    release_status    TEXT NOT NULL DEFAULT 'unknown',
    primary_title     TEXT NOT NULL,
    titles_json       JSONB NOT NULL DEFAULT '[]'::jsonb,
    synopses_json     JSONB NOT NULL DEFAULT '[]'::jsonb,
    release_year      INTEGER,
    started_at        TIMESTAMPTZ,
    ended_at          TIMESTAMPTZ,
    total_episodes    INTEGER,
    runtime_seconds   INTEGER,
    genres            TEXT[] NOT NULL DEFAULT '{}',
    tags              TEXT[] NOT NULL DEFAULT '{}',
    studios           TEXT[] NOT NULL DEFAULT '{}',
    community_score   REAL,
    artwork_json      JSONB NOT NULL DEFAULT '[]'::jsonb,
    is_adult          BOOLEAN NOT NULL DEFAULT FALSE,
    franchise_root_id UUID,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_canonical_media_domain ON canonical_media (domain);
CREATE INDEX IF NOT EXISTS idx_canonical_media_franchise ON canonical_media (franchise_root_id);

CREATE TABLE IF NOT EXISTS media_external_ids (
    canonical_id     UUID NOT NULL REFERENCES canonical_media(canonical_id) ON DELETE CASCADE,
    provider         TEXT NOT NULL,
    domain           TEXT NOT NULL CHECK (domain IN ('anime', 'show', 'movie')),
    external_value   TEXT NOT NULL,
    confidence       REAL NOT NULL DEFAULT 1.0,
    source_plugin_id TEXT NOT NULL,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (provider, domain, external_value)
);

CREATE INDEX IF NOT EXISTS idx_media_ext_canonical ON media_external_ids (canonical_id);

CREATE TABLE IF NOT EXISTS media_relations (
    source_id     UUID NOT NULL REFERENCES canonical_media(canonical_id) ON DELETE CASCADE,
    target_id     UUID NOT NULL REFERENCES canonical_media(canonical_id) ON DELETE CASCADE,
    relation_type TEXT NOT NULL CHECK (relation_type IN (
        'prequel', 'sequel', 'side_story', 'spin_off',
        'adaptation', 'parent', 'summary', 'alternative', 'collection'
    )),
    source_plugin_id TEXT NOT NULL,
    PRIMARY KEY (source_id, target_id, relation_type)
);

CREATE INDEX IF NOT EXISTS idx_media_relations_target ON media_relations (target_id, relation_type);

CREATE TABLE IF NOT EXISTS canonical_episodes (
    canonical_episode_id UUID PRIMARY KEY,
    canonical_media_id   UUID NOT NULL REFERENCES canonical_media(canonical_id) ON DELETE CASCADE,
    kind                 TEXT NOT NULL CHECK (kind IN ('regular', 'special', 'credit', 'trailer', 'parody', 'other')),
    season_number        INTEGER,
    episode_number       INTEGER NOT NULL,
    absolute_number      INTEGER,
    titles_json          JSONB NOT NULL DEFAULT '[]'::jsonb,
    aired_at             TIMESTAMPTZ,
    runtime_seconds      INTEGER
);

CREATE INDEX IF NOT EXISTS idx_canonical_episodes_media ON canonical_episodes (canonical_media_id, kind, episode_number);

-- ---------------------------------------------------------------------------
-- 2. Users, Profiles, and AEAD Envelope-Encrypted Tracker OAuth Links
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS users (
    user_id            UUID PRIMARY KEY,
    identity_plugin_id TEXT NOT NULL,
    external_subject   TEXT NOT NULL,
    username           TEXT NOT NULL,
    display_name       TEXT NOT NULL,
    active             BOOLEAN NOT NULL DEFAULT TRUE,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (identity_plugin_id, external_subject)
);

CREATE TABLE IF NOT EXISTS profiles (
    profile_id           UUID PRIMARY KEY,
    user_id              UUID NOT NULL REFERENCES users(user_id) ON DELETE CASCADE,
    name                 TEXT NOT NULL,
    is_default           BOOLEAN NOT NULL DEFAULT FALSE,
    playback_prefs_json  JSONB NOT NULL DEFAULT '{}'::jsonb,
    shelf_overrides_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_profiles_user ON profiles (user_id);

CREATE TABLE IF NOT EXISTS profile_tracker_links (
    profile_id              UUID NOT NULL REFERENCES profiles(profile_id) ON DELETE CASCADE,
    plugin_id               TEXT NOT NULL,
    account_handle          TEXT NOT NULL,
    encrypted_tokens_aead   BYTEA NOT NULL,
    aead_nonce              BYTEA NOT NULL,
    declaratively_managed   BOOLEAN NOT NULL DEFAULT FALSE,
    last_watermark          TEXT,
    last_synced_at          TIMESTAMPTZ,
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (profile_id, plugin_id)
);

-- ---------------------------------------------------------------------------
-- 3. Canonical Library State, Per-Tracker 3-Way Sync Snapshots, & Conflicts
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS library_entries (
    profile_id          UUID NOT NULL REFERENCES profiles(profile_id) ON DELETE CASCADE,
    canonical_media_id  UUID NOT NULL REFERENCES canonical_media(canonical_id) ON DELETE CASCADE,
    status              TEXT NOT NULL CHECK (status IN (
        'watching', 'rewatching', 'paused', 'completed', 'plan_to_watch', 'dropped'
    )),
    progress_count      INTEGER NOT NULL DEFAULT 0 CHECK (progress_count >= 0),
    rewatch_count       INTEGER NOT NULL DEFAULT 0 CHECK (rewatch_count >= 0),
    score_normalized    INTEGER CHECK (score_normalized BETWEEN 0 AND 100),
    started_at          TIMESTAMPTZ,
    completed_at        TIMESTAMPTZ,
    last_watched_at     TIMESTAMPTZ,
    notes               TEXT NOT NULL DEFAULT '',
    is_private          BOOLEAN NOT NULL DEFAULT FALSE,
    custom_lists        TEXT[] NOT NULL DEFAULT '{}',
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (profile_id, canonical_media_id)
);

CREATE INDEX IF NOT EXISTS idx_library_profile_status ON library_entries (profile_id, status);

CREATE TABLE IF NOT EXISTS watched_episodes (
    profile_id           UUID NOT NULL REFERENCES profiles(profile_id) ON DELETE CASCADE,
    canonical_media_id   UUID NOT NULL REFERENCES canonical_media(canonical_id) ON DELETE CASCADE,
    canonical_episode_id UUID NOT NULL REFERENCES canonical_episodes(canonical_episode_id) ON DELETE CASCADE,
    position_seconds     DOUBLE PRECISION NOT NULL DEFAULT 0,
    duration_seconds     DOUBLE PRECISION NOT NULL DEFAULT 0,
    completed            BOOLEAN NOT NULL DEFAULT FALSE,
    watched_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (profile_id, canonical_episode_id)
);

CREATE TABLE IF NOT EXISTS tracker_sync_snapshots (
    profile_id          UUID NOT NULL REFERENCES profiles(profile_id) ON DELETE CASCADE,
    plugin_id           TEXT NOT NULL,
    canonical_media_id  UUID NOT NULL REFERENCES canonical_media(canonical_id) ON DELETE CASCADE,
    remote_entry_id     TEXT NOT NULL DEFAULT '',
    snapshot_json       JSONB NOT NULL,
    synced_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (profile_id, plugin_id, canonical_media_id)
);

CREATE TABLE IF NOT EXISTS sync_conflicts (
    conflict_id         UUID PRIMARY KEY,
    profile_id          UUID NOT NULL REFERENCES profiles(profile_id) ON DELETE CASCADE,
    canonical_media_id  UUID NOT NULL REFERENCES canonical_media(canonical_id) ON DELETE CASCADE,
    plugin_id           TEXT NOT NULL,
    field_name          TEXT NOT NULL,
    local_value         TEXT NOT NULL,
    remote_value        TEXT NOT NULL,
    resolved            BOOLEAN NOT NULL DEFAULT FALSE,
    detected_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    resolved_at         TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_sync_conflicts_open ON sync_conflicts (profile_id, resolved) WHERE NOT resolved;

-- ---------------------------------------------------------------------------
-- 4. Modular PostgreSQL HA Infrastructure Backing Tables (ADR-0008)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS infra_outbox (
    event_id      UUID PRIMARY KEY,
    topic         TEXT NOT NULL,
    payload_json  JSONB NOT NULL,
    attempts      INTEGER NOT NULL DEFAULT 0,
    available_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    locked_until  TIMESTAMPTZ,
    completed_at  TIMESTAMPTZ,
    last_error    TEXT,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_infra_outbox_pending
    ON infra_outbox (topic, available_at)
    WHERE completed_at IS NULL;

CREATE TABLE IF NOT EXISTS infra_leases (
    lease_key    TEXT PRIMARY KEY,
    holder_id    TEXT NOT NULL,
    expires_at   TIMESTAMPTZ NOT NULL,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNLOGGED TABLE IF NOT EXISTS infra_cache (
    cache_key     TEXT PRIMARY KEY,
    payload       BYTEA NOT NULL,
    fresh_until   TIMESTAMPTZ NOT NULL,
    stale_until   TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_infra_cache_stale ON infra_cache (stale_until);

CREATE UNLOGGED TABLE IF NOT EXISTS infra_presence (
    profile_id    UUID PRIMARY KEY,
    payload_json  JSONB NOT NULL,
    expires_at    TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS watch_together_rooms (
    room_id         UUID PRIMARY KEY,
    host_profile_id UUID NOT NULL REFERENCES profiles(profile_id) ON DELETE CASCADE,
    media_id        UUID NOT NULL REFERENCES canonical_media(canonical_id) ON DELETE CASCADE,
    episode_id      UUID,
    state_json      JSONB NOT NULL,
    revision        BIGINT NOT NULL DEFAULT 1,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
