-- A profile owns the ordered result, including an authoritative empty page.
-- Definitions and provider credentials stay in declarative configuration.
CREATE TABLE discovery_snapshots (
    profile_id UUID NOT NULL REFERENCES profiles(profile_id) ON DELETE CASCADE,
    catalog_id TEXT NOT NULL,
    domain TEXT NOT NULL CHECK (domain IN ('anime','show','movie')),
    input_digest BYTEA NOT NULL CHECK (octet_length(input_digest) = 32),
    media_ids UUID[] NOT NULL,
    refreshed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (profile_id, catalog_id)
);

CREATE INDEX discovery_library_seeds ON library_entries
    (profile_id, score_normalized DESC NULLS LAST, updated_at DESC);
CREATE INDEX discovery_identifier_lookup ON media_external_ids
    (canonical_id, domain, provider);
