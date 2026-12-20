-- A nullable origin protects pre-existing and manually preserved titles.
ALTER TABLE canonical_episodes ADD COLUMN metadata_plugin_id TEXT;

-- Provider observations are cached data. Policy stays in the server configuration.
CREATE TABLE media_ingestion (
    canonical_id UUID PRIMARY KEY REFERENCES canonical_media(canonical_id) ON DELETE CASCADE,
    numbering JSONB NOT NULL CHECK (jsonb_typeof(numbering) = 'object'),
    sources JSONB NOT NULL CHECK (jsonb_typeof(sources) = 'array'),
    config_key TEXT NOT NULL,
    refresh_after TIMESTAMPTZ NOT NULL
);

-- A target can arrive in a later batch or a different replica. Do not invent
-- incomplete canonical titles just to satisfy an edge's foreign key.
CREATE TABLE media_relation_claims (
    source_id UUID NOT NULL REFERENCES canonical_media(canonical_id) ON DELETE CASCADE,
    target_provider TEXT NOT NULL,
    target_value TEXT NOT NULL,
    relation_type TEXT NOT NULL,
    source_plugin_id TEXT NOT NULL,
    priority INTEGER NOT NULL CHECK (priority >= 0),
    PRIMARY KEY (source_id, target_provider, target_value, relation_type, source_plugin_id)
);
CREATE INDEX relation_claim_target ON media_relation_claims(target_provider, target_value);
