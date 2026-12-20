-- A local deletion can race with a remote edit. Retain that edit only
-- until the owner chooses whether to restore the title.
ALTER TABLE sync_conflicts ADD COLUMN remote_entry_json JSONB;
CREATE INDEX sync_conflict_pending_title
    ON sync_conflicts(profile_id, canonical_media_id, plugin_id, field_name) WHERE NOT resolved;
