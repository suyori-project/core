-- Tracker rows contain only routing IDs and field-clear flags. Credentials and
-- personal library data are loaded from the owning profile at delivery time.
ALTER TABLE infra_outbox
    ADD COLUMN profile_id UUID,
    ADD COLUMN plugin_id TEXT,
    ADD COLUMN canonical_media_id UUID REFERENCES canonical_media(canonical_id) ON DELETE CASCADE,
    ADD COLUMN claim_id UUID,
    ADD COLUMN dead_lettered_at TIMESTAMPTZ,
    ADD CONSTRAINT outbox_tracker_link FOREIGN KEY (profile_id, plugin_id)
        REFERENCES profile_tracker_links(profile_id, plugin_id) ON DELETE CASCADE;
CREATE UNIQUE INDEX outbox_current_change
    ON infra_outbox(profile_id, plugin_id, canonical_media_id)
    WHERE profile_id IS NOT NULL AND completed_at IS NULL;
CREATE INDEX outbox_tracker_counts ON infra_outbox(plugin_id, dead_lettered_at)
    WHERE completed_at IS NULL AND plugin_id IS NOT NULL;
CREATE INDEX outbox_completed ON infra_outbox(completed_at) WHERE completed_at IS NOT NULL;
CREATE INDEX tracker_links_for_poll ON profile_tracker_links(plugin_id, profile_id);
CREATE INDEX idempotency_expiry ON idempotency_keys(created_at);
CREATE INDEX oidc_state_expiry ON oidc_auth_states(expires_at);
CREATE INDEX tracker_state_expiry ON tracker_oauth_states(expires_at);
CREATE INDEX lease_expiry ON infra_leases(expires_at);
CREATE INDEX presence_expiry ON infra_presence(expires_at);
