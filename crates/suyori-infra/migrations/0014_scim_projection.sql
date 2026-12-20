-- A live directory binding is authoritative for account state and memberships.
-- Deleted accounts stay inactive, with no binding, even under JIT login.
ALTER TABLE users ADD COLUMN scim_id TEXT;
CREATE UNIQUE INDEX users_scim_resource ON users (identity_plugin_id, scim_id)
    WHERE scim_id IS NOT NULL;

-- Committed before a remote write. Cleared in the same transaction as the
-- local projection. No credentials, request bodies or configuration are stored.
CREATE TABLE scim_projections (
    identity_plugin_id TEXT PRIMARY KEY,
    pending BOOLEAN NOT NULL
);
