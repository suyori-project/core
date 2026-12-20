-- One incident lasts until a healthy probe, regardless of replica restarts.
CREATE TABLE notification_incidents (
    plugin_id TEXT PRIMARY KEY,
    detected_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- A profile can have at most one pending state per presence destination.
-- A NULL session requests a clear. It must survive session/profile deletion
-- long enough to revoke the remote activity. Do not persist titles or URLs.
CREATE TABLE playback_presence (
    profile_id UUID NOT NULL,
    plugin_id TEXT NOT NULL,
    owner_user_id UUID,
    session_id UUID,
    media_id UUID,
    episode_id UUID,
    recorded_at TIMESTAMPTZ NOT NULL,
    position_seconds DOUBLE PRECISION,
    duration_seconds DOUBLE PRECISION,
    paused BOOLEAN,
    revision UUID NOT NULL,
    delivered_at TIMESTAMPTZ,
    attempts INTEGER NOT NULL DEFAULT 0,
    available_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    claim_id UUID,
    locked_until TIMESTAMPTZ,
    PRIMARY KEY (profile_id,plugin_id),
    CHECK ((session_id IS NULL) = (media_id IS NULL)),
    CHECK ((session_id IS NULL) = (owner_user_id IS NULL)),
    CHECK ((claim_id IS NULL) = (locked_until IS NULL))
);
CREATE INDEX playback_presence_due ON playback_presence(plugin_id, available_at)
    WHERE delivered_at IS NULL;
CREATE UNIQUE INDEX playback_presence_claim ON playback_presence(claim_id) WHERE claim_id IS NOT NULL;
