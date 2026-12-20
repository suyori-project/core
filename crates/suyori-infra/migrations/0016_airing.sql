ALTER TABLE canonical_media
    ADD COLUMN backdrop_url TEXT,
    ADD COLUMN next_airing_episode INTEGER CHECK (next_airing_episode > 0),
    ADD COLUMN next_airing_at TIMESTAMPTZ;

-- aired_at already holds UTC instants, including future premieres.
ALTER TABLE canonical_episodes
    ADD COLUMN still_url TEXT,
    ADD COLUMN is_filler BOOLEAN,
    ADD COLUMN is_recap BOOLEAN,
    ADD COLUMN external_ids_json JSONB NOT NULL DEFAULT '[]',
    ADD COLUMN field_sources JSONB NOT NULL DEFAULT '{}';

CREATE INDEX canonical_airing_schedule
    ON canonical_episodes (aired_at, canonical_media_id, canonical_episode_id)
    WHERE aired_at IS NOT NULL;

-- Keep the start of this Watching interval independent of progress updates.
-- Existing entries subscribe from migration time, never to historical episodes.
ALTER TABLE library_entries ADD COLUMN watching_since TIMESTAMPTZ;
UPDATE library_entries SET watching_since=NOW() WHERE status='watching';

CREATE FUNCTION track_watching_interval() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.status <> 'watching' THEN
        NEW.watching_since := NULL;
    ELSIF TG_OP = 'INSERT' OR OLD.status <> 'watching' THEN
        NEW.watching_since := NOW();
    ELSE
        NEW.watching_since := OLD.watching_since;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER watching_interval BEFORE INSERT OR UPDATE OF status ON library_entries
    FOR EACH ROW EXECUTE FUNCTION track_watching_interval();

CREATE INDEX watching_airings ON library_entries (canonical_media_id, watching_since)
    WHERE status='watching';

-- Keep the deduplication key after the delivery queue prunes completed jobs.
CREATE TABLE episode_airing_notices (
    profile_id UUID NOT NULL REFERENCES profiles(profile_id) ON DELETE CASCADE,
    canonical_episode_id UUID NOT NULL REFERENCES canonical_episodes(canonical_episode_id) ON DELETE CASCADE,
    PRIMARY KEY (profile_id, canonical_episode_id)
);
