-- Keep raw provider observations for repair. A NULL owner quarantines an
-- ambiguous historical mapping instead of assigning it by row order.
CREATE TABLE episode_id_owners (
    provider TEXT NOT NULL,
    domain TEXT NOT NULL CHECK (domain IN ('anime','show','movie')),
    scope TEXT NOT NULL,
    external_value TEXT NOT NULL,
    canonical_episode_id UUID REFERENCES canonical_episodes(canonical_episode_id) ON DELETE CASCADE,
    PRIMARY KEY (provider, domain, scope, external_value)
);

CREATE INDEX episode_id_by_owner ON episode_id_owners(canonical_episode_id);

-- Only provider-wide IDs share a namespace across titles. A local episode
-- number, even from the same adapter, is meaningful only within its parent.
CREATE VIEW episode_id_claims AS
SELECT canonical_media_id, canonical_episode_id, domain, provider, data, position,
       CASE WHEN provider IN ('imdb','tmdb','tvdb','anidb_episode') THEN 'provider'
            ELSE canonical_media_id::text END AS scope,
       CASE WHEN provider = 'imdb' THEN NULLIF(ltrim(regexp_replace(value, '^tt', ''), '0'), '')
            WHEN provider IN ('tmdb','tvdb','anidb_episode') THEN NULLIF(ltrim(value, '0'), '')
            ELSE value END AS external_value
FROM (
    SELECT e.canonical_media_id, e.canonical_episode_id, m.domain,
           lower(btrim(id.data->>'provider')) AS provider,
           CASE WHEN lower(btrim(id.data->>'provider'))='imdb' THEN lower(btrim(id.data->>'value'))
                ELSE btrim(id.data->>'value') END AS value, id.data, id.position
    FROM canonical_episodes e JOIN canonical_media m ON m.canonical_id=e.canonical_media_id
    CROSS JOIN LATERAL jsonb_array_elements(
        CASE WHEN jsonb_typeof(e.external_ids_json)='array' THEN e.external_ids_json ELSE '[]'::jsonb END
    ) WITH ORDINALITY AS id(data,position)
    WHERE id.data->>'domain'=m.domain
) claims
WHERE provider ~ '^[a-z0-9_.-]{1,128}$' AND length(value) BETWEEN 1 AND 256
  AND CASE WHEN provider='imdb' THEN value ~ '^(tt)?[0-9]+$'
           WHEN provider IN ('tmdb','tvdb','anidb_episode') THEN value ~ '^[0-9]+$'
           ELSE TRUE END;

-- Backfill all existing entries and use the same conflict policy for new
-- observations. The unique key serializes simultaneous replica refreshes.
CREATE FUNCTION bind_episode_ids(titles UUID[]) RETURNS void LANGUAGE SQL AS $$
    INSERT INTO episode_id_owners(provider,domain,scope,external_value,canonical_episode_id)
    SELECT provider,domain,scope,external_value,
           CASE WHEN count(DISTINCT canonical_episode_id)=1
                THEN min(canonical_episode_id::text)::uuid END
    FROM episode_id_claims
    WHERE external_value IS NOT NULL AND (titles IS NULL OR canonical_media_id=ANY(titles))
    GROUP BY provider, domain, scope, external_value
    ORDER BY provider, domain, scope, external_value
    ON CONFLICT DO NOTHING;
$$;

SELECT bind_episode_ids(NULL);

CREATE FUNCTION bind_changed_episode_ids() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    touched UUID[];
BEGIN
    SELECT array_agg(DISTINCT canonical_media_id) INTO touched
    FROM changed WHERE external_ids_json <> '[]'::jsonb;
    IF touched IS NOT NULL THEN
        PERFORM bind_episode_ids(touched);
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER bind_inserted_episode_ids AFTER INSERT ON canonical_episodes
    REFERENCING NEW TABLE AS changed FOR EACH STATEMENT EXECUTE FUNCTION bind_changed_episode_ids();
CREATE TRIGGER bind_updated_episode_ids AFTER UPDATE ON canonical_episodes
    REFERENCING NEW TABLE AS changed FOR EACH STATEMENT EXECUTE FUNCTION bind_changed_episode_ids();

-- Expose only mappings owned by this episode. Multiple contradictory values
-- for one provider cannot be used as a matching hint.
CREATE VIEW mapped_episodes AS
SELECT e.canonical_episode_id,e.canonical_media_id,e.kind,e.season_number,e.episode_number,
       e.absolute_number,e.titles_json,e.aired_at,e.runtime_seconds,e.metadata_plugin_id,
       e.still_url,e.is_filler,e.is_recap,e.field_sources,
       CASE WHEN e.external_ids_json='[]'::jsonb THEN '[]'::jsonb ELSE COALESCE((
           SELECT jsonb_agg(data ORDER BY position) FROM (
               SELECT (array_agg(c.data ORDER BY c.position))[1] AS data, min(c.position) AS position
               FROM episode_id_claims c JOIN episode_id_owners o
                 USING (provider,domain,scope,external_value,canonical_episode_id)
               WHERE c.canonical_episode_id=e.canonical_episode_id
               GROUP BY c.provider HAVING count(DISTINCT c.external_value)=1
           ) ids
       ), '[]'::jsonb) END AS external_ids_json
FROM canonical_episodes e;
