-- Replace hardcoded provider whitelists with plugin-declared episode ID scope
-- (`globally_unique_episode_id`) and normalized values emitted by plugins.
CREATE OR REPLACE VIEW episode_id_claims AS
SELECT canonical_media_id,
       canonical_episode_id,
       domain,
       provider,
       data,
       position,
       CASE WHEN globally_unique THEN 'provider'
            ELSE canonical_media_id::text END AS scope,
       value AS external_value
FROM (
    SELECT e.canonical_media_id,
           e.canonical_episode_id,
           m.domain,
           lower(btrim(id.data->>'provider')) AS provider,
           btrim(id.data->>'value') AS value,
           CASE WHEN jsonb_typeof(id.data->'globally_unique_episode_id') = 'boolean'
                THEN (id.data->>'globally_unique_episode_id')::boolean
                ELSE FALSE END AS globally_unique,
           id.data,
           id.position
    FROM canonical_episodes e
    JOIN canonical_media m ON m.canonical_id = e.canonical_media_id
    CROSS JOIN LATERAL jsonb_array_elements(
        CASE WHEN jsonb_typeof(e.external_ids_json) = 'array'
             THEN e.external_ids_json ELSE '[]'::jsonb END
    ) WITH ORDINALITY AS id(data, position)
    WHERE id.data->>'domain' = m.domain
) claims
WHERE provider ~ '^[a-z0-9_.-]{1,128}$'
  AND length(value) BETWEEN 1 AND 256;

-- Rebuild ownership bindings under the generic scope rules.
DELETE FROM episode_id_owners;
SELECT bind_episode_ids(NULL);
