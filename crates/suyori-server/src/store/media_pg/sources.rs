//! Metadata observations, episode numbering and pending external relation targets.
use serde::{Deserialize, Serialize};
use sqlx::{PgConnection, Row, types::Json};
use suyori_domain::media::{
    MetadataContribution, RelationType,
    numbering::{Numbering, ProviderId},
};
use time::OffsetDateTime;
use uuid::Uuid;

use super::DataStore;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Claim {
    pub target: ProviderId,
    pub kind: RelationType,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Source {
    pub native_id: ProviderId,
    pub metadata: MetadataContribution,
    pub claims: Vec<Claim>,
    pub fetched_at: OffsetDateTime,
}

#[derive(Clone, Debug)]
pub(crate) struct MetadataRecord {
    pub numbering: Numbering,
    pub sources: Vec<Source>,
    pub config_key: String,
    pub refresh_after: OffsetDateTime,
}

impl DataStore {
    pub(crate) async fn metadata_record(
        &self,
        media: Uuid,
    ) -> Result<Option<MetadataRecord>, String> {
        match self {
            Self::Postgres(pool) => {
                let row = sqlx::query(
                    "SELECT numbering, sources, config_key, refresh_after
                       FROM media_ingestion WHERE canonical_id=$1",
                )
                .bind(media)
                .fetch_optional(pool)
                .await
                .map_err(|_| "cannot read metadata provenance")?;
                row.map(|row| -> Result<_, sqlx::Error> {
                    Ok(MetadataRecord {
                        numbering: row.try_get::<Json<_>, _>("numbering")?.0,
                        sources: row.try_get::<Json<_>, _>("sources")?.0,
                        config_key: row.try_get("config_key")?,
                        refresh_after: row.try_get("refresh_after")?,
                    })
                })
                .transpose()
                .map_err(|_| "invalid metadata provenance".into())
            }
            #[cfg(test)]
            Self::Memory(lock) => Ok(lock.read().await.metadata.get(&media).cloned()),
        }
    }
    pub(crate) async fn numbering(&self, media: Uuid) -> Result<Numbering, String> {
        match self {
            Self::Postgres(pool) => sqlx::query_scalar::<_, Json<Numbering>>(
                "SELECT numbering FROM media_ingestion WHERE canonical_id=$1",
            )
            .bind(media)
            .fetch_optional(pool)
            .await
            .map(|r| r.map(|n| n.0).unwrap_or_default())
            .map_err(|_| "cannot load episode numbering".into()),
            #[cfg(test)]
            Self::Memory(lock) => Ok(lock
                .read()
                .await
                .metadata
                .get(&media)
                .map(|r| r.numbering.clone())
                .unwrap_or_default()),
        }
    }
}

pub(super) async fn store_sources(
    conn: &mut PgConnection,
    media: Uuid,
    record: &MetadataRecord,
) -> Result<(), String> {
    sqlx::query(
        "INSERT INTO media_ingestion (canonical_id,numbering,sources,config_key,refresh_after)
         VALUES($1,$2,$3,$4,$5) ON CONFLICT(canonical_id) DO UPDATE
         SET numbering=EXCLUDED.numbering,sources=EXCLUDED.sources,
             config_key=EXCLUDED.config_key,refresh_after=EXCLUDED.refresh_after",
    )
    .bind(media)
    .bind(Json(&record.numbering))
    .bind(Json(&record.sources))
    .bind(&record.config_key)
    .bind(record.refresh_after)
    .execute(&mut *conn)
    .await
    .map_err(|_| "cannot save metadata provenance")?;
    // Only retire edges that came from prior observations of this title.
    sqlx::query(
        "DELETE FROM media_relations r USING media_relation_claims c,media_external_ids x
              WHERE c.source_id=$1 AND r.source_id=c.source_id AND r.relation_type=c.relation_type
                AND r.source_plugin_id=c.source_plugin_id AND x.canonical_id=r.target_id
                AND c.target_provider=x.provider AND c.target_value=x.external_value",
    )
    .bind(media)
    .execute(&mut *conn)
    .await
    .map_err(|_| "cannot refresh observed relations")?;
    sqlx::query("DELETE FROM media_relation_claims WHERE source_id=$1")
        .bind(media)
        .execute(&mut *conn)
        .await
        .map_err(|_| "cannot replace relation claims")?;
    let mut rows = Vec::new();
    // Sources are already ordered by relation precedence.
    for (priority, source) in record.sources.iter().enumerate() {
        for claim in &source.claims {
            rows.push(serde_json::json!({
                "provider":claim.target.provider, "value":claim.target.value, "kind":claim.kind.as_str(),
                "plugin":source.metadata.plugin_id,"priority":priority
            }));
        }
    }
    if !rows.is_empty() {
        sqlx::query(
            "INSERT INTO media_relation_claims
                (source_id,target_provider,target_value,relation_type,source_plugin_id,priority)
               SELECT $1,provider,value,kind,plugin,priority FROM jsonb_to_recordset($2)
               AS x(provider text,value text,kind text,plugin text,priority int)
               ON CONFLICT DO NOTHING",
        )
        .bind(media)
        .bind(Json(rows))
        .execute(conn)
        .await
        .map_err(|_| "cannot store relation claims")?;
    }
    Ok(())
}

/// Materialize both outgoing edges and any claims that can now be resolved
/// because their target has arrived. Prefer the highest ranked source of an edge.
pub(super) async fn resolve_claims(conn: &mut PgConnection, media: Uuid) -> Result<(), String> {
    sqlx::query(
        "INSERT INTO media_relations (source_id, target_id, relation_type, source_plugin_id)
          SELECT DISTINCT ON (c.source_id,x.canonical_id,c.relation_type)
              c.source_id, x.canonical_id, c.relation_type, c.source_plugin_id
          FROM media_relation_claims c
          JOIN canonical_media m ON m.canonical_id=c.source_id
          JOIN media_external_ids x ON x.provider=c.target_provider
             AND x.external_value=c.target_value AND x.domain=m.domain
          JOIN canonical_media t ON t.canonical_id=x.canonical_id AND t.domain=m.domain
          WHERE (c.source_id=$1 OR x.canonical_id=$1) AND c.source_id<>x.canonical_id
          ORDER BY c.source_id,x.canonical_id,c.relation_type,c.priority,c.source_plugin_id
          ON CONFLICT (source_id,target_id,relation_type) DO UPDATE
            SET source_plugin_id=EXCLUDED.source_plugin_id",
    )
    .bind(media)
    .execute(conn)
    .await
    .map_err(|_| "cannot resolve canonical relations")?;
    Ok(())
}
