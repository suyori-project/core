//! Owner-scoped, ordered discovery snapshots and recommendation inputs.
use serde::Serialize;
use sqlx::Row;
use suyori_config::CatalogDefinition;
use suyori_domain::{media::MediaDomain, sync::WatchStatus};
use uuid::Uuid;

use super::{DataStore, ProfileRecord};

#[derive(Clone, Copy)]
pub(crate) struct Viewer {
    pub profile: Uuid,
    pub user: Uuid,
}

impl From<&ProfileRecord> for Viewer {
    fn from(record: &ProfileRecord) -> Self {
        Self {
            profile: record.profile_id,
            user: record.user_id,
        }
    }
}

#[derive(Serialize)]
pub(crate) struct Seed {
    pub provider: String,
    pub value: String,
    pub status: WatchStatus,
    pub score: Option<u32>,
}

pub(crate) struct Snapshot {
    pub ids: Vec<Uuid>,
    pub fresh: bool,
}

pub(crate) struct CacheKey {
    pub viewer: Viewer,
    pub input: Vec<u8>,
    pub catalog: CatalogDefinition,
}

impl DataStore {
    pub(crate) async fn discovery_snapshot(
        &self,
        key: &CacheKey,
    ) -> Result<Option<Snapshot>, String> {
        let pool = self.pg_pool().ok_or("catalog cache requires PostgreSQL")?;
        let c = &key.catalog;
        let lifetime = c
            .cache_ttl_seconds
            .saturating_add(c.stale_while_revalidate_seconds);
        let row=sqlx::query(
            "SELECT media_ids,EXTRACT(EPOCH FROM (NOW()-refreshed_at)) < $6::double precision AS fresh
             FROM discovery_snapshots s JOIN profiles p USING(profile_id) JOIN users u USING(user_id)
             WHERE s.profile_id=$1 AND p.user_id=$2 AND u.active AND s.catalog_id=$3
               AND s.domain=$4 AND s.input_digest=$5
               AND EXTRACT(EPOCH FROM (NOW()-refreshed_at)) < $7::double precision",
        ).bind(key.viewer.profile).bind(key.viewer.user).bind(&c.id).bind(&c.domain)
         .bind(&key.input).bind(c.cache_ttl_seconds as f64).bind(lifetime as f64)
         .fetch_optional(pool).await.map_err(|_|"could not read catalog cache")?;
        row.map(|r| {
            Ok(Snapshot {
                ids: r
                    .try_get("media_ids")
                    .map_err(|_| "invalid cache membership")?,
                fresh: r.try_get("fresh").map_err(|_| "invalid cache timestamp")?,
            })
        })
        .transpose()
    }

    pub(crate) async fn publish_snapshot(
        &self,
        key: &CacheKey,
        ids: &[Uuid],
    ) -> Result<(), String> {
        let pool = self.pg_pool().ok_or("catalog cache requires PostgreSQL")?;
        sqlx::query(
            "INSERT INTO discovery_snapshots (profile_id,catalog_id,domain,input_digest,media_ids)
             SELECT p.profile_id,$3,$4,$5,$6::uuid[] FROM profiles p JOIN users u USING(user_id)
             WHERE p.profile_id=$1 AND p.user_id=$2 AND u.active
               AND NOT EXISTS (SELECT 1 FROM unnest($6::uuid[]) item(id)
                  LEFT JOIN canonical_media m ON m.canonical_id=item.id AND m.domain=$4
                  WHERE m.canonical_id IS NULL)
             ON CONFLICT(profile_id,catalog_id) DO UPDATE SET
               domain=EXCLUDED.domain, input_digest=EXCLUDED.input_digest,
               media_ids=EXCLUDED.media_ids, refreshed_at=NOW()
             RETURNING profile_id",
        )
        .bind(key.viewer.profile)
        .bind(key.viewer.user)
        .bind(&key.catalog.id)
        .bind(&key.catalog.domain)
        .bind(&key.input)
        .bind(ids)
        .fetch_one(pool)
        .await
        .map_err(|_| "catalog owner or membership changed")?;
        Ok(())
    }

    pub(crate) async fn recommendation_seeds(
        &self,
        viewer: Viewer,
        domain: MediaDomain,
        providers: &[String],
        statuses: &[String],
        minimum: Option<u32>,
    ) -> Result<Vec<Seed>, String> {
        if providers.is_empty() {
            return Ok(Vec::new());
        }
        let pool = self.pg_pool().ok_or("recommendations require PostgreSQL")?;
        let rows = sqlx::query(
            "SELECT provider, external_value, status, score_normalized
             FROM (
                 SELECT DISTINCT ON (l.canonical_media_id)
                        x.provider, x.external_value, l.status, l.score_normalized,
                        l.updated_at, l.canonical_media_id
                 FROM library_entries l
                 JOIN profiles p USING(profile_id)
                 JOIN users u USING(user_id)
                 JOIN canonical_media m ON m.canonical_id=l.canonical_media_id
                 JOIN media_external_ids x ON x.canonical_id=m.canonical_id AND x.domain=m.domain
                 WHERE l.profile_id=$1 AND p.user_id=$2 AND u.active AND m.domain=$3
                   AND x.provider=ANY($4::text[])
                   AND (cardinality($5::text[])=0 OR l.status=ANY($5))
                   AND ($6::integer IS NULL OR l.score_normalized >= $6)
                 ORDER BY l.canonical_media_id, array_position($4::text[], x.provider), x.external_value
             ) ranked
             ORDER BY score_normalized DESC NULLS LAST, updated_at DESC,
                      canonical_media_id, external_value
             LIMIT 20",
        )
        .bind(viewer.profile)
        .bind(viewer.user)
        .bind(domain.as_str())
        .bind(providers)
        .bind(statuses)
        .bind(minimum.map(|n| n as i32))
        .fetch_all(pool)
        .await
        .map_err(|_| "could not select recommendation seeds")?;
        rows.into_iter()
            .map(|r| {
                let score: Option<i32> = r
                    .try_get("score_normalized")
                    .map_err(|_| "invalid seed score")?;
                Ok(Seed {
                    provider: r.try_get("provider").map_err(|_| "missing seed provider")?,
                    value: r.try_get("external_value").map_err(|_| "missing seed ID")?,
                    status: WatchStatus::parse(
                        r.try_get("status").map_err(|_| "missing seed status")?,
                    )
                    .ok_or("invalid seed status")?,
                    score: score.map(|n| n as u32),
                })
            })
            .collect()
    }
}
