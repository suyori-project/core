//! PostgreSQL persistence (with unit-test memory mirror) for playback traces, idempotency keys, and Watch Together rooms.

use sqlx::Row;
use suyori_domain::playback::{DeliveryMode, FallbackDecisionRecord, FallbackTraceRecord};
use uuid::Uuid;

use super::DataStore;

#[cfg(test)]
const MAX_MEMORY_TRACES: usize = 256;

impl DataStore {
    /// Persist a playback negotiation `FallbackTraceRecord`.
    pub async fn record_playback_trace(
        &self,
        profile_id: Option<Uuid>,
        canonical_media_id: Option<Uuid>,
        trace: FallbackTraceRecord,
    ) -> Result<(), String> {
        self.record_trace(profile_id, canonical_media_id, trace, &[])
            .await
    }

    pub(crate) async fn record_trace(
        &self,
        profile_id: Option<Uuid>,
        canonical_media_id: Option<Uuid>,
        trace: FallbackTraceRecord,
        destinations: &[String],
    ) -> Result<(), String> {
        match self {
            Self::Postgres(pool) => {
                let mut tx = pool.begin().await.map_err(|_| "cannot start trace")?;
                insert_trace(&mut tx, profile_id, canonical_media_id, &trace).await?;
                if trace.selected_mode == DeliveryMode::Unavailable {
                    crate::runtime::notices::Notice::Playback
                        .enqueue(&mut tx, destinations)
                        .await?;
                }
                tx.commit()
                    .await
                    .map_err(|_| "cannot commit playback trace".into())
            }
            #[cfg(test)]
            Self::Memory(lock) => {
                let mut store = lock.write().await;
                if store.playback_traces.len() >= MAX_MEMORY_TRACES {
                    store.playback_traces.pop_front();
                }
                store.playback_traces.push_back(trace);
                Ok(())
            }
        }
    }

    /// List recent playback traces for read-only `OpsService`.
    pub async fn list_playback_traces(
        &self,
        limit: usize,
    ) -> Result<Vec<FallbackTraceRecord>, String> {
        match self {
            Self::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT trace_id, selected_mode, selected_source_plugin_id,
                            transform_worker_plugin_id, decisions_json, evaluated_at, selected_hw_accel
                     FROM playback_traces ORDER BY evaluated_at DESC LIMIT $1",
                )
                .bind(i64::try_from(limit.max(1)).unwrap_or(50))
                .fetch_all(pool)
                .await
                .map_err(|e| format!("list_playback_traces failed: {e}"))?;
                let mut out = Vec::with_capacity(rows.len());
                for r in rows {
                    let mode_raw: String = r.try_get("selected_mode").map_err(|e| e.to_string())?;
                    let dec_val: serde_json::Value =
                        r.try_get("decisions_json").map_err(|e| e.to_string())?;
                    let decisions: Vec<FallbackDecisionRecord> =
                        serde_json::from_value(dec_val).unwrap_or_default();
                    out.push(FallbackTraceRecord {
                        trace_id: r.try_get("trace_id").map_err(|e| e.to_string())?,
                        selected_mode: parse_delivery_mode(&mode_raw),
                        selected_source_plugin_id: r
                            .try_get("selected_source_plugin_id")
                            .map_err(|e| e.to_string())?,
                        transform_worker_plugin_id: r
                            .try_get("transform_worker_plugin_id")
                            .map_err(|e| e.to_string())?,
                        selected_hw_accel: r
                            .try_get("selected_hw_accel")
                            .map_err(|e| e.to_string())?,
                        decisions,
                        evaluated_at: r.try_get("evaluated_at").map_err(|e| e.to_string())?,
                    });
                }
                Ok(out)
            }
            #[cfg(test)]
            Self::Memory(lock) => Ok(lock
                .read()
                .await
                .playback_traces
                .iter()
                .rev()
                .take(limit.max(1))
                .cloned()
                .collect()),
        }
    }

    /// Record an idempotency key; returns `Ok(true)` if fresh, `Ok(false)` if already processed.
    pub async fn claim_idempotency_key(&self, key: &str) -> Result<bool, String> {
        if key.trim().is_empty() {
            return Ok(true);
        }
        match self {
            Self::Postgres(pool) => {
                let res = sqlx::query(
                    "INSERT INTO idempotency_keys (idempotency_key) VALUES ($1) ON CONFLICT DO NOTHING",
                )
                .bind(key)
                .execute(pool)
                .await
                .map_err(|e| format!("claim_idempotency_key failed: {e}"))?;
                Ok(res.rows_affected() > 0)
            }
            #[cfg(test)]
            Self::Memory(lock) => Ok(lock
                .write()
                .await
                .seen_idempotency_keys
                .insert(key.to_owned())),
        }
    }

    /// Count active Watch Together rooms for `OpsService`.
    pub async fn count_watch_together_rooms(&self) -> Result<u64, String> {
        match self {
            Self::Postgres(pool) => {
                let row = sqlx::query("SELECT COUNT(*)::bigint AS cnt FROM watch_together_rooms")
                    .fetch_one(pool)
                    .await
                    .map_err(|e| format!("count_watch_together_rooms failed: {e}"))?;
                let cnt: i64 = row.try_get("cnt").map_err(|e| e.to_string())?;
                Ok(cnt.max(0) as u64)
            }
            #[cfg(test)]
            Self::Memory(lock) => Ok(lock.read().await.watch_together_rooms.len() as u64),
        }
    }
}

fn delivery_mode_str(mode: DeliveryMode) -> &'static str {
    match mode {
        DeliveryMode::Unavailable => "unavailable",
        DeliveryMode::DirectRedirect => "direct_redirect",
        DeliveryMode::DirectStream => "direct_stream",
        DeliveryMode::LosslessRemux => "lossless_remux",
        DeliveryMode::AudioTranscode => "audio_transcode",
        DeliveryMode::VideoTranscode => "video_transcode",
    }
}

fn parse_delivery_mode(raw: &str) -> DeliveryMode {
    match raw {
        "direct_redirect" => DeliveryMode::DirectRedirect,
        "lossless_remux" => DeliveryMode::LosslessRemux,
        "audio_transcode" => DeliveryMode::AudioTranscode,
        "video_transcode" => DeliveryMode::VideoTranscode,
        "direct_stream" => DeliveryMode::DirectStream,
        _ => DeliveryMode::Unavailable,
    }
}

pub(super) async fn insert_trace(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    profile_id: Option<Uuid>,
    canonical_media_id: Option<Uuid>,
    trace: &FallbackTraceRecord,
) -> Result<(), String> {
    let decisions_json = serde_json::to_value(&trace.decisions).map_err(|e| e.to_string())?;
    sqlx::query(
                    "INSERT INTO playback_traces (
                        trace_id, profile_id, canonical_media_id, selected_mode,
                        selected_source_plugin_id, transform_worker_plugin_id, decisions_json, evaluated_at, selected_hw_accel
                     ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)",
                )
                .bind(trace.trace_id)
                .bind(profile_id)
                .bind(canonical_media_id)
                .bind(delivery_mode_str(trace.selected_mode))
                .bind(&trace.selected_source_plugin_id)
                .bind(&trace.transform_worker_plugin_id)
                .bind(decisions_json)
                .bind(trace.evaluated_at)
                .bind(&trace.selected_hw_accel)
                .execute(&mut **tx)
                .await
                .map_err(|_| "cannot persist playback trace")?;
    Ok(())
}
