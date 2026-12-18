//! PostgreSQL persistence (with unit-test memory mirror) for playback traces, idempotency keys, and Watch Together rooms.

use sqlx::Row;
use suyori_domain::playback::{DeliveryMode, FallbackDecisionRecord, FallbackTraceRecord};
use suyori_domain::watch_together::WatchTogetherRoomState;
use uuid::Uuid;

use super::DataStore;

const MAX_MEMORY_TRACES: usize = 256;

impl DataStore {
    /// Persist a playback negotiation `FallbackTraceRecord`.
    pub async fn record_playback_trace(
        &self,
        profile_id: Option<Uuid>,
        canonical_media_id: Option<Uuid>,
        trace: FallbackTraceRecord,
    ) -> Result<(), String> {
        match self {
            Self::Postgres(pool) => {
                let decisions_json =
                    serde_json::to_value(&trace.decisions).map_err(|e| e.to_string())?;
                sqlx::query(
                    "INSERT INTO playback_traces (
                        trace_id, profile_id, canonical_media_id, selected_mode,
                        selected_source_plugin_id, transform_worker_plugin_id, decisions_json, evaluated_at
                     ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
                )
                .bind(trace.trace_id)
                .bind(profile_id)
                .bind(canonical_media_id)
                .bind(delivery_mode_str(trace.selected_mode))
                .bind(&trace.selected_source_plugin_id)
                .bind(&trace.transform_worker_plugin_id)
                .bind(decisions_json)
                .bind(trace.evaluated_at)
                .execute(pool)
                .await
                .map_err(|e| format!("record_playback_trace failed: {e}"))?;
                Ok(())
            }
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
                            transform_worker_plugin_id, decisions_json, evaluated_at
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
                        selected_hw_accel: "none".into(),
                        decisions,
                        evaluated_at: r.try_get("evaluated_at").map_err(|e| e.to_string())?,
                    });
                }
                Ok(out)
            }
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
            Self::Memory(lock) => Ok(lock
                .write()
                .await
                .seen_idempotency_keys
                .insert(key.to_owned())),
        }
    }

    /// Upsert a Watch Together room state into PostgreSQL.
    pub async fn upsert_watch_together_room(
        &self,
        room: WatchTogetherRoomState,
    ) -> Result<(), String> {
        match self {
            Self::Postgres(pool) => {
                let state_json = serde_json::to_value(&room).map_err(|e| e.to_string())?;
                sqlx::query(
                    "INSERT INTO watch_together_rooms (
                        room_id, host_profile_id, media_id, episode_id, state_json, revision, updated_at
                     ) VALUES ($1,$2,$3,$4,$5,$6,NOW())
                     ON CONFLICT (room_id) DO UPDATE
                       SET host_profile_id = EXCLUDED.host_profile_id,
                           state_json = EXCLUDED.state_json,
                           revision = EXCLUDED.revision,
                           updated_at = NOW()",
                )
                .bind(room.room_id)
                .bind(room.host_profile_id)
                .bind(room.canonical_media_id)
                .bind(room.canonical_episode_id)
                .bind(state_json)
                .bind(room.revision as i64)
                .execute(pool)
                .await
                .map_err(|e| format!("upsert_watch_together_room failed: {e}"))?;
                Ok(())
            }
            Self::Memory(lock) => {
                lock.write()
                    .await
                    .watch_together_rooms
                    .insert(room.room_id, room);
                Ok(())
            }
        }
    }

    /// Fetch a Watch Together room by `room_id`.
    pub async fn get_watch_together_room(
        &self,
        room_id: Uuid,
    ) -> Result<Option<WatchTogetherRoomState>, String> {
        match self {
            Self::Postgres(pool) => {
                let row =
                    sqlx::query("SELECT state_json FROM watch_together_rooms WHERE room_id = $1")
                        .bind(room_id)
                        .fetch_optional(pool)
                        .await
                        .map_err(|e| format!("get_watch_together_room failed: {e}"))?;
                match row {
                    Some(r) => {
                        let val: serde_json::Value =
                            r.try_get("state_json").map_err(|e| e.to_string())?;
                        Ok(Some(
                            serde_json::from_value(val).map_err(|e| e.to_string())?,
                        ))
                    }
                    None => Ok(None),
                }
            }
            Self::Memory(lock) => Ok(lock
                .read()
                .await
                .watch_together_rooms
                .get(&room_id)
                .cloned()),
        }
    }

    /// Delete a Watch Together room once empty.
    pub async fn delete_watch_together_room(&self, room_id: Uuid) -> Result<(), String> {
        match self {
            Self::Postgres(pool) => {
                sqlx::query("DELETE FROM watch_together_rooms WHERE room_id = $1")
                    .bind(room_id)
                    .execute(pool)
                    .await
                    .map_err(|e| format!("delete_watch_together_room failed: {e}"))?;
                Ok(())
            }
            Self::Memory(lock) => {
                lock.write().await.watch_together_rooms.remove(&room_id);
                Ok(())
            }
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
            Self::Memory(lock) => Ok(lock.read().await.watch_together_rooms.len() as u64),
        }
    }
}

fn delivery_mode_str(mode: DeliveryMode) -> &'static str {
    match mode {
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
        _ => DeliveryMode::DirectStream,
    }
}
