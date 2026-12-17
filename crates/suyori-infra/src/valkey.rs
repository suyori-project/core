//! Optional Valkey / Redis RESP2 scale-out adapters (`EventBus`, `DistributedCache`,
//! `PresenceStore`, and `LeaseCoordinator`) for multi-replica HA deployments (ADR-0008).

use std::time::Duration;

use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::broadcast;
use uuid::Uuid;

use crate::traits::{
    BackendCapabilities, CacheEntry, CacheFreshness, DistributedCache, EventBus, EventEnvelope,
    InfraError, LeaseCoordinator, PresenceRecord, PresenceStore,
};

const VALKEY_EVENT_CHANNEL: &str = "suyori:events";

/// Parsed connection settings for a Valkey / Redis server (`redis://host:port` or `host:port`).
#[derive(Debug, Clone)]
pub struct ValkeyEndpoint {
    /// TCP `host:port` target.
    pub addr: String,
    /// Optional password read from `file://` secret (never logged).
    auth_password: Option<String>,
    /// Key namespace prefix.
    pub key_prefix: String,
}

impl ValkeyEndpoint {
    /// Parse a Valkey / Redis endpoint URI (`redis://`, `valkey://`, or bare `host:port`).
    pub fn parse(endpoint: &str, auth_password: Option<String>) -> Result<Self, InfraError> {
        let stripped = endpoint
            .trim()
            .strip_prefix("valkey://")
            .or_else(|| endpoint.trim().strip_prefix("redis://"))
            .unwrap_or_else(|| endpoint.trim());
        let addr = stripped.split('/').next().unwrap_or("").trim().to_string();
        if addr.is_empty() || !addr.contains(':') {
            return Err(InfraError::Backend(format!(
                "invalid Valkey/Redis endpoint `{endpoint}` (expected host:port)"
            )));
        }
        Ok(Self {
            addr,
            auth_password: auth_password.filter(|p| !p.is_empty()),
            key_prefix: "suyori:".into(),
        })
    }

    async fn connect(&self) -> Result<RespConnection, InfraError> {
        let stream = TcpStream::connect(&self.addr).await.map_err(|err| {
            InfraError::Backend(format!("valkey connect `{}` failed: {err}", self.addr))
        })?;
        let mut conn = RespConnection::new(stream);
        if let Some(pwd) = &self.auth_password {
            conn.command(&[b"AUTH", pwd.as_bytes()]).await?;
        }
        Ok(conn)
    }

    fn prefixed(&self, category: &str, key: &str) -> String {
        format!("{}{category}:{key}", self.key_prefix)
    }
}

#[derive(Debug, PartialEq, Eq)]
enum RespValue {
    Simple(String),
    Integer(i64),
    Bulk(Option<Vec<u8>>),
    Array(Vec<RespValue>),
}

struct RespConnection {
    reader: BufReader<TcpStream>,
}

impl RespConnection {
    fn new(stream: TcpStream) -> Self {
        Self {
            reader: BufReader::new(stream),
        }
    }

    async fn write_command(&mut self, args: &[&[u8]]) -> Result<(), InfraError> {
        let mut buf = Vec::with_capacity(64);
        buf.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
        for arg in args {
            buf.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
            buf.extend_from_slice(arg);
            buf.extend_from_slice(b"\r\n");
        }
        self.reader
            .get_mut()
            .write_all(&buf)
            .await
            .map_err(|err| InfraError::Backend(format!("valkey write error: {err}")))?;
        self.reader
            .get_mut()
            .flush()
            .await
            .map_err(|err| InfraError::Backend(format!("valkey flush error: {err}")))
    }

    async fn command(&mut self, args: &[&[u8]]) -> Result<RespValue, InfraError> {
        self.write_command(args).await?;
        self.read_value().await
    }

    async fn read_value(&mut self) -> Result<RespValue, InfraError> {
        let mut line = String::new();
        let n = self
            .reader
            .read_line(&mut line)
            .await
            .map_err(|err| InfraError::Backend(format!("valkey read error: {err}")))?;
        if n == 0 {
            return Err(InfraError::Backend(
                "valkey connection closed unexpectedly".into(),
            ));
        }
        let trimmed = line.trim_end_matches(['\r', '\n']);
        let (prefix, rest) = trimmed.split_at(1);
        match prefix {
            "+" => Ok(RespValue::Simple(rest.to_string())),
            "-" => Err(InfraError::Backend(format!("valkey server error: {rest}"))),
            ":" => rest.parse::<i64>().map(RespValue::Integer).map_err(|err| {
                InfraError::Backend(format!("invalid RESP integer `{rest}`: {err}"))
            }),
            "$" => {
                let len: isize = rest.parse().map_err(|err| {
                    InfraError::Backend(format!("invalid RESP bulk length `{rest}`: {err}"))
                })?;
                if len < 0 {
                    return Ok(RespValue::Bulk(None));
                }
                let mut data = vec![0u8; len as usize];
                self.reader
                    .read_exact(&mut data)
                    .await
                    .map_err(|err| InfraError::Backend(format!("valkey bulk read error: {err}")))?;
                let mut crlf = [0u8; 2];
                self.reader
                    .read_exact(&mut crlf)
                    .await
                    .map_err(|err| InfraError::Backend(format!("valkey CRLF read error: {err}")))?;
                Ok(RespValue::Bulk(Some(data)))
            }
            "*" => {
                let count: isize = rest.parse().map_err(|err| {
                    InfraError::Backend(format!("invalid RESP array length `{rest}`: {err}"))
                })?;
                if count <= 0 {
                    return Ok(RespValue::Array(Vec::new()));
                }
                let mut items = Vec::with_capacity(count as usize);
                for _ in 0..count {
                    items.push(Box::pin(self.read_value()).await?);
                }
                Ok(RespValue::Array(items))
            }
            other => Err(InfraError::Backend(format!(
                "unsupported RESP prefix `{other}`"
            ))),
        }
    }
}

/// HA `EventBus` backed by Valkey / Redis `PUBLISH` / `SUBSCRIBE`.
#[derive(Debug, Clone)]
pub struct ValkeyEventBus {
    endpoint: ValkeyEndpoint,
    tx: broadcast::Sender<EventEnvelope>,
}

impl ValkeyEventBus {
    /// Connect to Valkey/Redis, subscribe to `suyori:events`, and spawn its background reader.
    pub async fn connect(
        endpoint: ValkeyEndpoint,
        buffer_capacity: usize,
    ) -> Result<Self, InfraError> {
        let mut sub_conn = endpoint.connect().await?;
        let _ack = sub_conn
            .command(&[b"SUBSCRIBE", VALKEY_EVENT_CHANNEL.as_bytes()])
            .await?;

        let (tx, _) = broadcast::channel(buffer_capacity.max(64));
        let tx_clone = tx.clone();

        tokio::spawn(async move {
            loop {
                match sub_conn.read_value().await {
                    Ok(RespValue::Array(items)) if items.len() >= 3 => {
                        if let RespValue::Bulk(Some(kind)) = &items[0]
                            && kind == b"message"
                            && let RespValue::Bulk(Some(payload)) = &items[2]
                            && let Ok(env) = serde_json::from_slice::<EventEnvelope>(payload)
                        {
                            let _ = tx_clone.send(env);
                        }
                    }
                    Ok(_) => {}
                    Err(err) => {
                        tracing::warn!(error = %err, "valkey subscriber loop terminated");
                        break;
                    }
                }
            }
        });

        Ok(Self { endpoint, tx })
    }
}

impl EventBus for ValkeyEventBus {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            implementation: "valkey",
            supports_ha: true,
            durable: false,
            ordered: true,
        }
    }

    async fn publish(&self, event: EventEnvelope) -> Result<(), InfraError> {
        let encoded = serde_json::to_vec(&event)?;
        let mut conn = self.endpoint.connect().await?;
        conn.command(&[b"PUBLISH", VALKEY_EVENT_CHANNEL.as_bytes(), &encoded])
            .await?;
        Ok(())
    }

    fn subscribe(&self) -> broadcast::Receiver<EventEnvelope> {
        self.tx.subscribe()
    }
}

#[derive(Serialize, Deserialize)]
struct SwrWireValue {
    fresh_until_unix_ms: i128,
    payload: Vec<u8>,
}

/// HA stale-while-revalidate `DistributedCache` backed by Valkey / Redis `GET`/`SET PX`/`DEL`.
#[derive(Debug, Clone)]
pub struct ValkeyCache {
    endpoint: ValkeyEndpoint,
}

impl ValkeyCache {
    /// Construct a Valkey/Redis cache client for `endpoint`.
    pub fn new(endpoint: ValkeyEndpoint) -> Self {
        Self { endpoint }
    }
}

impl DistributedCache for ValkeyCache {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            implementation: "valkey",
            supports_ha: true,
            durable: false,
            ordered: false,
        }
    }

    async fn get(&self, key: &str) -> Result<Option<CacheEntry>, InfraError> {
        let full_key = self.endpoint.prefixed("cache", key);
        let mut conn = self.endpoint.connect().await?;
        match conn.command(&[b"GET", full_key.as_bytes()]).await? {
            RespValue::Bulk(Some(bytes)) => {
                let stored: SwrWireValue = serde_json::from_slice(&bytes)?;
                let now_ms = OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000;
                let freshness = if now_ms <= stored.fresh_until_unix_ms {
                    CacheFreshness::Fresh
                } else {
                    CacheFreshness::Stale
                };
                Ok(Some(CacheEntry {
                    payload: stored.payload,
                    freshness,
                }))
            }
            _ => Ok(None),
        }
    }

    async fn set(
        &self,
        key: &str,
        payload: Vec<u8>,
        fresh_ttl: Duration,
        stale_ttl: Duration,
    ) -> Result<(), InfraError> {
        let full_key = self.endpoint.prefixed("cache", key);
        let now_ms = OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000;
        let fresh_until_unix_ms = now_ms + fresh_ttl.as_millis() as i128;
        let total_ms = (fresh_ttl + stale_ttl).as_millis().max(1).to_string();
        let encoded = serde_json::to_vec(&SwrWireValue {
            fresh_until_unix_ms,
            payload,
        })?;
        let mut conn = self.endpoint.connect().await?;
        conn.command(&[
            b"SET",
            full_key.as_bytes(),
            &encoded,
            b"PX",
            total_ms.as_bytes(),
        ])
        .await?;
        Ok(())
    }

    async fn delete(&self, key: &str) -> Result<(), InfraError> {
        let full_key = self.endpoint.prefixed("cache", key);
        let mut conn = self.endpoint.connect().await?;
        conn.command(&[b"DEL", full_key.as_bytes()]).await?;
        Ok(())
    }
}

/// HA `PresenceStore` backed by Valkey / Redis TTL keys.
#[derive(Debug, Clone)]
pub struct ValkeyPresenceStore {
    endpoint: ValkeyEndpoint,
}

impl ValkeyPresenceStore {
    /// Construct a Valkey/Redis presence store for `endpoint`.
    pub fn new(endpoint: ValkeyEndpoint) -> Self {
        Self { endpoint }
    }
}

impl PresenceStore for ValkeyPresenceStore {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            implementation: "valkey",
            supports_ha: true,
            durable: false,
            ordered: false,
        }
    }

    async fn upsert(&self, record: PresenceRecord) -> Result<(), InfraError> {
        let key = self
            .endpoint
            .prefixed("presence", &record.profile_id.to_string());
        let ttl_ms = (record.expires_at - OffsetDateTime::now_utc())
            .whole_milliseconds()
            .max(1)
            .to_string();
        let encoded = serde_json::to_vec(&record)?;
        let mut conn = self.endpoint.connect().await?;
        conn.command(&[b"SET", key.as_bytes(), &encoded, b"PX", ttl_ms.as_bytes()])
            .await?;
        Ok(())
    }

    async fn get(&self, profile_id: Uuid) -> Result<Option<PresenceRecord>, InfraError> {
        let key = self.endpoint.prefixed("presence", &profile_id.to_string());
        let mut conn = self.endpoint.connect().await?;
        match conn.command(&[b"GET", key.as_bytes()]).await? {
            RespValue::Bulk(Some(bytes)) => {
                let rec: PresenceRecord = serde_json::from_slice(&bytes)?;
                if rec.expires_at > OffsetDateTime::now_utc() {
                    Ok(Some(rec))
                } else {
                    Ok(None)
                }
            }
            _ => Ok(None),
        }
    }

    async fn clear(&self, profile_id: Uuid) -> Result<(), InfraError> {
        let key = self.endpoint.prefixed("presence", &profile_id.to_string());
        let mut conn = self.endpoint.connect().await?;
        conn.command(&[b"DEL", key.as_bytes()]).await?;
        Ok(())
    }
}

/// HA `LeaseCoordinator` backed by Valkey / Redis `SET ... NX PX` and owner-checked release.
#[derive(Debug, Clone)]
pub struct ValkeyLeaseCoordinator {
    endpoint: ValkeyEndpoint,
}

impl ValkeyLeaseCoordinator {
    /// Construct a Valkey/Redis lease coordinator for `endpoint`.
    pub fn new(endpoint: ValkeyEndpoint) -> Self {
        Self { endpoint }
    }
}

impl LeaseCoordinator for ValkeyLeaseCoordinator {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            implementation: "valkey",
            supports_ha: true,
            durable: false,
            ordered: false,
        }
    }

    async fn try_acquire(
        &self,
        lease_key: &str,
        holder_id: &str,
        ttl: Duration,
    ) -> Result<bool, InfraError> {
        let key = self.endpoint.prefixed("lease", lease_key);
        let ttl_ms = ttl.as_millis().max(1).to_string();
        let mut conn = self.endpoint.connect().await?;

        // Fast path: SET key holder NX PX ttl_ms
        match conn
            .command(&[
                b"SET",
                key.as_bytes(),
                holder_id.as_bytes(),
                b"NX",
                b"PX",
                ttl_ms.as_bytes(),
            ])
            .await?
        {
            RespValue::Simple(s) if s.eq_ignore_ascii_case("OK") => Ok(true),
            _ => {
                // Renewal check if already owned by the same holder.
                if let RespValue::Bulk(Some(current)) =
                    conn.command(&[b"GET", key.as_bytes()]).await?
                    && current == holder_id.as_bytes()
                {
                    let _ = conn
                        .command(&[
                            b"SET",
                            key.as_bytes(),
                            holder_id.as_bytes(),
                            b"PX",
                            ttl_ms.as_bytes(),
                        ])
                        .await?;
                    return Ok(true);
                }
                Ok(false)
            }
        }
    }

    async fn release(&self, lease_key: &str, holder_id: &str) -> Result<(), InfraError> {
        let key = self.endpoint.prefixed("lease", lease_key);
        let mut conn = self.endpoint.connect().await?;
        if let RespValue::Bulk(Some(current)) = conn.command(&[b"GET", key.as_bytes()]).await?
            && current == holder_id.as_bytes()
        {
            let _ = conn.command(&[b"DEL", key.as_bytes()]).await?;
        }
        Ok(())
    }
}
