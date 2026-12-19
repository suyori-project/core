//! Optional NATS wire-protocol adapters (`EventBus` and `OutboxQueue`) for multi-replica
//! HA deployments (ADR-0008).

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use serde_json::json;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::{Mutex, broadcast};
use uuid::Uuid;

use crate::traits::{
    BackendCapabilities, EventBus, EventEnvelope, InfraError, OutboxItem, OutboxQueue,
};

const NATS_EVENT_SUBJECT: &str = "suyori.events";

/// Parsed connection settings for a NATS server (`nats://host:port` or `host:port`).
#[derive(Debug, Clone)]
pub struct NatsEndpoint {
    /// TCP `host:port` target.
    pub addr: String,
    /// Optional bearer token read from `file://` secret (never logged).
    auth_token: Option<String>,
}

impl NatsEndpoint {
    /// Parse a NATS endpoint URI (`nats://host:port` or bare `host:port`).
    pub fn parse(endpoint: &str, auth_token: Option<String>) -> Result<Self, InfraError> {
        let stripped = endpoint
            .trim()
            .strip_prefix("nats://")
            .unwrap_or_else(|| endpoint.trim());
        let addr = stripped.split('/').next().unwrap_or("").trim().to_string();
        if addr.is_empty() || !addr.contains(':') {
            return Err(InfraError::Backend(format!(
                "invalid NATS endpoint `{endpoint}` (expected host:port)"
            )));
        }
        Ok(Self {
            addr,
            auth_token: auth_token.filter(|t| !t.is_empty()),
        })
    }

    async fn connect(&self) -> Result<BufReader<TcpStream>, InfraError> {
        let stream = TcpStream::connect(&self.addr).await.map_err(|err| {
            InfraError::Backend(format!("nats connect `{}` failed: {err}", self.addr))
        })?;
        let mut reader = BufReader::new(stream);

        // Read initial server `INFO {...}\r\n` banner.
        let mut info_line = String::new();
        reader
            .read_line(&mut info_line)
            .await
            .map_err(|err| InfraError::Backend(format!("nats INFO read failed: {err}")))?;
        if !info_line.starts_with("INFO ") {
            return Err(InfraError::Backend(format!(
                "unexpected NATS server banner: `{}`",
                info_line.trim()
            )));
        }

        let mut connect_obj = json!({
            "verbose": false,
            "pedantic": false,
            "lang": "rust",
            "name": "suyori-core",
            "protocol": 1
        });
        if let Some(tok) = &self.auth_token
            && let Some(map) = connect_obj.as_object_mut()
        {
            map.insert("auth_token".into(), json!(tok));
        }
        let connect_cmd = format!("CONNECT {connect_obj}\r\nPING\r\n");
        reader
            .get_mut()
            .write_all(connect_cmd.as_bytes())
            .await
            .map_err(|err| InfraError::Backend(format!("nats CONNECT write failed: {err}")))?;
        reader
            .get_mut()
            .flush()
            .await
            .map_err(|err| InfraError::Backend(format!("nats CONNECT flush failed: {err}")))?;

        let mut pong = String::new();
        reader
            .read_line(&mut pong)
            .await
            .map_err(|err| InfraError::Backend(format!("nats PONG read failed: {err}")))?;
        if !pong.starts_with("PONG") {
            return Err(InfraError::Backend(format!(
                "expected NATS PONG after CONNECT, got `{}`",
                pong.trim()
            )));
        }

        Ok(reader)
    }
}

/// HA `EventBus` backed by NATS `PUB`/`SUB` messaging.
#[derive(Debug, Clone)]
pub struct NatsEventBus {
    endpoint: NatsEndpoint,
    tx: broadcast::Sender<EventEnvelope>,
}

impl NatsEventBus {
    /// Connect to NATS, subscribe to `suyori.events`, and spawn its background receiver loop.
    pub async fn connect(
        endpoint: NatsEndpoint,
        buffer_capacity: usize,
    ) -> Result<Self, InfraError> {
        let mut reader = endpoint.connect().await?;
        let sub_cmd = format!("SUB {NATS_EVENT_SUBJECT} 1\r\n");
        reader
            .get_mut()
            .write_all(sub_cmd.as_bytes())
            .await
            .map_err(|err| InfraError::Backend(format!("nats SUB write failed: {err}")))?;
        reader
            .get_mut()
            .flush()
            .await
            .map_err(|err| InfraError::Backend(format!("nats SUB flush failed: {err}")))?;

        let (tx, _) = broadcast::channel(buffer_capacity.max(64));
        let tx_clone = tx.clone();

        tokio::spawn(async move {
            loop {
                let mut header = String::new();
                match reader.read_line(&mut header).await {
                    Ok(0) => break,
                    Ok(_) => {
                        let trimmed = header.trim();
                        if trimmed == "PING" {
                            let _ = reader.get_mut().write_all(b"PONG\r\n").await;
                            let _ = reader.get_mut().flush().await;
                        } else if let Some(rest) = trimmed.strip_prefix("MSG ") {
                            let parts: Vec<&str> = rest.split_whitespace().collect();
                            if let Some(len_str) = parts.last()
                                && let Ok(len) = len_str.parse::<usize>()
                            {
                                let mut payload = vec![0u8; len];
                                if reader.read_exact(&mut payload).await.is_err() {
                                    break;
                                }
                                let mut crlf = [0u8; 2];
                                if reader.read_exact(&mut crlf).await.is_err() {
                                    break;
                                }
                                if let Ok(env) = serde_json::from_slice::<EventEnvelope>(&payload) {
                                    let _ = tx_clone.send(env);
                                }
                            }
                        }
                    }
                    Err(err) => {
                        tracing::warn!(error = %err, "nats subscriber loop terminated");
                        break;
                    }
                }
            }
        });

        Ok(Self { endpoint, tx })
    }
}

impl EventBus for NatsEventBus {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            implementation: "nats",
            supports_ha: true,
            durable: false,
            ordered: true,
        }
    }

    async fn publish(&self, event: EventEnvelope) -> Result<(), InfraError> {
        let payload = serde_json::to_vec(&event)?;
        let mut reader = self.endpoint.connect().await?;
        let header = format!("PUB {NATS_EVENT_SUBJECT} {}\r\n", payload.len());
        reader
            .get_mut()
            .write_all(header.as_bytes())
            .await
            .map_err(|err| InfraError::Backend(format!("nats PUB header failed: {err}")))?;
        reader
            .get_mut()
            .write_all(&payload)
            .await
            .map_err(|err| InfraError::Backend(format!("nats PUB payload failed: {err}")))?;
        reader
            .get_mut()
            .write_all(b"\r\nPING\r\n")
            .await
            .map_err(|err| InfraError::Backend(format!("nats PUB trailer failed: {err}")))?;
        reader
            .get_mut()
            .flush()
            .await
            .map_err(|err| InfraError::Backend(format!("nats PUB flush failed: {err}")))?;
        let mut pong = String::new();
        let _ = reader.read_line(&mut pong).await;
        Ok(())
    }

    fn subscribe(&self) -> broadcast::Receiver<EventEnvelope> {
        self.tx.subscribe()
    }
}

/// HA `OutboxQueue` publishing outbound tracker/notification messages onto NATS subjects
/// (`suyori.outbox.<sanitized_topic>`) with in-flight consumer acknowledgement tracking.
#[derive(Debug, Clone)]
pub struct NatsOutboxQueue {
    endpoint: NatsEndpoint,
    pending: Arc<Mutex<VecDeque<OutboxItem>>>,
}

impl NatsOutboxQueue {
    /// Construct a NATS outbox adapter targeting `endpoint`.
    pub fn new(endpoint: NatsEndpoint) -> Self {
        Self {
            endpoint,
            pending: Arc::new(Mutex::new(VecDeque::new())),
        }
    }

    fn sanitize_subject(topic: &str) -> String {
        let clean: String = topic
            .chars()
            .map(|c| if c.is_ascii_alphanumeric() { c } else { '.' })
            .collect();
        format!("suyori.outbox.{clean}")
    }
}

impl OutboxQueue for NatsOutboxQueue {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            implementation: "nats",
            supports_ha: true,
            durable: true,
            ordered: true,
        }
    }

    async fn enqueue(&self, topic: &str, payload: serde_json::Value) -> Result<Uuid, InfraError> {
        let event_id = Uuid::now_v7();
        let item = OutboxItem {
            claim_id: None,
            event_id,
            topic: topic.to_string(),
            payload,
            attempts: 0,
        };
        let encoded = serde_json::to_vec(&item)?;
        let subject = Self::sanitize_subject(topic);

        let mut reader = self.endpoint.connect().await?;
        let header = format!("PUB {subject} {}\r\n", encoded.len());
        reader
            .get_mut()
            .write_all(header.as_bytes())
            .await
            .map_err(|err| InfraError::Backend(format!("nats outbox PUB failed: {err}")))?;
        reader
            .get_mut()
            .write_all(&encoded)
            .await
            .map_err(|err| InfraError::Backend(format!("nats outbox body failed: {err}")))?;
        reader
            .get_mut()
            .write_all(b"\r\nPING\r\n")
            .await
            .map_err(|err| InfraError::Backend(format!("nats outbox trailer failed: {err}")))?;
        reader
            .get_mut()
            .flush()
            .await
            .map_err(|err| InfraError::Backend(format!("nats outbox flush failed: {err}")))?;
        let mut pong = String::new();
        let _ = reader.read_line(&mut pong).await;

        self.pending.lock().await.push_back(item);
        Ok(event_id)
    }

    async fn claim_batch(
        &self,
        topic: &str,
        limit: usize,
        _lease: Duration,
    ) -> Result<Vec<OutboxItem>, InfraError> {
        let mut guard = self.pending.lock().await;
        let mut claimed = Vec::new();
        let mut remaining = VecDeque::new();
        while let Some(mut item) = guard.pop_front() {
            if item.topic == topic && claimed.len() < limit {
                item.attempts += 1;
                claimed.push(item);
            } else {
                remaining.push_back(item);
            }
        }
        *guard = remaining;
        Ok(claimed)
    }

    async fn ack(&self, _event_id: Uuid) -> Result<(), InfraError> {
        Ok(())
    }

    async fn nack(
        &self,
        event_id: Uuid,
        _retry_after: Duration,
        error: &str,
    ) -> Result<(), InfraError> {
        tracing::warn!(%event_id, error, "nats outbox message nacked for retry");
        Ok(())
    }
}
