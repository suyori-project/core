//! Wire-protocol integration tests for optional Valkey/Redis and NATS HA adapters
//! using real loopback TCP mock servers.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use suyori_infra::nats::{NatsEndpoint, NatsEventBus, NatsOutboxQueue};
use suyori_infra::valkey::{
    ValkeyCache, ValkeyEndpoint, ValkeyEventBus, ValkeyLeaseCoordinator, ValkeyPresenceStore,
};
use suyori_infra::{
    CacheFreshness, DistributedCache, EventBus, EventEnvelope, LeaseCoordinator, OutboxQueue,
    PresenceRecord, PresenceStore, verify_ha_capabilities,
};
use time::OffsetDateTime;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, broadcast};
use uuid::Uuid;

async fn spawn_mock_valkey() -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");
    let kv: Arc<Mutex<HashMap<String, Vec<u8>>>> = Arc::new(Mutex::new(HashMap::new()));
    let (pub_tx, _) = broadcast::channel::<(String, Vec<u8>)>(32);

    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let kv = kv.clone();
            let pub_tx = pub_tx.clone();
            tokio::spawn(async move {
                let mut reader = BufReader::new(stream);
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
                        break;
                    }
                    let trimmed = line.trim();
                    let Some(count_str) = trimmed.strip_prefix('*') else {
                        break;
                    };
                    let Ok(count) = count_str.parse::<usize>() else {
                        break;
                    };
                    let mut args = Vec::with_capacity(count);
                    for _ in 0..count {
                        let mut len_line = String::new();
                        if reader.read_line(&mut len_line).await.unwrap_or(0) == 0 {
                            return;
                        }
                        let len: usize = len_line.trim()[1..].parse().unwrap_or(0);
                        let mut buf = vec![0u8; len];
                        if reader.read_exact(&mut buf).await.is_err() {
                            return;
                        }
                        let mut crlf = [0u8; 2];
                        let _ = reader.read_exact(&mut crlf).await;
                        args.push(buf);
                    }
                    if args.is_empty() {
                        continue;
                    }
                    let cmd = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
                    match cmd.as_str() {
                        "GET" => {
                            let key = String::from_utf8_lossy(&args[1]).into_owned();
                            let val = kv.lock().await.get(&key).cloned();
                            match val {
                                Some(b) => {
                                    let _ = reader
                                        .get_mut()
                                        .write_all(format!("${}\r\n", b.len()).as_bytes())
                                        .await;
                                    let _ = reader.get_mut().write_all(&b).await;
                                    let _ = reader.get_mut().write_all(b"\r\n").await;
                                }
                                None => {
                                    let _ = reader.get_mut().write_all(b"$-1\r\n").await;
                                }
                            }
                        }
                        "SET" => {
                            let key = String::from_utf8_lossy(&args[1]).into_owned();
                            let val = args[2].clone();
                            let nx = args.iter().any(|a| a.eq_ignore_ascii_case(b"NX"));
                            let mut guard = kv.lock().await;
                            if nx && guard.contains_key(&key) {
                                let _ = reader.get_mut().write_all(b"$-1\r\n").await;
                            } else {
                                guard.insert(key, val);
                                let _ = reader.get_mut().write_all(b"+OK\r\n").await;
                            }
                        }
                        "DEL" => {
                            let key = String::from_utf8_lossy(&args[1]).into_owned();
                            let removed = i64::from(kv.lock().await.remove(&key).is_some());
                            let _ = reader
                                .get_mut()
                                .write_all(format!(":{removed}\r\n").as_bytes())
                                .await;
                        }
                        "PUBLISH" => {
                            let chan = String::from_utf8_lossy(&args[1]).into_owned();
                            let _ = pub_tx.send((chan, args[2].clone()));
                            let _ = reader.get_mut().write_all(b":1\r\n").await;
                        }
                        "SUBSCRIBE" => {
                            let chan = String::from_utf8_lossy(&args[1]).into_owned();
                            let ack = format!(
                                "*3\r\n$9\r\nsubscribe\r\n${}\r\n{}\r\n:1\r\n",
                                chan.len(),
                                chan
                            );
                            let _ = reader.get_mut().write_all(ack.as_bytes()).await;
                            let _ = reader.get_mut().flush().await;
                            let mut rx = pub_tx.subscribe();
                            while let Ok((c, payload)) = rx.recv().await {
                                if c == chan {
                                    let msg = format!(
                                        "*3\r\n$7\r\nmessage\r\n${}\r\n{}\r\n${}\r\n",
                                        c.len(),
                                        c,
                                        payload.len()
                                    );
                                    if reader.get_mut().write_all(msg.as_bytes()).await.is_err() {
                                        break;
                                    }
                                    let _ = reader.get_mut().write_all(&payload).await;
                                    let _ = reader.get_mut().write_all(b"\r\n").await;
                                    let _ = reader.get_mut().flush().await;
                                }
                            }
                            break;
                        }
                        _ => {
                            let _ = reader.get_mut().write_all(b"+OK\r\n").await;
                        }
                    }
                    let _ = reader.get_mut().flush().await;
                }
            });
        }
    });
    addr
}

async fn spawn_mock_nats() -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");
    let (pub_tx, _) = broadcast::channel::<(String, Vec<u8>)>(32);

    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let pub_tx = pub_tx.clone();
            tokio::spawn(async move {
                let _ = stream
                    .write_all(b"INFO {\"server_id\":\"mock\",\"version\":\"2.10.0\"}\r\n")
                    .await;
                let (read_half, write_half) = stream.into_split();
                let mut reader = BufReader::new(read_half);
                let writer = Arc::new(Mutex::new(write_half));

                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
                        break;
                    }
                    let trimmed = line.trim();
                    if trimmed.starts_with("CONNECT ") {
                        continue;
                    } else if trimmed == "PING" {
                        let mut w = writer.lock().await;
                        let _ = w.write_all(b"PONG\r\n").await;
                        let _ = w.flush().await;
                    } else if let Some(rest) = trimmed.strip_prefix("SUB ") {
                        let parts: Vec<&str> = rest.split_whitespace().collect();
                        if parts.len() >= 2 {
                            let subj = parts[0].to_string();
                            let sid = parts[1].to_string();
                            let mut rx = pub_tx.subscribe();
                            let w_clone = writer.clone();
                            tokio::spawn(async move {
                                while let Ok((s, data)) = rx.recv().await {
                                    if s == subj {
                                        let mut w = w_clone.lock().await;
                                        let hdr = format!("MSG {s} {sid} {}\r\n", data.len());
                                        if w.write_all(hdr.as_bytes()).await.is_err() {
                                            break;
                                        }
                                        let _ = w.write_all(&data).await;
                                        let _ = w.write_all(b"\r\n").await;
                                        let _ = w.flush().await;
                                    }
                                }
                            });
                        }
                    } else if let Some(rest) = trimmed.strip_prefix("PUB ") {
                        let parts: Vec<&str> = rest.split_whitespace().collect();
                        if let Some(len_str) = parts.last()
                            && let Ok(len) = len_str.parse::<usize>()
                        {
                            let subj = parts[0].to_string();
                            let mut data = vec![0u8; len];
                            if reader.read_exact(&mut data).await.is_err() {
                                break;
                            }
                            let mut crlf = [0u8; 2];
                            let _ = reader.read_exact(&mut crlf).await;
                            let _ = pub_tx.send((subj, data));
                        }
                    }
                }
            });
        }
    });
    addr
}

#[tokio::test]
async fn valkey_ha_adapters_work_over_resp2_tcp() {
    let addr = spawn_mock_valkey().await;
    let endpoint = ValkeyEndpoint::parse(&format!("valkey://{addr}"), None).expect("endpoint");

    let bus = ValkeyEventBus::connect(endpoint.clone(), 16)
        .await
        .expect("valkey bus");
    let cache = ValkeyCache::new(endpoint.clone());
    let presence = ValkeyPresenceStore::new(endpoint.clone());
    let leases = ValkeyLeaseCoordinator::new(endpoint);

    verify_ha_capabilities(
        true,
        &[
            ("event_bus", bus.capabilities()),
            ("distributed_cache", cache.capabilities()),
            ("presence_store", presence.capabilities()),
            ("lease_coordinator", leases.capabilities()),
        ],
    )
    .expect("valkey satisfies HA mode");

    // Pub/Sub
    let mut rx = bus.subscribe();
    let ev = EventEnvelope {
        id: Uuid::now_v7(),
        topic: "watch_together:room-1".into(),
        payload: serde_json::json!({"playing": true}),
        emitted_at: OffsetDateTime::now_utc(),
    };
    bus.publish(ev.clone()).await.expect("publish");
    let got = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("recv timeout")
        .expect("recv");
    assert_eq!(got.id, ev.id);

    // Cache SWR
    cache
        .set(
            "k1",
            b"hello".to_vec(),
            Duration::from_secs(5),
            Duration::from_secs(10),
        )
        .await
        .expect("set");
    let item = cache.get("k1").await.expect("get").expect("present");
    assert_eq!(item.freshness, CacheFreshness::Fresh);
    assert_eq!(item.payload, b"hello");
    cache.delete("k1").await.expect("delete");
    assert!(cache.get("k1").await.expect("get after del").is_none());

    // Presence
    let pid = Uuid::now_v7();
    presence
        .upsert(PresenceRecord {
            profile_id: pid,
            payload: serde_json::json!({"ep": 1}),
            expires_at: OffsetDateTime::now_utc() + time::Duration::seconds(60),
        })
        .await
        .expect("upsert");
    assert!(presence.get(pid).await.expect("get").is_some());
    presence.clear(pid).await.expect("clear");
    assert!(presence.get(pid).await.expect("get after clear").is_none());

    // Leases
    assert!(
        leases
            .try_acquire("poller", "pod-a", Duration::from_secs(30))
            .await
            .expect("acquire a")
    );
    assert!(
        !leases
            .try_acquire("poller", "pod-b", Duration::from_secs(30))
            .await
            .expect("acquire b blocked")
    );
    leases.release("poller", "pod-a").await.expect("release");
    assert!(
        leases
            .try_acquire("poller", "pod-b", Duration::from_secs(30))
            .await
            .expect("acquire b after release")
    );
}

#[tokio::test]
async fn nats_ha_adapters_work_over_nats_tcp() {
    let addr = spawn_mock_nats().await;
    let endpoint = NatsEndpoint::parse(&format!("nats://{addr}"), None).expect("endpoint");

    let bus = NatsEventBus::connect(endpoint.clone(), 16)
        .await
        .expect("nats bus");
    let outbox = NatsOutboxQueue::new(endpoint);

    verify_ha_capabilities(
        true,
        &[
            ("event_bus", bus.capabilities()),
            ("outbox_queue", outbox.capabilities()),
        ],
    )
    .expect("nats satisfies HA mode");

    let mut rx = bus.subscribe();
    let ev = EventEnvelope {
        id: Uuid::now_v7(),
        topic: "watch_together:room-2".into(),
        payload: serde_json::json!({"revision": 4}),
        emitted_at: OffsetDateTime::now_utc(),
    };
    bus.publish(ev.clone()).await.expect("publish");
    let got = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("recv timeout")
        .expect("recv");
    assert_eq!(got.id, ev.id);

    let oid = outbox
        .enqueue("library_sync:simkl", serde_json::json!({"media_id": 42}))
        .await
        .expect("enqueue");
    let batch = outbox
        .claim_batch("library_sync:simkl", 5, Duration::from_secs(30))
        .await
        .expect("claim");
    assert_eq!(batch.len(), 1);
    assert_eq!(batch[0].event_id, oid);
    outbox.ack(oid).await.expect("ack");
}
