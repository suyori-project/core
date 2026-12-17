//! Unit tests for in-memory infrastructure backends and fail-fast HA capability checks.

use std::time::Duration;

use suyori_infra::memory::{
    InMemoryCache, InMemoryEventBus, InMemoryLeaseCoordinator, InMemoryOutbox,
    InMemoryPresenceStore,
};
use suyori_infra::{
    CacheFreshness, DistributedCache, EventBus, EventEnvelope, InfraError, LeaseCoordinator,
    OutboxQueue, PresenceRecord, PresenceStore, verify_ha_capabilities,
};
use time::OffsetDateTime;
use uuid::Uuid;

#[test]
fn ha_capability_check_rejects_in_memory_backends() {
    let bus = InMemoryEventBus::new(16);
    let err = verify_ha_capabilities(true, &[("event_bus", bus.capabilities())])
        .expect_err("HA mode must reject in-memory event_bus");
    assert!(matches!(err, InfraError::HaIncompatible { .. }));

    verify_ha_capabilities(false, &[("event_bus", bus.capabilities())])
        .expect("single-node mode allows in-memory event_bus");
}

#[tokio::test]
async fn in_memory_backends_support_pubsub_swr_outbox_presence_and_leases() {
    // EventBus
    let bus = InMemoryEventBus::new(16);
    let mut rx = bus.subscribe();
    let event = EventEnvelope {
        id: Uuid::now_v7(),
        topic: "watch_together:room-1".into(),
        payload: serde_json::json!({ "playing": true }),
        emitted_at: OffsetDateTime::now_utc(),
    };
    bus.publish(event.clone()).await.expect("publish");
    let got = rx.recv().await.expect("recv");
    assert_eq!(got.id, event.id);

    // DistributedCache SWR
    let cache = InMemoryCache::default();
    cache
        .set(
            "k1",
            b"val".to_vec(),
            Duration::from_millis(10),
            Duration::from_secs(5),
        )
        .await
        .expect("set");
    assert_eq!(
        cache
            .get("k1")
            .await
            .expect("get")
            .expect("present")
            .freshness,
        CacheFreshness::Fresh
    );
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(
        cache
            .get("k1")
            .await
            .expect("get")
            .expect("stale")
            .freshness,
        CacheFreshness::Stale
    );

    // OutboxQueue
    let outbox = InMemoryOutbox::default();
    let id = outbox
        .enqueue("library_sync:anilist", serde_json::json!({"media": 1}))
        .await
        .expect("enqueue");
    let claimed = outbox
        .claim_batch("library_sync:anilist", 10, Duration::from_secs(30))
        .await
        .expect("claim");
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].event_id, id);
    outbox.ack(id).await.expect("ack");
    assert!(
        outbox
            .claim_batch("library_sync:anilist", 10, Duration::from_secs(30))
            .await
            .expect("claim after ack")
            .is_empty()
    );

    // LeaseCoordinator
    let leases = InMemoryLeaseCoordinator::default();
    assert!(
        leases
            .try_acquire("sync_poller", "pod-a", Duration::from_secs(30))
            .await
            .expect("acquire a")
    );
    assert!(
        !leases
            .try_acquire("sync_poller", "pod-b", Duration::from_secs(30))
            .await
            .expect("acquire b blocked")
    );
    leases
        .release("sync_poller", "pod-a")
        .await
        .expect("release");
    assert!(
        leases
            .try_acquire("sync_poller", "pod-b", Duration::from_secs(30))
            .await
            .expect("acquire b after release")
    );

    // PresenceStore
    let presence = InMemoryPresenceStore::default();
    let pid = Uuid::now_v7();
    presence
        .upsert(PresenceRecord {
            profile_id: pid,
            payload: serde_json::json!({"watching": "episode 1"}),
            expires_at: OffsetDateTime::now_utc() + time::Duration::seconds(60),
        })
        .await
        .expect("upsert");
    assert!(presence.get(pid).await.expect("get").is_some());
    presence.clear(pid).await.expect("clear");
    assert!(presence.get(pid).await.expect("get after clear").is_none());
}
