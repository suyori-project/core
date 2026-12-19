use std::time::Duration;

use sqlx::PgPool;
use tokio::sync::{broadcast, watch};

use crate::{BackendCapabilities, EventBus, EventEnvelope, InfraError};

/// HA `EventBus` backed by PostgreSQL `LISTEN/NOTIFY` (`suyori_events` channel).
#[derive(Debug, Clone)]
pub struct PostgresEventBus {
    pool: PgPool,
    tx: broadcast::Sender<EventEnvelope>,
    _lifetime: watch::Sender<()>,
}

impl PostgresEventBus {
    /// Create a PostgreSQL `LISTEN/NOTIFY` event bus and spawn its background listener task.
    pub async fn connect(pool: PgPool, buffer_capacity: usize) -> Result<Self, InfraError> {
        let (tx, _) = broadcast::channel(buffer_capacity.max(64));
        let mut listener = sqlx::postgres::PgListener::connect_with(&pool).await?;
        listener.listen("suyori_events").await?;
        let tx_clone = tx.clone();
        let (lifetime, mut shutdown) = watch::channel(());
        let listener_pool = pool.clone();

        tokio::spawn(async move {
            loop {
                let notification = tokio::select! {
                    _ = listener_pool.close_event() => return,
                    _ = shutdown.changed() => return,
                    result = listener.recv() => result,
                };
                match notification {
                    Ok(notification) => {
                        if let Ok(envelope) =
                            serde_json::from_str::<EventEnvelope>(notification.payload())
                        {
                            let _ = tx_clone.send(envelope);
                        }
                    }
                    Err(err) => {
                        tracing::warn!(error = %err, "postgres LISTEN/NOTIFY recv error");
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                }
            }
        });

        Ok(Self {
            pool,
            tx,
            _lifetime: lifetime,
        })
    }
}

impl EventBus for PostgresEventBus {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            implementation: "postgres",
            supports_ha: true,
            durable: false,
            ordered: true,
        }
    }

    async fn publish(&self, event: EventEnvelope) -> Result<(), InfraError> {
        let encoded = serde_json::to_string(&event)?;
        sqlx::query("SELECT pg_notify('suyori_events', $1)")
            .bind(encoded)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    fn subscribe(&self) -> broadcast::Receiver<EventEnvelope> {
        self.tx.subscribe()
    }
}
