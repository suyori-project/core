//! Detect premieres even when all replicas were offline at the scheduled instant.
use super::{
    notices::{self, Notice},
    ticker,
};
use crate::state::CoreState;
use std::{sync::Arc, time::Duration};
use tokio::sync::watch;

pub(super) async fn run(state: Arc<CoreState>, mut stop: watch::Receiver<bool>) {
    let mut ticks = ticker(Duration::from_secs(5));
    loop {
        tokio::select! {
            biased;
            _=stop.changed()=>return,
            _=ticks.tick()=>{
                if let Err(reason)=enqueue_due(&state).await {
                    tracing::warn!(reason,"airing notification pass failed");
                }
            }
        }
    }
}

async fn enqueue_due(state: &CoreState) -> Result<(), &'static str> {
    let destinations = notices::targets(state);
    if destinations.is_empty() {
        return Ok(());
    }
    let pool = state.store.pg_pool().ok_or("missing PostgreSQL")?;
    let mut tx = pool.begin().await.map_err(|_| "cannot begin airing pass")?;
    // The unique profile/episode key and outbox work commit together. A
    // second replica cannot announce it again, even after a date correction.
    let due=sqlx::query(
        "INSERT INTO episode_airing_notices (profile_id,canonical_episode_id)
         SELECT l.profile_id,e.canonical_episode_id
         FROM library_entries l JOIN profiles p ON p.profile_id=l.profile_id
         JOIN users u ON u.user_id=p.user_id AND u.active
         JOIN canonical_media m ON m.canonical_id=l.canonical_media_id
         JOIN canonical_episodes e ON e.canonical_media_id=m.canonical_id
         WHERE l.status='watching' AND m.domain IN ('anime','show') AND m.anime_format IS DISTINCT FROM 'movie'
           AND e.kind='regular' AND e.aired_at>=l.watching_since AND e.aired_at<=NOW()
           AND NOT EXISTS (SELECT FROM episode_airing_notices n
                           WHERE n.profile_id=l.profile_id AND n.canonical_episode_id=e.canonical_episode_id)
         ORDER BY e.aired_at,e.canonical_episode_id,l.profile_id LIMIT 100
         ON CONFLICT DO NOTHING"
    ).execute(&mut *tx).await.map_err(|_|"cannot record episode premiere")?.rows_affected();
    for _ in 0..due {
        Notice::EpisodeAired
            .enqueue(&mut tx, &destinations)
            .await
            .map_err(|_| "cannot enqueue airing")?;
    }
    tx.commit().await.map_err(|_| "cannot commit airing pass")
}
