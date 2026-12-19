//! Supervise independent per-plugin workers and the shared expiry pass.

mod reaper;

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use suyori_config::TrackerSyncConfig;
use suyori_infra::LeaseCoordinator;
use tokio::sync::watch;
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{MissedTickBehavior, interval, timeout};
use uuid::Uuid;

use crate::api::sync_runtime::{deliver_one, sync_profile_trackers};
use crate::state::CoreState;

impl CoreState {
    /// Start background services once both HTTP listeners have bound.
    pub fn start_background(self: Arc<Self>, stop: watch::Receiver<bool>) -> JoinHandle<()> {
        tokio::spawn(async move {
            let mut tasks = JoinSet::new();
            tasks.spawn(expire_loop(self.clone(), stop.clone()));
            for plugin in self
                .effective_config
                .config
                .plugins
                .iter()
                .filter(|p| p.enabled)
            {
                tasks.spawn(recover_loop(self.clone(), plugin.id.clone(), stop.clone()));
            }
            for binding in &self.effective_config.config.library_sync.trackers {
                tasks.spawn(poll_loop(self.clone(), binding.clone(), stop.clone()));
                if binding.sync_role != "pull_only" {
                    tasks.spawn(deliver_loop(self.clone(), binding.clone(), stop.clone()));
                }
            }
            while let Some(result) = tasks.join_next().await {
                if result.is_err() || !*stop.borrow() {
                    tracing::error!("background service exited unexpectedly");
                    break;
                }
            }
        })
    }
}

fn ticker(duration: Duration) -> tokio::time::Interval {
    let mut ticks = interval(duration);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    ticks
}

async fn recover_loop(state: Arc<CoreState>, plugin: String, mut stop: watch::Receiver<bool>) {
    let mut ticks = ticker(Duration::from_secs(5));
    ticks.tick().await;
    loop {
        tokio::select! {
            biased;
            _ = stop.changed() => return,
            _ = async {ticks.tick().await;state.plugins.recheck_unhealthy(&plugin).await;} => {}
        }
    }
}

async fn expire_loop(state: Arc<CoreState>, mut stop: watch::Receiver<bool>) {
    let mut ticks = ticker(Duration::from_secs(5));
    loop {
        tokio::select! {
            biased;
            _ = stop.changed() => return,
            result = async {ticks.tick().await; reaper::reap(&state).await} => {
                if let Err(reason) = result {
                    tracing::warn!(reason,"record expiry pass failed");
                }
            }
        }
    }
}

async fn deliver_loop(
    state: Arc<CoreState>,
    binding: TrackerSyncConfig,
    mut stop: watch::Receiver<bool>,
) {
    let mut ticks = ticker(Duration::from_millis(300));
    loop {
        tokio::select! {
            biased;
            _ = stop.changed() => return,
            _ = ticks.tick() => {}
        }
        let attempt = deliver_one(&state, &binding);
        tokio::pin!(attempt);
        tokio::select! {
            _ = stop.changed() => {
                // Drain the active RPC before exit. An interrupted claim remains
                // fenced and becomes eligible again when its database lease ends.
                let _ = timeout(Duration::from_secs(5),attempt).await;
                return;
            }
            result = &mut attempt => {
                if result.is_err() {
                    tracing::warn!(plugin_id=%binding.plugin_id,"tracker queue operation failed");
                }
            }
        }
    }
}

async fn poll_loop(
    state: Arc<CoreState>,
    binding: TrackerSyncConfig,
    mut stop: watch::Receiver<bool>,
) {
    let mut ticks = ticker(Duration::from_secs(2));
    loop {
        tokio::select! {
            biased;
            _ = stop.changed() => return,
            result = async {ticks.tick().await; poll_due(&state,&binding.plugin_id).await} => {
                if result.is_err() {
                    tracing::warn!(plugin_id=%binding.plugin_id,"cannot schedule tracker polling");
                }
            }
        }
    }
}

async fn poll_due(state: &CoreState, plugin: &str) -> Result<(), String> {
    let pool = state.store.pg_pool().ok_or("missing PostgreSQL")?;
    let profiles = sqlx::query_scalar::<_, Uuid>(
        "SELECT l.profile_id FROM profile_tracker_links l
         JOIN profiles p ON l.profile_id=p.profile_id JOIN users u ON p.user_id=u.user_id
         WHERE u.active AND l.plugin_id=$1 ORDER BY l.profile_id",
    )
    .bind(plugin)
    .fetch_all(pool)
    .await
    .map_err(|_| "tracker links unavailable")?;
    let period = Duration::from_secs(
        state
            .effective_config
            .config
            .library_sync
            .poll_interval_seconds,
    );
    for profile in profiles {
        let key = format!("tracker-poll:{plugin}:{profile}");
        // Every attempt has a distinct holder. The window lease stays in place
        // through restarts and is never renewed by the winning replica.
        let holder = Uuid::now_v7().to_string();
        if !state
            .leases
            .try_acquire(&key, &holder, period)
            .await
            .map_err(|_| "cannot acquire poll lease")?
        {
            continue;
        }
        match sync_profile_trackers(state, profile, Some(plugin), true, true).await {
            Err(e) if e == BUSY => {
                let _ = state.leases.release(&key, &holder).await;
            }
            Err(_) => tracing::warn!(plugin_id = plugin, "tracker reconciliation failed"),
            Ok(_) => {}
        }
    }
    Ok(())
}

pub(crate) const BUSY: &str = "tracker already active";

/// Serialize pulls, authenticated manual syncs and outbound delivery for a
/// single link. Long paginated calls must renew or stop before losing the lease.
pub(crate) async fn with_tracker<T>(
    state: &CoreState,
    profile: Uuid,
    plugin: &str,
    work: impl Future<Output = Result<T, String>>,
) -> Result<T, String> {
    let key = format!("tracker-work:{plugin}:{profile}");
    let holder = Uuid::now_v7().to_string();
    let ttl = Duration::from_secs(30);
    let acquire = || state.leases.try_acquire(&key, &holder, ttl);
    if !acquire().await.map_err(|_| "tracker lease unavailable")? {
        return Err(BUSY.into());
    }
    tokio::pin!(work);
    let result = loop {
        tokio::select! {
            biased;
            _ = tokio::time::sleep(ttl/3) => {
                if !matches!(timeout(ttl/3,acquire()).await,Ok(Ok(true))) {
                    break Err("tracker operation lease lost".into());
                }
            }
            result = &mut work => break result,
        }
    };
    if state.leases.release(&key, &holder).await.is_err() {
        tracing::warn!("tracker lease will expire automatically");
    }
    result
}
