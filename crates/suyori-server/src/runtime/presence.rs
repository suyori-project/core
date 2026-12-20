//! Endpoint-bound opt-in playback presence. Delivery runs off the request
//! path. Neither starting playback nor a health probe publishes activity.
use super::ticker;
use crate::api::conversions::episode_to_proto;
use crate::ops::to_proto_domain;
use crate::registry::{PluginRegistry, chrono_to_proto_ts};
use crate::state::CoreState;
use crate::store::presence_pg::{self, Activity};
use std::{collections::HashMap, sync::Arc, time::Duration};
use suyori_contracts::connectrpc::client::{ClientConfig, HttpClient};
use suyori_contracts::suyori::common::v1::{CanonicalRef, HealthState};
use suyori_contracts::suyori::plugin::v1::{
    ClearPresenceRequest, GetPresenceCapabilitiesRequest, PresencePluginServiceClient,
    UpdatePresenceRequest,
};
use tokio::{sync::watch, task::JoinSet};
use uuid::Uuid;

async fn endpoint(
    cfg: ClientConfig,
) -> Result<(PresencePluginServiceClient<HttpClient>, Uuid), String> {
    let client = PresencePluginServiceClient::new(PluginRegistry::http_client_for(&cfg)?, cfg);
    let caps = client
        .get_presence_capabilities(GetPresenceCapabilitiesRequest::default())
        .await
        .map_err(|_| "cannot read presence capabilities")?
        .into_view()
        .to_owned_message()
        .capabilities;
    let id = caps
        .bound_profile_id
        .as_deref()
        .filter(|_| caps.supports_playback_progress)
        .and_then(|raw| Uuid::parse_str(raw).ok().filter(|id| id.to_string() == raw))
        .ok_or("unbound presence destination")?;
    Ok((client, id))
}

/// A configured but unreachable plugin cannot be selected for the first time.
async fn eligible(state: &CoreState, plugin: &str, check: BindingCheck) -> Option<Uuid> {
    let entry = state
        .plugins
        .by_category("presence")
        .into_iter()
        .find(|p| p.config.id == plugin)?;
    if matches!(check, BindingCheck::Probe) {
        state.plugins.probe_plugin(plugin).await.ok()?;
    }
    if entry.status_record().await.health.as_known() != Some(HealthState::HEALTH_STATE_HEALTHY) {
        return None;
    }
    state
        .plugins
        .execute_guarded(plugin, |cfg| async move {
            endpoint(cfg).await.map(|(_, profile)| profile)
        })
        .await
        .ok()
}

#[derive(Clone, Copy)]
pub(crate) enum BindingCheck {
    Probe,
    // Revocation must not queue a desktop health probe behind the activity
    // it is cancelling. Use the last observed health and a live binding RPC.
    Revocation,
}

pub(crate) async fn bindings(
    state: &Arc<CoreState>,
    check: BindingCheck,
) -> HashMap<Uuid, Vec<String>> {
    let mut tasks = JoinSet::new();
    for plugin in state.plugins.by_category("presence") {
        let state = state.clone();
        tasks.spawn(async move {
            let id = &plugin.config.id;
            eligible(&state, id, check)
                .await
                .map(|profile| (profile, id.clone()))
        });
    }
    let mut result = HashMap::<Uuid, Vec<String>>::new();
    while let Some(task) = tasks.join_next().await {
        if let Ok(Some((profile, id))) = task {
            result.entry(profile).or_default().push(id);
        }
    }
    for bindings in result.values_mut() {
        bindings.sort_unstable();
    }
    result
}

pub(super) async fn run(state: Arc<CoreState>, plugin: String, mut stop: watch::Receiver<bool>) {
    let mut ticks = ticker(Duration::from_millis(300));
    loop {
        tokio::select! {
            biased;
            _ = stop.changed() => return,
            _ = ticks.tick() => {
                if deliver_one(&state, &plugin).await.is_err() {
                    tracing::warn!(plugin_id=%plugin, "presence queue unavailable");
                }
            }
        }
    }
}

async fn deliver_one(state: &CoreState, plugin: &str) -> Result<(), &'static str> {
    let pool = state.store.pg_pool().ok_or("missing PostgreSQL")?;
    let timeout = state
        .plugins
        .get(plugin)
        .map_err(|_| "unknown destination")?
        .config
        .timeout_ms;
    let lease = Duration::from_millis(timeout).as_secs_f64() + 5.0;
    let Some(claim) = presence_pg::claim(pool, plugin, lease)
        .await
        .map_err(|_| "cannot claim activity")?
    else {
        return Ok(());
    };
    let current = &claim;
    let sent = state
        .plugins
        .execute_guarded(plugin, |cfg| async move {
            let (client, bound) = endpoint(cfg).await?;
            if bound != current.profile {
                return Err("presence destination changed".into());
            }
            if current.clear {
                if !current.should_clear(pool).await? {
                    return Ok(false);
                }
                client
                    .clear_presence(ClearPresenceRequest {
                        profile_id: bound.to_string(),
                        ..Default::default()
                    })
                    .await
                    .map_err(|_| "cannot clear activity")?;
            } else {
                let Some(activity) = current.activity(pool).await? else {
                    return Ok(false);
                };
                client
                    .update_presence(update(bound, activity))
                    .await
                    .map_err(|_| "cannot send activity")?;
            }
            Ok(true)
        })
        .await;
    presence_pg::settle(pool, &claim, matches!(sent, Ok(true)))
        .await
        .map_err(|_| "cannot settle activity")
}

fn update(profile: Uuid, activity: Activity) -> UpdatePresenceRequest {
    UpdatePresenceRequest {
        profile_id: profile.to_string(),
        media: Some(CanonicalRef {
            canonical_id: activity.media_id.to_string(),
            domain: to_proto_domain(activity.domain).into(),
            ..Default::default()
        })
        .into(),
        episode: activity
            .episode
            .as_ref()
            .map(|ep| episode_to_proto(ep).episode_ref)
            .unwrap_or_default(),
        title: activity.title,
        paused: activity.paused,
        position_seconds: activity.position,
        duration_seconds: activity.duration,
        updated_at: Some(chrono_to_proto_ts(activity.recorded)).into(),
        ..Default::default()
    }
}
