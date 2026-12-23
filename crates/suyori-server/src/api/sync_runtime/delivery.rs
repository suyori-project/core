//! Durable tracker delivery. A successful transport is insufficient: the
//! plugin must explicitly acknowledge the external ID we attempted to change.

use std::time::Duration;

use suyori_config::TrackerSyncConfig;
use suyori_contracts::buffa::MessageField;
use suyori_contracts::suyori::plugin::v1::{
    DeleteRemoteEntriesRequest, GetLibraryCapabilitiesRequest, LibraryPluginServiceClient,
    UpsertRemoteEntriesRequest,
};
use suyori_domain::sync::prepare_remote_push;
use suyori_infra::{OutboxItem, OutboxQueue, postgres::DeliveryResult};
use uuid::Uuid;

use super::{credentials, tracker_io::*};
use crate::api::conversions::watch_status_to_proto;
use crate::registry::{PluginCallError, PluginRegistry};
use crate::runtime::{BUSY, TrackerAccess, with_tracker};
use crate::state::CoreState;

const CLAIM_TTL: Duration = Duration::from_secs(45);
const MAX_ATTEMPTS: u32 = 8;

pub(crate) async fn deliver_one(
    state: &CoreState,
    binding: &TrackerSyncConfig,
) -> Result<(), String> {
    let queue = state.outbox.postgres()?;
    let topic = format!("library_sync:{}", binding.plugin_id);
    if let Some(item) = queue
        .claim_batch(&topic, 1, CLAIM_TTL)
        .await
        .map_err(|_| "outbox claim failed")?
        .pop()
    {
        deliver(state, binding, item, false).await?;
    }
    Ok(())
}

/// SyncNow already holds the tracker lease and reports only confirmed writes.
pub(super) async fn deliver_change(
    state: &CoreState,
    binding: &TrackerSyncConfig,
    event: Uuid,
) -> Result<bool, String> {
    let queue = state.outbox.postgres()?;
    if let Some(item) = queue
        .claim_change(&binding.plugin_id, event, CLAIM_TTL)
        .await
        .map_err(|_| "outbox claim failed")?
    {
        return deliver(state, binding, item, true).await;
    }
    Ok(false)
}

async fn deliver(
    state: &CoreState,
    binding: &TrackerSyncConfig,
    item: OutboxItem,
    owns_lease: bool,
) -> Result<bool, String> {
    let plugin = &binding.plugin_id;
    let queue = state.outbox.postgres()?;
    let work = async {
        let Some((profile, media)) = queue
            .target(&item, plugin)
            .await
            .map_err(|_| "queue read failed")?
        else {
            return Err(BUSY.to_owned());
        };
        let attempt = send(state, binding, &item, profile, media);
        if owns_lease {
            attempt.await
        } else {
            with_tracker(state, profile, plugin, TrackerAccess::Background, attempt).await
        }
    };
    let result = tokio::time::timeout(Duration::from_secs(30), work).await;
    let disposition = match result {
        Ok(Ok(confirmed)) => return Ok(confirmed),
        Ok(Err(reason)) if reason == BUSY => DeliveryResult::Busy,
        _ if item.attempts >= MAX_ATTEMPTS => {
            DeliveryResult::DeadLetter("tracker retry budget exhausted")
        }
        _ => DeliveryResult::Retry(
            Duration::from_secs(1 << item.attempts.min(7)),
            "tracker delivery unconfirmed",
        ),
    };
    queue
        .settle_tracker(&item, disposition)
        .await
        .map_err(|_| "outbox settlement failed")?;
    Ok(false)
}

async fn send(
    state: &CoreState,
    binding: &TrackerSyncConfig,
    item: &OutboxItem,
    profile: Uuid,
    media_id: Uuid,
) -> Result<bool, String> {
    let plugin = &binding.plugin_id;
    let mut link = state
        .store
        .list_stored_tracker_links(profile)
        .await?
        .into_iter()
        .find(|l| l.plugin_id == *plugin)
        .ok_or("tracker unavailable")?;
    if binding.sync_role == "bidirectional"
        && binding.conflict_policy == "manual_review"
        && item.payload["reviewed"] != true
    {
        // One read pass reviews all outstanding edits for this account.
        // Only the newly approved revisions can be claimed for delivery.
        super::plan_sync(state, &mut link, binding, true, true).await?;
        return Err(BUSY.into());
    }
    let media = state
        .store
        .get_media(media_id)
        .await?
        .ok_or("media unavailable")?;
    if binding.sync_role == "pull_only"
        || !binding.domains.iter().any(|d| d == media.domain.as_str())
    {
        return Err("unsupported tracker policy".into());
    }
    let caps = state
        .plugins
        .execute_guarded(plugin, |cfg| async move {
            let http = PluginRegistry::http_client_for(&cfg)?;
            let client = LibraryPluginServiceClient::new(http, cfg);
            client
                .get_library_capabilities(GetLibraryCapabilitiesRequest::default())
                .await
                .map_err(|_| "tracker capabilities unavailable")?
                .into_view()
                .to_owned_message()
                .capabilities
                .into_option()
                .ok_or_else(|| "tracker capabilities missing".to_owned())
        })
        .await
        .map_err(|err| match err {
            PluginCallError::CircuitOpen(_) | PluginCallError::BulkheadSaturated(_) => BUSY,
            _ => "tracker unavailable",
        })?;
    let ext =
        find_provider_external_id(Some(&media), &caps).ok_or("tracker mapping unavailable")?;
    if !caps.supported_domains.contains(&ext.domain) {
        return Err("unsupported tracker domain".into());
    }
    let auth = credentials::authorized(state, &mut link).await?;
    let current = state.store.get_library_entry(profile, media_id).await?;
    let entry = current.as_ref();
    let episodes = if entry.is_some_and(|e| e.progress_count > 0) {
        super::coordinates::outgoing(state, &link, &media, &ext).await?
    } else {
        Vec::new()
    };
    if state
        .outbox
        .postgres()?
        .target(item, plugin)
        .await
        .map_err(|_| "queue unavailable")?
        .is_none()
    {
        return Err(BUSY.into());
    }

    let verify_delete = entry.is_none().then(|| auth.clone());
    let saved_id = state
        .plugins
        .execute_guarded(plugin, |cfg| async move {
            let http = PluginRegistry::http_client_for(&cfg)?;
            let client = LibraryPluginServiceClient::new(http, cfg);

            if let Some(entry) = entry {
                if !caps.supports_push || (entry.is_private && !caps.supports_private_flag) {
                    return Err("tracker cannot accept this change".into());
                }
                let detail = caps.supports_episode_granularity;
                let caps = tracker_capabilities(&caps);
                let projected =
                    prepare_remote_push(entry, &caps, &build_reconcile_policy(Some(binding)));
                let mut payload = build_remote_entry_payload(ext.clone(), entry, "");
                if detail {
                    payload.watched_episodes = episodes;
                }
                payload.status = projected
                    .status
                    .map(watch_status_to_proto)
                    .map(Into::into)
                    .unwrap_or_default();
                payload.rewatch_count = projected.rewatch_count.unwrap_or_default();
                payload.score_normalized = projected.score_normalized.map(u32::from);
                payload.notes = projected.notes.unwrap_or_default();
                payload.custom_lists = projected.custom_lists.unwrap_or_default();
                payload.clear_score = caps.score_max > 0
                    && entry.score_normalized.is_none()
                    && item.payload["clear_score"] == true;
                payload.clear_notes = caps.supports_notes
                    && entry.notes.is_empty()
                    && item.payload["clear_notes"] == true;
                payload.clear_custom_lists = caps.supports_custom_lists
                    && entry.custom_lists.is_empty()
                    && item.payload["clear_custom_lists"] == true;
                payload.clear_started_at =
                    entry.started_at.is_none() && item.payload["clear_started_at"] == true;
                payload.clear_completed_at =
                    entry.completed_at.is_none() && item.payload["clear_completed_at"] == true;
                let result = client
                    .upsert_remote_entries(UpsertRemoteEntriesRequest {
                        auth: MessageField::some(auth),
                        entries: vec![payload],
                        ..Default::default()
                    })
                    .await
                    .map_err(|_| "tracker update failed")?
                    .into_view()
                    .to_owned_message();
                if !result.failed_external_ids.is_empty() {
                    return Err("tracker refused update".into());
                }
                result
                    .saved
                    .into_iter()
                    .find(|saved| {
                        saved.external_id.as_option().is_some_and(|id| {
                            id.value == ext.value
                                && id.provider.eq_ignore_ascii_case(&ext.provider)
                                && id.domain == ext.domain
                        })
                    })
                    .map(|saved| Some(saved.remote_entry_id))
                    .ok_or_else(|| "tracker did not acknowledge update".into())
            } else {
                if !caps.supports_delete {
                    return Err("tracker cannot delete entries".into());
                }
                let id = ext.value.clone();
                let result = client
                    .delete_remote_entries(DeleteRemoteEntriesRequest {
                        auth: MessageField::some(auth),
                        external_ids: vec![ext],
                        ..Default::default()
                    })
                    .await
                    .map_err(|_| "tracker deletion failed")?
                    .into_view()
                    .to_owned_message();
                if result.deleted_external_ids.contains(&id) {
                    return Ok(Some(String::new()));
                }
                if !caps.supports_pull || !result.deleted_external_ids.is_empty() {
                    return Err("tracker did not acknowledge deletion".into());
                }
                Ok(None)
            }
        })
        .await
        .map_err(|err| match err {
            PluginCallError::CircuitOpen(_) | PluginCallError::BulkheadSaturated(_) => BUSY,
            _ => "tracker unavailable",
        })?;
    // A retry after an acknowledged write was lost can encounter a missing
    // entry. Require a complete fresh read before accepting such a response.
    let saved_id = if let Some(id) = saved_id {
        id
    } else {
        let grant = verify_delete.ok_or("missing deletion grant")?;
        let observed = super::delta::pull(state, plugin, &grant, media.domain, None).await?;
        if !observed.full || observed.entries.contains_key(&media_id) {
            return Err("tracker deletion unconfirmed".into());
        }
        String::new()
    };
    state
        .confirm_delivery(item, &link, media_id, current, saved_id)
        .await
}
