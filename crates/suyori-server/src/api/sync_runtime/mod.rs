//! Live tracker synchronization runtime (`SyncNow` + 3-way reconciliation).

mod ingest;
mod ingest_rpc;
mod tracker_io;

pub use ingest::{resolve_or_ingest_media, resolve_or_ingest_media_batch};
pub use tracker_io::{delete_single_entry_best_effort, push_single_entry_best_effort};

use std::collections::{BTreeSet, HashMap, HashSet};

use suyori_contracts::buffa::{EnumValue, MessageField};
use suyori_contracts::suyori::common::v1::ExternalId;
use suyori_contracts::suyori::plugin::v1::{
    DeleteRemoteEntriesRequest, GetLibraryCapabilitiesRequest, LibraryPluginServiceClient,
    ListRemoteDeltaRequest, RemoteLibraryEntry, TrackerAuthContext, UpsertRemoteEntriesRequest,
};
use suyori_domain::media::{CanonicalMedia, MediaDomain};
use suyori_domain::sync::{LibraryEntryState, TrackerCapabilities, reconcile_entry};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::ops::to_proto_domain;
use crate::registry::{PluginRegistry, chrono_to_proto_ts};
use crate::state::CoreState;
use crate::store::{OpenSyncConflict, StoredTrackerLink, SyncSnapshotRecord, TrackerTokenSecret};

use self::tracker_io::{
    build_reconcile_policy, build_remote_entry_payload, find_provider_external_id,
    remote_entry_to_state,
};
use super::conversions::{proto_domain_to_domain, proto_watch_status_to_domain};

/// Outcome counters from executing a live tracker sync pass.
#[derive(Debug, Default, Clone)]
pub struct SyncRunSummary {
    /// New entries imported from remote trackers.
    pub imported: u32,
    /// Existing entries updated locally.
    pub updated: u32,
    /// Entries deleted locally after remote deletion.
    pub deleted: u32,
    /// Entries pushed to remote trackers.
    pub pushed: u32,
    /// Open conflicts recorded for review.
    pub conflicts: u32,
}

/// Decrypt a profile's stored tracker OAuth credentials into a `TrackerAuthContext`.
pub fn decrypt_tracker_auth(
    state: &CoreState,
    link: &StoredTrackerLink,
) -> Result<TrackerAuthContext, String> {
    let aad = format!("tracker:{}:{}", link.profile_id, link.plugin_id);
    let raw = state.secrets.cipher.decrypt(
        &link.encrypted_tokens_aead,
        &link.aead_nonce,
        aad.as_bytes(),
    )?;
    let secret: TrackerTokenSecret =
        serde_json::from_slice(&raw).map_err(|e| format!("invalid tracker secret JSON: {e}"))?;
    Ok(TrackerAuthContext {
        account_handle: link.account_handle.clone(),
        access_token: secret.access_token,
        refresh_token: secret.refresh_token.unwrap_or_default(),
        expires_at: secret
            .expires_at_unix
            .and_then(|s| OffsetDateTime::from_unix_timestamp(s).ok())
            .map(chrono_to_proto_ts)
            .map(MessageField::some)
            .unwrap_or_default(),
        ..Default::default()
    })
}

/// Synchronize one or all linked library trackers for `profile_id`.
pub async fn sync_profile_trackers(
    state: &CoreState,
    profile_id: Uuid,
    target_plugin_id: Option<&str>,
    pull_remote: bool,
    push_local: bool,
) -> Result<SyncRunSummary, String> {
    let links = state.store.list_stored_tracker_links(profile_id).await?;
    let mut summary = SyncRunSummary::default();

    for link in links {
        if let Some(filter) = target_plugin_id
            && !filter.trim().is_empty()
            && link.plugin_id != filter.trim()
        {
            continue;
        }
        let sub = sync_single_tracker(state, &link, pull_remote, push_local).await?;
        summary.imported += sub.imported;
        summary.updated += sub.updated;
        summary.deleted += sub.deleted;
        summary.pushed += sub.pushed;
        summary.conflicts += sub.conflicts;
    }

    Ok(summary)
}

async fn sync_single_tracker(
    state: &CoreState,
    link: &StoredTrackerLink,
    pull_remote: bool,
    push_local: bool,
) -> Result<SyncRunSummary, String> {
    let auth = decrypt_tracker_auth(state, link)?;
    let plugin_id = link.plugin_id.clone();

    let cfg_binding = state
        .effective_config
        .config
        .library_sync
        .trackers
        .iter()
        .find(|t| t.plugin_id == plugin_id);
    let policy = build_reconcile_policy(cfg_binding);
    let domains: Vec<MediaDomain> = cfg_binding
        .map(|t| {
            t.domains
                .iter()
                .filter_map(|d| MediaDomain::parse(d).ok())
                .collect()
        })
        .filter(|v: &Vec<MediaDomain>| !v.is_empty())
        .unwrap_or_else(|| vec![MediaDomain::Anime]);

    let caps_proto = state
        .plugins
        .execute_guarded(&plugin_id, |cfg| async move {
            let http = PluginRegistry::http_client_for(&cfg)?;
            let client = LibraryPluginServiceClient::new(http, cfg);
            let resp = client
                .get_library_capabilities(GetLibraryCapabilitiesRequest::default())
                .await
                .map_err(|e| e.to_string())?;
            Ok(resp
                .into_view()
                .to_owned_message()
                .capabilities
                .into_option())
        })
        .await
        .map_err(|e| format!("GetLibraryCapabilities failed: {e}"))?
        .unwrap_or_default();

    let caps = TrackerCapabilities {
        supported_domains: caps_proto
            .supported_domains
            .iter()
            .filter_map(|d| proto_domain_to_domain(*d))
            .collect(),
        supported_statuses: caps_proto
            .supported_statuses
            .iter()
            .filter_map(|s| proto_watch_status_to_domain(*s))
            .collect(),
        supports_pull: caps_proto.supports_pull,
        supports_push: caps_proto.supports_push,
        supports_rewatch_count: caps_proto.supports_rewatch_count,
        supports_notes: caps_proto.supports_notes,
        supports_custom_lists: caps_proto.supports_custom_lists,
        supports_private_flag: caps_proto.supports_private_flag,
        score_max: caps_proto.score_max,
        score_step: caps_proto.score_step,
    };

    let now = OffsetDateTime::now_utc();
    let mut summary = SyncRunSummary::default();
    let mut latest_cursor = link.last_watermark.clone();
    let existing_snaps = state
        .store
        .list_sync_snapshots(link.profile_id, &plugin_id)
        .await?;

    for domain in domains {
        if !caps.supported_domains.is_empty() && !caps.supported_domains.contains(&domain) {
            continue;
        }

        let mut remote_by_media: HashMap<
            Uuid,
            (ExternalId, RemoteLibraryEntry, LibraryEntryState),
        > = HashMap::new();
        let mut explicit_deleted: HashSet<Uuid> = HashSet::new();
        let mut is_full_snapshot = false;

        if pull_remote && caps.supports_pull {
            let mut page_token = String::new();
            for _page in 0..64 {
                let auth_clone = auth.clone();
                let since_cursor = link.last_watermark.clone().unwrap_or_default();
                let dom_proto = to_proto_domain(domain);
                let token_clone = page_token.clone();

                let delta = state
                    .plugins
                    .execute_guarded(&plugin_id, |cfg| async move {
                        let http = PluginRegistry::http_client_for(&cfg)?;
                        let client = LibraryPluginServiceClient::new(http, cfg);
                        let resp = client
                            .list_remote_delta(ListRemoteDeltaRequest {
                                auth: MessageField::some(auth_clone),
                                domain: EnumValue::from(dom_proto),
                                since_cursor,
                                page_token: token_clone,
                                ..Default::default()
                            })
                            .await
                            .map_err(|e| e.to_string())?;
                        Ok(resp.into_view().to_owned_message())
                    })
                    .await
                    .map_err(|e| format!("ListRemoteDelta failed: {e}"))?;

                if delta.is_full_snapshot {
                    is_full_snapshot = true;
                }
                if !delta.next_cursor.trim().is_empty() {
                    latest_cursor = Some(delta.next_cursor);
                }

                let page_entries: Vec<(ExternalId, RemoteLibraryEntry)> = delta
                    .upserted
                    .into_iter()
                    .filter_map(|rem| {
                        let ext_id = rem.external_id.as_option().cloned()?;
                        Some((ext_id, rem))
                    })
                    .collect();
                let page_ext_ids: Vec<ExternalId> =
                    page_entries.iter().map(|(ext, _)| ext.clone()).collect();
                let resolved_ids =
                    resolve_or_ingest_media_batch(state, domain, &page_ext_ids).await?;

                for (ext_id, rem) in page_entries {
                    let key = (ext_id.provider.to_ascii_lowercase(), ext_id.value.clone());
                    let Some(&media_id) = resolved_ids.get(&key) else {
                        continue;
                    };
                    let rem_state = remote_entry_to_state(&rem, now);
                    remote_by_media.insert(media_id, (ext_id, rem, rem_state));
                }

                for del_ext in delta.deleted {
                    if let Ok(Some(mid)) = state
                        .store
                        .find_media_by_external_id(
                            &del_ext.provider.to_ascii_lowercase(),
                            domain,
                            &del_ext.value,
                        )
                        .await
                    {
                        explicit_deleted.insert(mid);
                    }
                }

                if delta.next_page_token.trim().is_empty() {
                    break;
                }
                page_token = delta.next_page_token;
            }
        }

        let local_entries = state
            .store
            .list_library_entries(link.profile_id, Some(domain), &[])
            .await?;
        let local_map: HashMap<Uuid, (CanonicalMedia, LibraryEntryState)> = local_entries
            .into_iter()
            .map(|(m, e)| (m.canonical_id, (m, e)))
            .collect();

        let mut all_media_ids: BTreeSet<Uuid> = BTreeSet::new();
        all_media_ids.extend(remote_by_media.keys().copied());
        all_media_ids.extend(explicit_deleted.iter().copied());
        if is_full_snapshot || push_local {
            all_media_ids.extend(local_map.keys().copied());
            all_media_ids.extend(existing_snaps.keys().copied());
        }

        let mut outbound_upserts = Vec::new();
        let mut outbound_deletes = Vec::new();

        for media_id in all_media_ids {
            let local_opt = local_map.get(&media_id).map(|(_, e)| e);
            let snap_opt = existing_snaps.get(&media_id);
            let base_opt = snap_opt.map(|s| &s.state);
            let remote_tuple = remote_by_media.get(&media_id);
            let remote_opt = if explicit_deleted.contains(&media_id) {
                None
            } else {
                remote_tuple.map(|(_, _, st)| st)
            };

            // If delta was NOT a full snapshot and media wasn't in delta or explicit_deleted,
            // only evaluate push_local when local changed since base_snapshot.
            if !is_full_snapshot && remote_opt.is_none() && !explicit_deleted.contains(&media_id) {
                if push_local
                    && let Some(loc) = local_opt
                    && base_opt.is_none_or(|b| b != loc)
                    && let Some(ext) = find_provider_external_id(
                        local_map.get(&media_id).map(|(m, _)| m),
                        &plugin_id,
                    )
                {
                    outbound_upserts.push(build_remote_entry_payload(
                        ext,
                        loc,
                        snap_opt.map(|s| s.remote_entry_id.as_str()).unwrap_or(""),
                    ));
                }
                continue;
            }

            let Some(outcome) =
                reconcile_entry(local_opt, remote_opt, base_opt, &caps, &policy, now)
            else {
                continue;
            };

            for conflict in outcome.conflicts {
                let _ = state
                    .store
                    .insert_sync_conflict(OpenSyncConflict {
                        conflict_id: Uuid::now_v7(),
                        profile_id: link.profile_id,
                        canonical_media_id: media_id,
                        plugin_id: plugin_id.clone(),
                        field_name: conflict.field_name,
                        local_value: conflict.local_value,
                        remote_value: conflict.remote_value,
                        detected_at: now,
                    })
                    .await;
                summary.conflicts += 1;
            }

            if outcome.should_delete_local {
                if state
                    .store
                    .delete_library_entry(link.profile_id, media_id)
                    .await?
                {
                    summary.deleted += 1;
                }
                state
                    .store
                    .delete_sync_snapshot(link.profile_id, &plugin_id, media_id)
                    .await?;
                continue;
            }

            if outcome.should_delete_remote && push_local {
                if let Some((ext, _, _)) = remote_tuple {
                    outbound_deletes.push(ext.clone());
                }
                state
                    .store
                    .delete_sync_snapshot(link.profile_id, &plugin_id, media_id)
                    .await?;
                continue;
            }

            if outcome.should_update_local {
                let was_new = local_opt.is_none();
                state
                    .store
                    .upsert_library_entry(
                        link.profile_id,
                        media_id,
                        outcome.merged_local.clone(),
                        None,
                    )
                    .await?;
                if was_new {
                    summary.imported += 1;
                } else {
                    summary.updated += 1;
                }
            }

            if push_local && outcome.remote_push.is_some() {
                let ext = remote_tuple.map(|(e, _, _)| e.clone()).or_else(|| {
                    find_provider_external_id(local_map.get(&media_id).map(|(m, _)| m), &plugin_id)
                });
                if let Some(ext) = ext {
                    outbound_upserts.push(build_remote_entry_payload(
                        ext,
                        &outcome.merged_local,
                        remote_tuple
                            .map(|(_, r, _)| r.remote_entry_id.as_str())
                            .or_else(|| snap_opt.map(|s| s.remote_entry_id.as_str()))
                            .unwrap_or(""),
                    ));
                }
            }

            state
                .store
                .upsert_sync_snapshot(SyncSnapshotRecord {
                    profile_id: link.profile_id,
                    plugin_id: plugin_id.clone(),
                    canonical_media_id: media_id,
                    remote_entry_id: remote_tuple
                        .map(|(_, r, _)| r.remote_entry_id.clone())
                        .or_else(|| snap_opt.map(|s| s.remote_entry_id.clone()))
                        .unwrap_or_default(),
                    state: outcome.new_snapshot,
                    synced_at: now,
                })
                .await?;
        }

        if !outbound_upserts.is_empty() && caps.supports_push {
            let auth_clone = auth.clone();
            let count = outbound_upserts.len() as u32;
            let res = state
                .plugins
                .execute_guarded(&plugin_id, |cfg| async move {
                    let http = PluginRegistry::http_client_for(&cfg)?;
                    let client = LibraryPluginServiceClient::new(http, cfg);
                    client
                        .upsert_remote_entries(UpsertRemoteEntriesRequest {
                            auth: MessageField::some(auth_clone),
                            entries: outbound_upserts,
                            ..Default::default()
                        })
                        .await
                        .map_err(|e| e.to_string())?;
                    Ok(())
                })
                .await;
            if res.is_ok() {
                summary.pushed += count;
            }
        }

        if !outbound_deletes.is_empty() && caps_proto.supports_delete {
            let auth_clone = auth.clone();
            let count = outbound_deletes.len() as u32;
            let res = state
                .plugins
                .execute_guarded(&plugin_id, |cfg| async move {
                    let http = PluginRegistry::http_client_for(&cfg)?;
                    let client = LibraryPluginServiceClient::new(http, cfg);
                    client
                        .delete_remote_entries(DeleteRemoteEntriesRequest {
                            auth: MessageField::some(auth_clone),
                            external_ids: outbound_deletes,
                            ..Default::default()
                        })
                        .await
                        .map_err(|e| e.to_string())?;
                    Ok(())
                })
                .await;
            if res.is_ok() {
                summary.pushed += count;
            }
        }
    }

    state
        .store
        .update_tracker_sync_cursor(link.profile_id, &plugin_id, latest_cursor, now)
        .await?;

    Ok(summary)
}
