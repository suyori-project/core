//! Live tracker synchronization runtime (`SyncNow` + 3-way reconciliation).

mod delivery;
pub(crate) use delivery::deliver_one;
mod ingest;
mod ingest_rpc;
mod tracker_io;

pub use ingest::{resolve_or_ingest_media, resolve_or_ingest_media_batch};

mod delta;
use std::collections::{BTreeSet, HashMap};
use suyori_config::TrackerSyncConfig;
use suyori_contracts::buffa::MessageField;
use suyori_contracts::suyori::plugin::v1::{
    GetLibraryCapabilitiesRequest, LibraryPluginServiceClient, TrackerAuthContext,
};
use suyori_domain::media::MediaDomain;
use suyori_domain::sync::{entry_semantically_eq, reconcile_entry};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::registry::{PluginRegistry, chrono_to_proto_ts};
use crate::runtime::{TrackerAccess, with_tracker};
use crate::state::CoreState;
use crate::store::reconcile_pg::{Applied, Baseline, LocalChange, Reconciliation};
use crate::store::{OpenSyncConflict, StoredTrackerLink, SyncSnapshotRecord, TrackerTokenSecret};

use self::tracker_io::{build_reconcile_policy, find_provider_external_id};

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
    let mut summary = SyncRunSummary::default();
    for binding in &state.effective_config.config.library_sync.trackers {
        let plugin = &binding.plugin_id;
        if target_plugin_id.is_some_and(|p| !p.trim().is_empty() && p.trim() != plugin) {
            continue;
        }
        let sub = sync_link(
            state,
            profile_id,
            binding,
            TrackerAccess::Interactive,
            pull_remote,
            push_local,
        )
        .await?;
        summary.imported += sub.imported;
        summary.updated += sub.updated;
        summary.deleted += sub.deleted;
        summary.pushed += sub.pushed;
        summary.conflicts += sub.conflicts;
    }
    Ok(summary)
}

pub(crate) async fn sync_link(
    state: &CoreState,
    profile_id: Uuid,
    binding: &TrackerSyncConfig,
    access: TrackerAccess,
    pull_remote: bool,
    push_local: bool,
) -> Result<SyncRunSummary, String> {
    let plugin = &binding.plugin_id;
    with_tracker(state, profile_id, plugin, access, async {
        // Resolve credentials and the latest cursor only after the previous
        // lease holder has committed, even for a freshly authorized link.
        let Some(link) = state
            .store
            .list_stored_tracker_links(profile_id)
            .await?
            .into_iter()
            .find(|l| l.plugin_id == *plugin)
        else {
            return Ok(SyncRunSummary::default());
        };
        sync_single_tracker(state, &link, binding, pull_remote, push_local).await
    })
    .await
}

async fn sync_single_tracker(
    state: &CoreState,
    link: &StoredTrackerLink,
    binding: &TrackerSyncConfig,
    pull_remote: bool,
    push_local: bool,
) -> Result<SyncRunSummary, String> {
    let auth = decrypt_tracker_auth(state, link)?;
    let plugin_id = &link.plugin_id;
    let policy = build_reconcile_policy(Some(binding));
    let domains = binding
        .domains
        .iter()
        .map(|d| MediaDomain::parse(d).map_err(|_| "invalid tracker domain"))
        .collect::<Result<BTreeSet<_>, _>>()?;
    let caps_proto = state
        .plugins
        .execute_guarded(plugin_id, |cfg| async move {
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
                .ok_or_else(|| "missing tracker capabilities".into())
        })
        .await
        .map_err(|_| "tracker capabilities unavailable")?;
    let caps = tracker_io::tracker_capabilities(&caps_proto);
    let pull = pull_remote && binding.sync_role != "push_only" && caps.supports_pull;
    let push = push_local && binding.sync_role != "pull_only" && caps.supports_push;
    let now = OffsetDateTime::now_utc();
    let mut summary = SyncRunSummary::default();
    let mut cursor = None;
    let single_domain = domains.len() == 1;
    let snapshots = state
        .store
        .list_sync_snapshots(link.profile_id, plugin_id)
        .await?;

    for domain in domains {
        if !caps.supported_domains.contains(&domain) {
            continue;
        }
        // A per-link watermark cannot safely be shared across multiple domains.
        let delta = if pull {
            let since = if single_domain {
                link.last_watermark.as_deref()
            } else {
                None
            };
            let delta = delta::pull(state, plugin_id, &auth, domain, since, now).await?;
            if single_domain {
                cursor = delta.cursor.clone();
            }
            delta
        } else {
            delta::Delta::default()
        };
        let local: HashMap<_, _> = state
            .store
            .list_library_entries(link.profile_id, Some(domain), &[])
            .await?
            .into_iter()
            .map(|(m, e)| (m.canonical_id, (m, e)))
            .collect();
        let mut media_ids = BTreeSet::new();
        media_ids.extend(delta.entries.keys().copied());
        media_ids.extend(delta.deleted.iter().copied());
        if delta.full || push {
            media_ids.extend(local.keys().copied());
        }
        for media in media_ids {
            let expected = local.get(&media).map(|(_, e)| e);
            let snapshot = snapshots.get(&media);
            let base = snapshot.map(|s| &s.state);
            let remote = delta.entries.get(&media);
            let deleted = delta.deleted.contains(&media);
            let observed = if deleted {
                None
            } else {
                remote.map(|(_, e)| e)
            };
            let unknown = !delta.full && observed.is_none() && !deleted;
            let can_push = push
                && (remote.is_some()
                    || find_provider_external_id(local.get(&media).map(|(m, _)| m), plugin_id)
                        .is_some());
            let change = if unknown {
                // Absence from an incremental page is never a remote deletion.
                if !can_push
                    || expected
                        .is_none_or(|e| base.is_some_and(|old| entry_semantically_eq(old, e)))
                {
                    continue;
                }
                Reconciliation {
                    media,
                    expected,
                    local: LocalChange::Keep,
                    baseline: Baseline::Queue,
                    conflicts: Vec::new(),
                }
            } else {
                let Some(outcome) = reconcile_entry(expected, observed, base, &caps, &policy, now)
                else {
                    continue;
                };
                let local = if outcome.should_delete_local {
                    LocalChange::Remove
                } else if outcome.should_update_local {
                    LocalChange::Save(outcome.merged_local)
                } else {
                    LocalChange::Keep
                };
                let baseline = if outcome.should_delete_local {
                    Baseline::Remove
                } else if can_push
                    && (outcome.remote_push.is_some()
                        || (caps_proto.supports_delete && outcome.should_delete_remote))
                {
                    Baseline::Queue
                } else if outcome.should_delete_remote
                    || (observed.is_none() && outcome.conflicts.is_empty())
                {
                    // A local-only entry on a pull has never been observed on
                    // this account. Recording it as synced would turn the next
                    // empty snapshot into a spurious remote deletion.
                    continue;
                } else {
                    Baseline::Save(Box::new(SyncSnapshotRecord {
                        profile_id: link.profile_id,
                        plugin_id: plugin_id.clone(),
                        canonical_media_id: media,
                        remote_entry_id: remote
                            .map(|(id, _)| id.clone())
                            .or_else(|| snapshot.map(|s| s.remote_entry_id.clone()))
                            .unwrap_or_default(),
                        state: outcome.new_snapshot,
                        synced_at: now,
                    }))
                };
                let conflicts = outcome
                    .conflicts
                    .into_iter()
                    .map(|conflict| OpenSyncConflict {
                        conflict_id: Uuid::now_v7(),
                        profile_id: link.profile_id,
                        canonical_media_id: media,
                        plugin_id: plugin_id.clone(),
                        field_name: conflict.field_name,
                        local_value: conflict.local_value,
                        remote_value: conflict.remote_value,
                        detected_at: now,
                    })
                    .collect();
                Reconciliation {
                    media,
                    expected,
                    local,
                    baseline,
                    conflicts,
                }
            };
            let deleted = matches!(change.local, LocalChange::Remove);
            let saved = matches!(change.local, LocalChange::Save(_));
            let conflicts = change.conflicts.len() as u32;
            match state.reconcile(link, change).await? {
                Applied::Superseded => continue,
                Applied::Saved => {}
                Applied::Queued(event) => {
                    if delivery::deliver_change(state, binding, event).await? {
                        summary.pushed += 1;
                    }
                }
            }
            summary.conflicts += conflicts;
            if deleted {
                summary.deleted += 1;
            }
            if saved {
                if expected.is_none() {
                    summary.imported += 1;
                } else {
                    summary.updated += 1;
                }
            }
        }
    }

    if pull {
        state
            .store
            .update_tracker_sync_cursor(link, cursor, OffsetDateTime::now_utc())
            .await?;
    }
    Ok(summary)
}
