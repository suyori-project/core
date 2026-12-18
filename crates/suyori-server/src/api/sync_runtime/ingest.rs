//! Best-effort single-entry tracker pushes/deletes and canonical media/metadata ingestion.

use std::collections::BTreeMap;

use suyori_config::TrackerSyncConfig;
use suyori_contracts::buffa::{EnumValue, MessageField};
use suyori_contracts::suyori::common::v1::ExternalId;
use suyori_contracts::suyori::plugin::v1::{
    DeleteRemoteEntriesRequest, GetEpisodesMetadataRequest, GetMediaMetadataRequest,
    LibraryPluginServiceClient, MappingPluginServiceClient, MetadataPluginServiceClient,
    RemoteLibraryEntry, ResolveIdsRequest, UpsertRemoteEntriesRequest,
};
use suyori_domain::media::{
    CanonicalEpisode, CanonicalMedia, ExternalId as DomainExternalId, MediaDomain, ReleaseStatus,
};
use suyori_domain::sync::{
    ConflictPolicy, LibraryEntryState, SyncReconcilePolicy, SyncRole, UnsupportedStatusStrategy,
    WatchStatus,
};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::ops::to_proto_domain;
use crate::registry::{PluginRegistry, chrono_to_proto_ts};
use crate::state::CoreState;
use crate::store::SyncSnapshotRecord;

use super::super::conversions::{
    proto_episode_to_canonical, proto_metadata_to_canonical, proto_ts_to_offset,
    proto_watch_status_to_domain, watch_status_to_proto,
};
use super::decrypt_tracker_auth;

/// Immediately push a single updated library entry to all linked bidirectional/push trackers.
pub async fn push_single_entry_best_effort(
    state: &CoreState,
    profile_id: Uuid,
    media: &CanonicalMedia,
    entry: &LibraryEntryState,
    clear_score: bool,
    clear_notes: bool,
    clear_custom_lists: bool,
) {
    let Ok(links) = state.store.list_stored_tracker_links(profile_id).await else {
        return;
    };
    let now = OffsetDateTime::now_utc();
    for link in links {
        let role = state
            .effective_config
            .config
            .library_sync
            .trackers
            .iter()
            .find(|t| t.plugin_id == link.plugin_id)
            .map(|t| t.sync_role.as_str())
            .unwrap_or("bidirectional");
        if role == "pull_only" {
            continue;
        }
        let Some(ext) = find_provider_external_id(Some(media), &link.plugin_id) else {
            continue;
        };
        let Ok(auth) = decrypt_tracker_auth(state, &link) else {
            continue;
        };
        let mut payload = build_remote_entry_payload(ext, entry, "");
        payload.clear_score = clear_score;
        payload.clear_notes = clear_notes;
        payload.clear_custom_lists = clear_custom_lists;

        let pid = link.plugin_id.clone();
        let res = state
            .plugins
            .execute_guarded(&pid, |cfg| async move {
                let http = PluginRegistry::http_client_for(&cfg)?;
                let client = LibraryPluginServiceClient::new(http, cfg);
                client
                    .upsert_remote_entries(UpsertRemoteEntriesRequest {
                        auth: MessageField::some(auth),
                        entries: vec![payload],
                        ..Default::default()
                    })
                    .await
                    .map_err(|e| e.to_string())?;
                Ok(())
            })
            .await;

        if res.is_ok() {
            let _ = state
                .store
                .upsert_sync_snapshot(SyncSnapshotRecord {
                    profile_id,
                    plugin_id: link.plugin_id.clone(),
                    canonical_media_id: media.canonical_id,
                    remote_entry_id: String::new(),
                    state: entry.clone(),
                    synced_at: now,
                })
                .await;
            let _ = state
                .store
                .update_tracker_sync_cursor(profile_id, &link.plugin_id, None, now)
                .await;
        } else if let Err(err) = res {
            tracing::warn!(plugin_id = %link.plugin_id, error = %err, "outbound library push failed");
        }
    }
}

/// Immediately delete a single library entry on linked bidirectional/push trackers.
pub async fn delete_single_entry_best_effort(
    state: &CoreState,
    profile_id: Uuid,
    media: &CanonicalMedia,
) {
    let Ok(links) = state.store.list_stored_tracker_links(profile_id).await else {
        return;
    };
    for link in links {
        let Some(ext) = find_provider_external_id(Some(media), &link.plugin_id) else {
            continue;
        };
        let Ok(auth) = decrypt_tracker_auth(state, &link) else {
            continue;
        };
        let pid = link.plugin_id.clone();
        let _ = state
            .plugins
            .execute_guarded(&pid, |cfg| async move {
                let http = PluginRegistry::http_client_for(&cfg)?;
                let client = LibraryPluginServiceClient::new(http, cfg);
                client
                    .delete_remote_entries(DeleteRemoteEntriesRequest {
                        auth: MessageField::some(auth),
                        external_ids: vec![ext],
                        ..Default::default()
                    })
                    .await
                    .map_err(|e| e.to_string())?;
                Ok(())
            })
            .await;
        let _ = state
            .store
            .delete_sync_snapshot(profile_id, &link.plugin_id, media.canonical_id)
            .await;
    }
}

/// Resolve an external ID to an existing canonical media UUID or ingest fresh metadata + episodes.
pub async fn resolve_or_ingest_media(
    state: &CoreState,
    domain: MediaDomain,
    ext_id: &ExternalId,
) -> Result<Uuid, String> {
    let provider = ext_id.provider.to_ascii_lowercase();
    if let Some(existing) = state
        .store
        .find_media_by_external_id(&provider, domain, &ext_id.value)
        .await?
    {
        return Ok(existing);
    }

    // 1. Enrich external IDs through configured `mapping` plugins (best-effort).
    let mut all_ext_ids = vec![ext_id.clone()];
    for mapper in state.plugins.by_category("mapping") {
        let pid = mapper.config.id.clone();
        let query_id = ext_id.clone();
        if let Ok(resolved) = state
            .plugins
            .execute_guarded(&pid, |cfg| async move {
                let http = PluginRegistry::http_client_for(&cfg)?;
                let client = MappingPluginServiceClient::new(http, cfg);
                let resp = client
                    .resolve_ids(ResolveIdsRequest {
                        source: MessageField::some(query_id),
                        ..Default::default()
                    })
                    .await
                    .map_err(|e| e.to_string())?;
                Ok(resp
                    .into_view()
                    .to_owned_message()
                    .result
                    .into_option()
                    .map(|r| r.resolved)
                    .unwrap_or_default())
            })
            .await
        {
            for r in resolved {
                if let Ok(Some(existing)) = state
                    .store
                    .find_media_by_external_id(&r.provider.to_ascii_lowercase(), domain, &r.value)
                    .await
                {
                    return Ok(existing);
                }
                if !all_ext_ids
                    .iter()
                    .any(|e| e.provider.eq_ignore_ascii_case(&r.provider) && e.value == r.value)
                {
                    all_ext_ids.push(r);
                }
            }
        }
    }

    let canonical_id = Uuid::now_v7();
    let mut canonical: Option<CanonicalMedia> = None;
    let mut episodes: Vec<CanonicalEpisode> = Vec::new();

    // 2. Fetch canonical metadata & episodes from configured `metadata` plugins (best-effort).
    'meta_ingest: for meta_plugin in state.plugins.by_category("metadata") {
        let pid = meta_plugin.config.id.clone();
        for ext_candidate in &all_ext_ids {
            let ext_for_meta = ext_candidate.clone();
            if let Ok(Some(meta)) = state
                .plugins
                .execute_guarded(&pid, |cfg| async move {
                    let http = PluginRegistry::http_client_for(&cfg)?;
                    let client = MetadataPluginServiceClient::new(http, cfg);
                    let resp = client
                        .get_media_metadata(GetMediaMetadataRequest {
                            external_id: MessageField::some(ext_for_meta),
                            preferred_languages: vec!["en".into(), "ja".into()],
                            ..Default::default()
                        })
                        .await
                        .map_err(|e| e.to_string())?;
                    Ok(resp.into_view().to_owned_message().metadata.into_option())
                })
                .await
            {
                let mut m = proto_metadata_to_canonical(canonical_id, &meta, &pid);
                for ext in &all_ext_ids {
                    if !m.external_ids.iter().any(|e| {
                        e.provider.eq_ignore_ascii_case(&ext.provider) && e.value == ext.value
                    }) {
                        m.external_ids.push(DomainExternalId {
                            provider: ext.provider.to_ascii_lowercase(),
                            domain,
                            value: ext.value.clone(),
                            confidence: if ext.confidence > 0.0 {
                                ext.confidence
                            } else {
                                1.0
                            },
                            source_plugin_id: pid.clone(),
                        });
                    }
                }
                canonical = Some(m);

                let ext_for_eps = ext_candidate.clone();
                if let Ok(ep_list) = state
                    .plugins
                    .execute_guarded(&pid, |cfg| async move {
                        let http = PluginRegistry::http_client_for(&cfg)?;
                        let client = MetadataPluginServiceClient::new(http, cfg);
                        let resp = client
                            .get_episodes_metadata(GetEpisodesMetadataRequest {
                                external_id: MessageField::some(ext_for_eps),
                                preferred_languages: vec!["en".into(), "ja".into()],
                                ..Default::default()
                            })
                            .await
                            .map_err(|e| e.to_string())?;
                        Ok(resp.into_view().to_owned_message().episodes)
                    })
                    .await
                {
                    episodes = ep_list
                        .iter()
                        .map(|ep| proto_episode_to_canonical(canonical_id, ep))
                        .collect();
                }
                break 'meta_ingest;
            }
        }
    }

    // 3. Fallback minimal canonical record if metadata plugins are offline (availability resilience).
    let final_media = canonical.unwrap_or_else(|| CanonicalMedia {
        canonical_id,
        domain,
        anime_format: None,
        release_status: ReleaseStatus::Unknown,
        primary_title: format!("{}:{}", ext_id.provider, ext_id.value),
        titles: Vec::new(),
        synopses: Vec::new(),
        release_year: None,
        started_at: None,
        ended_at: None,
        total_episodes: None,
        runtime_seconds: None,
        genres: Vec::new(),
        tags: Vec::new(),
        studios: Vec::new(),
        community_score: None,
        artwork: Vec::new(),
        is_adult: false,
        franchise_root_id: None,
        external_ids: all_ext_ids
            .iter()
            .map(|e| DomainExternalId {
                provider: e.provider.to_ascii_lowercase(),
                domain,
                value: e.value.clone(),
                confidence: 1.0,
                source_plugin_id: "library_sync".into(),
            })
            .collect(),
        relations: Vec::new(),
        updated_at: OffsetDateTime::now_utc(),
    });

    state
        .store
        .upsert_canonical_media(final_media, episodes)
        .await?;
    Ok(canonical_id)
}

pub(super) fn find_provider_external_id(
    media: Option<&CanonicalMedia>,
    plugin_id: &str,
) -> Option<ExternalId> {
    let media = media?;
    let expected_provider = plugin_id.strip_prefix("library_").unwrap_or(plugin_id);
    let link = media
        .external_ids
        .iter()
        .find(|e| e.provider.eq_ignore_ascii_case(expected_provider))
        .or_else(|| media.external_ids.first())?;
    Some(ExternalId {
        provider: link.provider.clone(),
        domain: EnumValue::from(to_proto_domain(link.domain)),
        value: link.value.clone(),
        confidence: link.confidence,
        ..Default::default()
    })
}

pub(super) fn remote_entry_to_state(
    rem: &RemoteLibraryEntry,
    now: OffsetDateTime,
) -> LibraryEntryState {
    LibraryEntryState {
        status: proto_watch_status_to_domain(rem.status).unwrap_or(WatchStatus::PlanToWatch),
        progress_count: rem.progress_count,
        rewatch_count: rem.rewatch_count,
        score_normalized: rem.score_normalized.and_then(|v| u8::try_from(v).ok()),
        started_at: rem.started_at.as_option().and_then(proto_ts_to_offset),
        completed_at: rem.completed_at.as_option().and_then(proto_ts_to_offset),
        notes: rem.notes.clone(),
        is_private: rem.is_private,
        custom_lists: rem.custom_lists.clone(),
        updated_at: rem
            .updated_at
            .as_option()
            .and_then(proto_ts_to_offset)
            .unwrap_or(now),
    }
}

pub(super) fn build_remote_entry_payload(
    external_id: ExternalId,
    state: &LibraryEntryState,
    remote_entry_id: &str,
) -> RemoteLibraryEntry {
    RemoteLibraryEntry {
        external_id: MessageField::some(external_id),
        status: EnumValue::from(watch_status_to_proto(state.status)),
        progress_count: state.progress_count,
        rewatch_count: state.rewatch_count,
        score_normalized: state.score_normalized.map(u32::from),
        started_at: state
            .started_at
            .map(chrono_to_proto_ts)
            .map(MessageField::some)
            .unwrap_or_default(),
        completed_at: state
            .completed_at
            .map(chrono_to_proto_ts)
            .map(MessageField::some)
            .unwrap_or_default(),
        updated_at: MessageField::some(chrono_to_proto_ts(state.updated_at)),
        notes: state.notes.clone(),
        is_private: state.is_private,
        custom_lists: state.custom_lists.clone(),
        remote_entry_id: remote_entry_id.to_owned(),
        ..Default::default()
    }
}

pub(super) fn build_reconcile_policy(cfg: Option<&TrackerSyncConfig>) -> SyncReconcilePolicy {
    let role = match cfg.map(|c| c.sync_role.as_str()) {
        Some("push_only") => SyncRole::PushOnly,
        Some("pull_only") => SyncRole::PullOnly,
        _ => SyncRole::Bidirectional,
    };
    let conflict_policy = match cfg.map(|c| c.conflict_policy.as_str()) {
        Some("prefer_local") => ConflictPolicy::PreferLocal,
        Some("prefer_remote") => ConflictPolicy::PreferRemote,
        Some("manual_review") => ConflictPolicy::ManualReview,
        _ => ConflictPolicy::NonRegressiveMerge,
    };
    let unsupported_status_strategy = match cfg.map(|c| c.unsupported_status_strategy.as_str()) {
        Some("map_to_fallback") => UnsupportedStatusStrategy::MapToFallback,
        _ => UnsupportedStatusStrategy::SkipStatusPush,
    };
    let mut status_fallback_map = BTreeMap::new();
    if let Some(c) = cfg {
        for (k, v) in &c.status_fallback_map {
            if let (Some(from), Some(to)) = (WatchStatus::parse(k), WatchStatus::parse(v)) {
                status_fallback_map.insert(from, to);
            }
        }
    }
    SyncReconcilePolicy {
        role,
        conflict_policy,
        unsupported_status_strategy,
        status_fallback_map,
    }
}
