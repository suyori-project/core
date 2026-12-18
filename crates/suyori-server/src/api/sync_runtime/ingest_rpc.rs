//! Batched ConnectRPC mapping and metadata plugin fetchers used by `sync_runtime::ingest`.

use std::collections::{HashMap, HashSet};

use suyori_contracts::buffa::MessageField;
use suyori_contracts::connectrpc::{ConnectError, ErrorCode};
use suyori_contracts::suyori::common::v1::ExternalId;
use suyori_contracts::suyori::plugin::v1::{
    BatchGetMediaMetadataRequest, BatchResolveIdsRequest, GetMediaMetadataRequest,
    GetMetadataCapabilitiesRequest, IdMappingResult, MappingPluginServiceClient,
    MediaMetadata as ProtoMediaMetadata, MetadataPluginServiceClient, ResolveIdsRequest,
};
use suyori_domain::media::MediaDomain;
use uuid::Uuid;

use crate::registry::{PluginCallError, PluginRegistry};
use crate::state::CoreState;

use super::super::conversions::proto_domain_to_domain;
use super::ingest::{
    METADATA_BATCH_SIZE, PendingIngest, ensure_ext_id_domain, is_placeholder_media,
    push_unique_ext_id,
};

enum BatchMappingOutcome {
    Results(Vec<IdMappingResult>),
    Unimplemented,
}

enum BatchMetadataOutcome {
    Items(Vec<ProtoMediaMetadata>),
    Unimplemented,
}

pub(super) async fn enrich_pending_with_mappers(
    state: &CoreState,
    domain: MediaDomain,
    pending: &mut [PendingIngest],
    resolved: &mut HashMap<(String, String), Uuid>,
) -> Result<(), String> {
    let mappers = state.plugins.by_category("mapping");
    if mappers.is_empty() {
        return Ok(());
    }

    for mapper in mappers {
        let pid = mapper.config.id.clone();
        let active_indices: Vec<usize> = pending
            .iter()
            .enumerate()
            .filter(|(_, item)| item.resolved_id.is_none())
            .map(|(idx, _)| idx)
            .collect();
        if active_indices.is_empty() {
            break;
        }

        let mut batch_unimplemented = false;
        let mut mapper_failed = false;

        for idx_chunk in active_indices.chunks(METADATA_BATCH_SIZE) {
            let sources: Vec<ExternalId> = idx_chunk
                .iter()
                .map(|&idx| pending[idx].primary_ext.clone())
                .collect();

            let mut mapping_results: Vec<IdMappingResult> = Vec::new();
            if !batch_unimplemented {
                let batch_res = state
                    .plugins
                    .execute_guarded(&pid, |cfg| async move {
                        let http = PluginRegistry::http_client_for(&cfg)?;
                        let client = MappingPluginServiceClient::new(http, cfg);
                        match client
                            .batch_resolve_ids(BatchResolveIdsRequest {
                                sources,
                                ..Default::default()
                            })
                            .await
                        {
                            Ok(resp) => Ok(BatchMappingOutcome::Results(
                                resp.into_view().to_owned_message().results,
                            )),
                            Err(err) if is_unimplemented_error(&err) => {
                                Ok(BatchMappingOutcome::Unimplemented)
                            }
                            Err(err) => Err(err.to_string()),
                        }
                    })
                    .await;

                match batch_res {
                    Ok(BatchMappingOutcome::Results(results)) => {
                        mapping_results = results;
                    }
                    Ok(BatchMappingOutcome::Unimplemented) => {
                        batch_unimplemented = true;
                    }
                    Err(_) => break,
                }
            }

            if batch_unimplemented {
                for &idx in idx_chunk {
                    let query_id = pending[idx].primary_ext.clone();
                    match state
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
                            Ok(resp.into_view().to_owned_message().result.into_option())
                        })
                        .await
                    {
                        Ok(Some(res)) => mapping_results.push(res),
                        Ok(None) => {}
                        Err(PluginCallError::CircuitOpen(_)) => {
                            mapper_failed = true;
                            break;
                        }
                        Err(_) => {}
                    }
                }
            }

            for res in mapping_results {
                let Some(src) = res.source.into_option() else {
                    continue;
                };
                let src_key = (src.provider.to_ascii_lowercase(), src.value);
                let Some(&idx) = idx_chunk.iter().find(|&&i| pending[i].key == src_key) else {
                    continue;
                };
                for r in res.resolved {
                    if pending[idx].resolved_id.is_some() {
                        break;
                    }
                    let r_provider = r.provider.to_ascii_lowercase();
                    if let Ok(Some(mapped_existing)) = state
                        .store
                        .find_media_by_external_id(&r_provider, domain, &r.value)
                        .await
                        && pending[idx].existing_id != Some(mapped_existing)
                    {
                        match state.store.get_media(mapped_existing).await? {
                            Some(existing_media)
                                if is_placeholder_media(&existing_media, &r_provider, &r.value) =>
                            {
                                pending[idx].existing_id.get_or_insert(mapped_existing);
                            }
                            Some(_) => {
                                pending[idx].resolved_id = Some(mapped_existing);
                                resolved.insert(pending[idx].key.clone(), mapped_existing);
                                break;
                            }
                            None => {}
                        }
                    }
                    push_unique_ext_id(
                        &mut pending[idx].all_ext_ids,
                        ensure_ext_id_domain(&r, domain),
                    );
                }
            }

            if mapper_failed {
                break;
            }
        }
    }

    Ok(())
}

pub(super) async fn fetch_pending_metadata_batches(
    state: &CoreState,
    domain: MediaDomain,
    pending: &mut [PendingIngest],
) {
    for meta_plugin in state.plugins.by_category("metadata") {
        if !pending
            .iter()
            .any(|item| item.resolved_id.is_none() && item.fetched_meta.is_none())
        {
            break;
        }

        let pid = meta_plugin.config.id.clone();
        let caps = match state
            .plugins
            .execute_guarded(&pid, |cfg| async move {
                let http = PluginRegistry::http_client_for(&cfg)?;
                let client = MetadataPluginServiceClient::new(http, cfg);
                match client
                    .get_metadata_capabilities(GetMetadataCapabilitiesRequest::default())
                    .await
                {
                    Ok(resp) => Ok(resp
                        .into_view()
                        .to_owned_message()
                        .capabilities
                        .into_option()),
                    Err(err) if is_unimplemented_error(&err) => Ok(None),
                    Err(err) => Err(err.to_string()),
                }
            })
            .await
        {
            Ok(c) => c,
            Err(err) => {
                tracing::warn!(
                    plugin_id = %pid,
                    error = %err,
                    "GetMetadataCapabilities failed; skipping metadata plugin"
                );
                continue;
            }
        };

        if let Some(ref c) = caps
            && !c.supported_domains.is_empty()
            && !c
                .supported_domains
                .iter()
                .filter_map(|d| proto_domain_to_domain(*d))
                .any(|d| d == domain)
        {
            continue;
        }

        let supported_providers: Vec<String> = caps
            .as_ref()
            .map(|c| {
                c.supported_id_providers
                    .iter()
                    .map(|p| p.to_ascii_lowercase())
                    .collect()
            })
            .unwrap_or_default();
        let chunk_size = caps
            .as_ref()
            .map(|c| c.max_batch_size as usize)
            .filter(|&n| n > 0)
            .unwrap_or(METADATA_BATCH_SIZE)
            .min(METADATA_BATCH_SIZE);

        let eligible_by_item: Vec<(usize, Vec<ExternalId>)> = pending
            .iter()
            .enumerate()
            .filter(|(_, item)| item.resolved_id.is_none() && item.fetched_meta.is_none())
            .map(|(idx, item)| {
                let ids: Vec<ExternalId> = item
                    .all_ext_ids
                    .iter()
                    .filter(|ext| {
                        supported_providers.is_empty()
                            || supported_providers
                                .iter()
                                .any(|p| p.eq_ignore_ascii_case(&ext.provider))
                    })
                    .cloned()
                    .collect();
                (idx, ids)
            })
            .collect();
        let max_depth = eligible_by_item
            .iter()
            .map(|(_, ids)| ids.len())
            .max()
            .unwrap_or(0);

        let mut batch_unimplemented = false;
        let mut plugin_failed = false;

        for depth in 0..max_depth {
            let mut query_seen: HashSet<(String, String)> = HashSet::new();
            let mut query_ids: Vec<ExternalId> = Vec::new();
            for (idx, ids) in &eligible_by_item {
                if pending[*idx].resolved_id.is_some() || pending[*idx].fetched_meta.is_some() {
                    continue;
                }
                let Some(ext) = ids.get(depth) else {
                    continue;
                };
                let qk = (ext.provider.to_ascii_lowercase(), ext.value.clone());
                if query_seen.insert(qk) {
                    query_ids.push(ext.clone());
                }
            }
            if query_ids.is_empty() {
                continue;
            }

            for chunk in query_ids.chunks(chunk_size) {
                if !batch_unimplemented {
                    let chunk_vec = chunk.to_vec();
                    let batch_res = state
                        .plugins
                        .execute_guarded(&pid, |cfg| async move {
                            let http = PluginRegistry::http_client_for(&cfg)?;
                            let client = MetadataPluginServiceClient::new(http, cfg);
                            match client
                                .batch_get_media_metadata(BatchGetMediaMetadataRequest {
                                    external_ids: chunk_vec,
                                    preferred_languages: vec!["en".into(), "ja".into()],
                                    ..Default::default()
                                })
                                .await
                            {
                                Ok(resp) => Ok(BatchMetadataOutcome::Items(
                                    resp.into_view().to_owned_message().items,
                                )),
                                Err(err) if is_unimplemented_error(&err) => {
                                    Ok(BatchMetadataOutcome::Unimplemented)
                                }
                                Err(err) => Err(err.to_string()),
                            }
                        })
                        .await;

                    match batch_res {
                        Ok(BatchMetadataOutcome::Items(items)) => {
                            apply_batch_metadata_items(&pid, items, pending);
                        }
                        Ok(BatchMetadataOutcome::Unimplemented) => {
                            batch_unimplemented = true;
                        }
                        Err(err) => {
                            tracing::warn!(
                                plugin_id = %pid,
                                error = %err,
                                "BatchGetMediaMetadata failed"
                            );
                            plugin_failed = true;
                            break;
                        }
                    }
                }

                if batch_unimplemented {
                    for ext in chunk {
                        let ext_key = (ext.provider.to_ascii_lowercase(), ext.value.clone());
                        let still_needed = pending.iter().any(|item| {
                            item.resolved_id.is_none()
                                && item.fetched_meta.is_none()
                                && item.all_ext_ids.iter().any(|e| {
                                    e.provider.eq_ignore_ascii_case(&ext_key.0)
                                        && e.value == ext_key.1
                                })
                        });
                        if !still_needed {
                            continue;
                        }
                        let ext_for_meta = ext.clone();
                        match state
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
                            Ok(Some(meta)) => {
                                apply_single_metadata_item(&pid, &ext_key, meta, pending);
                            }
                            Ok(None) => {}
                            Err(PluginCallError::CircuitOpen(_)) => {
                                plugin_failed = true;
                                break;
                            }
                            Err(_) => {}
                        }
                    }
                }

                if plugin_failed {
                    break;
                }
            }

            if plugin_failed {
                break;
            }
        }
    }
}

fn apply_batch_metadata_items(
    pid: &str,
    items: Vec<ProtoMediaMetadata>,
    pending: &mut [PendingIngest],
) {
    for meta in items {
        if meta.external_ids.is_empty() {
            continue;
        }
        for item in pending.iter_mut() {
            if item.resolved_id.is_some() || item.fetched_meta.is_some() {
                continue;
            }
            let matched = meta.external_ids.iter().any(|mext| {
                item.all_ext_ids.iter().any(|req_ext| {
                    mext.provider.eq_ignore_ascii_case(&req_ext.provider)
                        && mext.value == req_ext.value
                })
            });
            if matched {
                item.fetched_meta = Some((pid.to_owned(), meta.clone()));
            }
        }
    }
}

fn apply_single_metadata_item(
    pid: &str,
    requested_key: &(String, String),
    meta: ProtoMediaMetadata,
    pending: &mut [PendingIngest],
) {
    for item in pending.iter_mut() {
        if item.resolved_id.is_some() || item.fetched_meta.is_some() {
            continue;
        }
        let matched_by_req = item.all_ext_ids.iter().any(|e| {
            e.provider.eq_ignore_ascii_case(&requested_key.0) && e.value == requested_key.1
        });
        let matched_by_meta = meta.external_ids.iter().any(|mext| {
            item.all_ext_ids.iter().any(|req_ext| {
                mext.provider.eq_ignore_ascii_case(&req_ext.provider) && mext.value == req_ext.value
            })
        });
        if matched_by_req || matched_by_meta {
            item.fetched_meta = Some((pid.to_owned(), meta.clone()));
        }
    }
}

fn is_unimplemented_error(err: &ConnectError) -> bool {
    err.code == ErrorCode::Unimplemented
        || err
            .to_string()
            .to_ascii_lowercase()
            .contains("unimplemented")
}
