//! Batched provider reads. Each eligible adapter can contribute one observation
//! per title. An upstream failure stops only that adapter's remaining requests.

use std::collections::BTreeMap;
use suyori_contracts::buffa::MessageField;
use suyori_contracts::connectrpc::{ConnectError, ErrorCode};
use suyori_contracts::suyori::common::v1::ExternalId;
use suyori_contracts::suyori::plugin::v1::{
    BatchGetMediaMetadataRequest, GetMediaMetadataRequest, GetMetadataCapabilitiesRequest,
    MediaMetadata, MetadataCapabilities, MetadataPluginServiceClient,
};
use suyori_domain::media::{MediaDomain, numbering::ProviderId};

use crate::registry::PluginRegistry;
use crate::state::CoreState;

use super::super::conversions::proto_domain_to_domain;
use super::ingest::{METADATA_BATCH_SIZE, PendingIngest, provider_id, source, valid_metadata};
mod mapping;
pub(super) use mapping::enrich_pending_with_mappers;

pub(super) async fn fetch_pending_metadata_batches(
    state: &CoreState,
    domain: MediaDomain,
    pending: &mut [PendingIngest],
) {
    for plugin in state.plugins.by_category("metadata") {
        let id = &plugin.config.id;
        let Ok(caps) = capabilities(state, id).await else {
            for item in pending.iter_mut() {
                item.incomplete = true;
            }
            continue;
        };
        if !caps.supported_domains.is_empty()
            && !caps
                .supported_domains
                .iter()
                .any(|d| proto_domain_to_domain(*d) == Some(domain))
        {
            continue;
        }
        if let Some(native) = metadata_native_provider(&caps) {
            for item in pending.iter_mut() {
                item.plugin_native_providers
                    .insert(id.clone(), native.clone());
            }
        }
        let chunk_size = match caps.max_batch_size {
            0 => METADATA_BATCH_SIZE,
            n => (n as usize).min(METADATA_BATCH_SIZE),
        };
        let eligible: Vec<_> = pending.iter().map(|item| candidates(item, &caps)).collect();
        let mut single = false;
        'provider: for depth in 0..eligible.iter().map(Vec::len).max().unwrap_or_default() {
            let mut queries = BTreeMap::new();
            let mut receivers: BTreeMap<ProviderId, Vec<usize>> = BTreeMap::new();
            for (idx, choices) in eligible.iter().enumerate() {
                if pending[idx].sources.contains_key(id) {
                    continue;
                }
                let Some(ext) = choices.get(depth) else {
                    continue;
                };
                let key = provider_id(ext);
                queries.entry(key.clone()).or_insert_with(|| ext.clone());
                receivers.entry(key).or_default().push(idx);
            }
            let queries: Vec<_> = queries.into_values().collect();
            for chunk in queries.chunks(chunk_size) {
                let Ok(rows) = read_chunk(state, id, chunk, &mut single).await else {
                    tracing::warn!(plugin_id=%id,"metadata provider unavailable");
                    for indices in receivers.values() {
                        for &idx in indices {
                            pending[idx].incomplete = true;
                        }
                    }
                    break 'provider;
                };
                let expected: std::collections::BTreeSet<_> =
                    chunk.iter().map(provider_id).collect();
                for row in rows {
                    if !valid_metadata(&row, domain) {
                        continue;
                    }
                    let mut matches = Vec::new();
                    for ext in &row.external_ids {
                        let key = provider_id(ext);
                        if expected.contains(&key)
                            && let Some(indices) = receivers.get(&key)
                        {
                            matches.extend_from_slice(indices);
                        }
                    }
                    for idx in matches {
                        let item = &mut pending[idx];
                        if item.sources.contains_key(id) {
                            continue;
                        }
                        if row.external_ids.iter().any(|ext| {
                            item.all_ext_ids.iter().any(|known| {
                                known.provider.eq_ignore_ascii_case(&ext.provider)
                                    && known.value != ext.value
                            })
                        }) {
                            continue;
                        }
                        let ordered_providers = ordered_metadata_id_providers(&caps);
                        let native = ordered_providers
                            .iter()
                            .find_map(|p| {
                                row.external_ids
                                    .iter()
                                    .find(|ext| p.eq_ignore_ascii_case(&ext.provider))
                            })
                            .unwrap_or(&row.external_ids[0]);
                        item.sources
                            .insert(id.clone(), source(domain, id, &row, provider_id(native)));
                    }
                }
            }
        }
    }
}

pub(crate) fn metadata_native_provider(caps: &MetadataCapabilities) -> Option<String> {
    let native = caps.native_id_provider.trim();
    (!native.is_empty()).then(|| native.to_ascii_lowercase())
}

pub(crate) fn ordered_metadata_id_providers(caps: &MetadataCapabilities) -> Vec<String> {
    let mut out = Vec::new();
    if let Some(native) = metadata_native_provider(caps) {
        out.push(native);
    }
    for provider in &caps.supported_id_providers {
        let trimmed = provider.trim();
        if !trimmed.is_empty() && !out.iter().any(|p| p.eq_ignore_ascii_case(trimmed)) {
            out.push(trimmed.to_ascii_lowercase());
        }
    }
    out
}

fn candidates(item: &PendingIngest, caps: &MetadataCapabilities) -> Vec<ExternalId> {
    let accepted = ordered_metadata_id_providers(caps);
    let mut eligible: Vec<_> = item
        .all_ext_ids
        .iter()
        .filter_map(|id| {
            let index = if accepted.is_empty() {
                0
            } else {
                accepted
                    .iter()
                    .position(|p| p.eq_ignore_ascii_case(&id.provider))?
            };
            Some((index, id.clone()))
        })
        .collect();
    eligible.sort_by_key(|(index, _)| *index);
    eligible.into_iter().map(|(_, id)| id).collect()
}

async fn capabilities(state: &CoreState, pid: &str) -> Result<MetadataCapabilities, ()> {
    state
        .plugins
        .execute_guarded(pid, |cfg| async move {
            let client =
                MetadataPluginServiceClient::new(PluginRegistry::http_client_for(&cfg)?, cfg);
            match client
                .get_metadata_capabilities(GetMetadataCapabilitiesRequest::default())
                .await
            {
                Ok(resp) => Ok(resp
                    .into_view()
                    .to_owned_message()
                    .capabilities
                    .into_option()
                    .unwrap_or_default()),
                Err(err) if is_unimplemented_error(&err) => Ok(MetadataCapabilities::default()),
                Err(_) => Err("metadata capabilities unavailable".into()),
            }
        })
        .await
        .map_err(|_| ())
}

async fn read_chunk(
    state: &CoreState,
    pid: &str,
    chunk: &[ExternalId],
    single: &mut bool,
) -> Result<Vec<MediaMetadata>, ()> {
    if !*single {
        let external_ids = chunk.to_vec();
        let rows = state
            .plugins
            .execute_guarded(pid, |cfg| async move {
                let client =
                    MetadataPluginServiceClient::new(PluginRegistry::http_client_for(&cfg)?, cfg);
                match client
                    .batch_get_media_metadata(BatchGetMediaMetadataRequest {
                        external_ids,
                        preferred_languages: vec!["en".into(), "ja".into()],
                        ..Default::default()
                    })
                    .await
                {
                    Ok(resp) => Ok(Some(resp.into_view().to_owned_message().items)),
                    Err(err) if is_unimplemented_error(&err) => Ok(None),
                    Err(_) => Err("metadata batch failed".into()),
                }
            })
            .await
            .map_err(|_| ())?;
        if let Some(rows) = rows {
            return Ok(rows);
        }
        *single = true;
    }
    let mut rows = Vec::new();
    for ext in chunk {
        let external_id = MessageField::some(ext.clone());
        let row = state
            .plugins
            .execute_guarded(pid, |cfg| async move {
                let client =
                    MetadataPluginServiceClient::new(PluginRegistry::http_client_for(&cfg)?, cfg);
                match client
                    .get_media_metadata(GetMediaMetadataRequest {
                        external_id,
                        preferred_languages: vec!["en".into(), "ja".into()],
                        ..Default::default()
                    })
                    .await
                {
                    Ok(resp) => Ok(resp.into_view().to_owned_message().metadata.into_option()),
                    Err(err) if err.code == ErrorCode::NotFound => Ok(None),
                    Err(_) => Err("metadata lookup failed".into()),
                }
            })
            .await
            .map_err(|_| ())?;
        if let Some(row) = row {
            rows.push(row);
        }
    }
    Ok(rows)
}

fn is_unimplemented_error(err: &ConnectError) -> bool {
    err.code == ErrorCode::Unimplemented
}
