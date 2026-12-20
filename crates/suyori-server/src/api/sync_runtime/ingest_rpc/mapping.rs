//! Batch and single-provider mapping lookup within one canonical domain.
use super::super::ingest::{
    ensure_ext_id_domain, in_domain, is_placeholder_media, push_unique_ext_id,
};
use super::*;
use std::collections::HashMap;
use suyori_contracts::suyori::plugin::v1::{
    BatchResolveIdsRequest, IdMappingResult, MappingPluginServiceClient, ResolveIdsRequest,
};

enum BatchMappingOutcome {
    Results(Vec<IdMappingResult>),
    Unimplemented,
}
pub(in crate::api::sync_runtime) async fn enrich_pending_with_mappers(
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
                if !in_domain(&src, domain) {
                    continue;
                }
                let src_key = (src.provider.to_ascii_lowercase(), src.value);
                let Some(&idx) = idx_chunk.iter().find(|&&i| pending[i].key == src_key) else {
                    continue;
                };
                for r in res.resolved.into_iter().filter(|id| in_domain(id, domain)) {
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
