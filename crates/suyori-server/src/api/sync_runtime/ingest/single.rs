//! Resolve new individual library links with episode detail.

use super::*;
use crate::{api::conversions::proto_episode_to_canonical, registry::PluginRegistry};
use suyori_contracts::buffa::MessageField;
use suyori_contracts::suyori::plugin::v1::{
    GetEpisodesMetadataRequest, GetMediaMetadataRequest, MappingPluginServiceClient,
    MetadataPluginServiceClient, ResolveIdsRequest,
};
/// Resolve an external ID to an existing canonical media UUID or ingest fresh metadata + episodes.
pub async fn resolve_or_ingest_media(
    state: &CoreState,
    domain: MediaDomain,
    ext_id: &ExternalId,
) -> Result<Uuid, String> {
    if !in_domain(ext_id, domain) {
        return Err("invalid identifier domain".into());
    }
    let provider = ext_id.provider.to_ascii_lowercase();
    let normalized_ext = ensure_ext_id_domain(ext_id, domain);
    let mut existing_placeholder_id: Option<Uuid> = None;
    let mut all_ext_ids = vec![normalized_ext.clone()];

    if let Some(existing) = state
        .store
        .find_media_by_external_id(&provider, domain, &ext_id.value)
        .await?
    {
        match state.store.get_media(existing).await? {
            Some(existing_media)
                if is_placeholder_media(&existing_media, &provider, &ext_id.value) =>
            {
                existing_placeholder_id = Some(existing);
                merge_stored_external_ids(&mut all_ext_ids, &existing_media);
            }
            Some(_) => return Ok(existing),
            None => {
                existing_placeholder_id = Some(existing);
            }
        }
    }

    // 1. Enrich external IDs through configured `mapping` plugins (best-effort).
    for mapper in state.plugins.by_category("mapping") {
        let pid = mapper.config.id.clone();
        let query_id = normalized_ext.clone();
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
            for r in resolved.into_iter().filter(|r| in_domain(r, domain)) {
                let r_provider = r.provider.to_ascii_lowercase();
                if let Ok(Some(existing)) = state
                    .store
                    .find_media_by_external_id(&r_provider, domain, &r.value)
                    .await
                    && existing_placeholder_id != Some(existing)
                {
                    match state.store.get_media(existing).await? {
                        Some(existing_media)
                            if is_placeholder_media(&existing_media, &r_provider, &r.value) =>
                        {
                            existing_placeholder_id.get_or_insert(existing);
                        }
                        Some(_) => return Ok(existing),
                        None => {}
                    }
                }
                push_unique_ext_id(&mut all_ext_ids, ensure_ext_id_domain(&r, domain));
            }
        }
    }

    let canonical_id = existing_placeholder_id.unwrap_or_else(Uuid::now_v7);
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
                if !valid_metadata(&meta, domain) {
                    continue;
                }
                let mut m = proto_metadata_to_canonical(canonical_id, &meta, &pid);
                normalize_canonical_domain(&mut m, domain);
                merge_proto_external_ids(&mut m, &all_ext_ids, domain, &pid);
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
    let final_media = canonical.unwrap_or_else(|| {
        build_placeholder_media(canonical_id, domain, &normalized_ext, &all_ext_ids)
    });

    state
        .store
        .upsert_canonical_media(final_media, episodes)
        .await?;
    Ok(canonical_id)
}
