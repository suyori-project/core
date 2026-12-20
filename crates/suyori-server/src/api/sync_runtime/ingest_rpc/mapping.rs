//! Bounded, same-domain mapping lookups. Keep the original forward rules:
//! the synthesized reverse from a season catalog cannot encode its source season.

use super::super::ingest::{in_domain, provider_id, push_unique_ext_id};
use super::*;
use std::collections::{HashMap, HashSet};
use suyori_contracts::suyori::plugin::v1::{
    BatchResolveIdsRequest, GetMappingCapabilitiesRequest, IdMappingResult,
    MappingPluginServiceClient, ResolveIdsRequest,
};
use suyori_domain::media::numbering::{EpisodeOffset, ProviderId};

const MAX_ALIASES: usize = 32;

type Responses = HashMap<ProviderId, IdMappingResult>;

pub(in crate::api::sync_runtime) async fn enrich_pending_with_mappers(
    state: &CoreState,
    domain: MediaDomain,
    pending: &mut [PendingIngest],
) {
    for mapper in state.plugins.by_category("mapping") {
        let pid = &mapper.config.id;
        let size = match batch_size(state, pid, domain).await {
            Ok(Some(size)) => size,
            Ok(None) => continue,
            Err(()) => {
                for item in pending.iter_mut() {
                    item.incomplete = true;
                }
                continue;
            }
        };
        let mut results = Responses::new();
        let mut sources: Vec<_> = pending.iter().map(|i| i.primary_ext.clone()).collect();
        let mut queried = HashSet::new();
        // A second, deduplicated batch recovers forward season constraints
        // and detects shared series IDs before treating them as aliases.
        for round in 0..2 {
            sources.retain(|e| queried.insert(provider_id(e)));
            if sources.is_empty() {
                break;
            }
            if query(state, pid, domain, &sources, size, &mut results)
                .await
                .is_err()
            {
                for item in pending.iter_mut() {
                    item.incomplete = true;
                }
                break;
            }
            if round == 0 {
                sources = results
                    .values()
                    .filter(|r| r.resolved.len() <= MAX_ALIASES)
                    .flat_map(|r| r.resolved.iter())
                    .filter(|id| in_domain(id, domain))
                    .cloned()
                    .collect();
                sources.sort_by_key(provider_id);
            }
        }
        for item in pending.iter_mut() {
            apply(pid, domain, item, &results);
        }
    }
}

fn ambiguous(row: &IdMappingResult, domain: MediaDomain) -> bool {
    if row.resolved.len() > MAX_ALIASES {
        return true;
    }
    let mut namespace = HashMap::new();
    for id in row.resolved.iter().filter(|id| in_domain(id, domain)) {
        if namespace
            .insert(id.provider.to_ascii_lowercase(), &id.value)
            .is_some_and(|old| old != &id.value)
        {
            return true;
        }
    }
    false
}

fn apply(pid: &str, domain: MediaDomain, item: &mut PendingIngest, results: &Responses) {
    let primary = provider_id(&item.primary_ext);
    let Some(row) = results.get(&primary) else {
        return;
    };
    // An ambiguous primary lookup must not collapse different entries.
    if ambiguous(row, domain) {
        return;
    }
    let mut members = HashSet::from([primary.clone()]);
    for mut alias in row
        .resolved
        .iter()
        .filter(|id| in_domain(id, domain))
        .cloned()
    {
        let target = provider_id(&alias);
        members.insert(target.clone());
        if results.get(&target).is_some_and(|r| ambiguous(r, domain)) {
            // An Anime series ID may apply to several separate cours. Its
            // offset remains valid, its ID alone cannot identify this entry.
            item.blocked.insert(target);
            continue;
        }
        alias.source_plugin_id = pid.to_owned();
        push_unique_ext_id(&mut item.all_ext_ids, alias);
    }
    for source in &members {
        if item.blocked.contains(source) {
            continue;
        }
        let Some(peer) = results.get(source) else {
            continue;
        };
        for wire in &peer.episode_rules {
            let Some(target) = wire
                .target_external_id
                .as_option()
                .filter(|id| in_domain(id, domain))
            else {
                continue;
            };
            let target = provider_id(target);
            if !members.contains(&target) {
                continue;
            }
            let rule = EpisodeOffset {
                plugin_id: pid.into(),
                source: source.clone(),
                target,
                target_season: wire.target_season,
                start: wire.source_episode_start,
                end: wire.source_episode_end,
                offset: wire.episode_offset,
            };
            if rule.valid() {
                item.rules.push(rule);
            }
        }
    }
    item.all_ext_ids
        .retain(|id| !item.blocked.contains(&provider_id(id)));
}

async fn batch_size(
    state: &CoreState,
    pid: &str,
    domain: MediaDomain,
) -> Result<Option<usize>, ()> {
    state
        .plugins
        .execute_guarded(pid, |cfg| async move {
            let client =
                MappingPluginServiceClient::new(PluginRegistry::http_client_for(&cfg)?, cfg);
            let caps = match client
                .get_mapping_capabilities(GetMappingCapabilitiesRequest::default())
                .await
            {
                Ok(r) => r.into_view().to_owned_message().capabilities,
                Err(e) if is_unimplemented_error(&e) => return Ok(Some(METADATA_BATCH_SIZE)),
                Err(_) => return Err("mapping capabilities unavailable".into()),
            };
            if !caps.supported_domains.is_empty()
                && !caps
                    .supported_domains
                    .iter()
                    .any(|d| proto_domain_to_domain(*d) == Some(domain))
            {
                return Ok(None);
            }
            Ok(Some(match caps.max_batch_size {
                0 => METADATA_BATCH_SIZE,
                n => (n as usize).min(METADATA_BATCH_SIZE),
            }))
        })
        .await
        .map_err(|_| ())
}

async fn query(
    state: &CoreState,
    pid: &str,
    domain: MediaDomain,
    ids: &[ExternalId],
    size: usize,
    results: &mut Responses,
) -> Result<(), ()> {
    let mut single = false;
    for chunk in ids.chunks(size) {
        let mut rows = Vec::new();
        if !single {
            let sources = chunk.to_vec();
            let batch = state
                .plugins
                .execute_guarded(pid, |cfg| async move {
                    let client = MappingPluginServiceClient::new(
                        PluginRegistry::http_client_for(&cfg)?,
                        cfg,
                    );
                    match client
                        .batch_resolve_ids(BatchResolveIdsRequest {
                            sources,
                            ..Default::default()
                        })
                        .await
                    {
                        Ok(r) => Ok(Some(r.into_view().to_owned_message().results)),
                        Err(e) if is_unimplemented_error(&e) => Ok(None),
                        Err(_) => Err("mapping batch unavailable".into()),
                    }
                })
                .await
                .map_err(|_| ())?;
            match batch {
                Some(batch) => rows = batch,
                None => single = true,
            }
        }
        if single {
            for id in chunk {
                let source = MessageField::some(id.clone());
                let row = state
                    .plugins
                    .execute_guarded(pid, |cfg| async move {
                        let client = MappingPluginServiceClient::new(
                            PluginRegistry::http_client_for(&cfg)?,
                            cfg,
                        );
                        let response = client
                            .resolve_ids(ResolveIdsRequest {
                                source,
                                ..Default::default()
                            })
                            .await
                            .map_err(|_| "mapping lookup failed")?;
                        Ok(response.into_view().to_owned_message().result.into_option())
                    })
                    .await
                    .map_err(|_| ())?;
                if let Some(row) = row {
                    rows.push(row);
                }
            }
        }
        for result in rows {
            if let Some(source) = result.source.as_option().filter(|id| in_domain(id, domain)) {
                let key = provider_id(source);
                if chunk.iter().any(|id| provider_id(id) == key) {
                    results.insert(key, result);
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ops::to_proto_domain;
    use suyori_contracts::suyori::plugin::v1::EpisodeOffsetRule;
    fn ext(provider: &str, value: &str) -> ExternalId {
        ExternalId {
            provider: provider.to_owned(),
            value: value.to_owned(),
            domain: to_proto_domain(MediaDomain::Anime).into(),
            ..Default::default()
        }
    }
    #[test]
    fn shared_series_never_becomes_an_alias_of_one_cour() {
        let episode_entry = ext("anilist", "101");
        let series = ext("tvdb", "71");
        let entry = IdMappingResult {
            source: MessageField::some(episode_entry.clone()),
            resolved: vec![series.clone(), ext("anidb", "103")],
            episode_rules: vec![EpisodeOffsetRule {
                target_external_id: MessageField::some(series.clone()),
                source_episode_start: 1,
                target_season: Some(2),
                episode_offset: 12,
                ..Default::default()
            }],
            ..Default::default()
        };
        let reverse = IdMappingResult {
            source: MessageField::some(series.clone()),
            resolved: vec![episode_entry.clone(), ext("anilist", "105")],
            ..Default::default()
        };
        let rows = Responses::from([
            (provider_id(&episode_entry), entry),
            (provider_id(&series), reverse),
        ]);
        let mut input = PendingIngest::new(episode_entry, None);
        apply("mapping_ids", MediaDomain::Anime, &mut input, &rows);
        assert_eq!(input.rules.len(), 1);
        assert_eq!(input.rules[0].target_season, Some(2));
        assert_eq!(input.rules[0].plugin_id, "mapping_ids");
        assert!(input.blocked.contains(&provider_id(&series)));
        assert_eq!(input.all_ext_ids.len(), 2);
        assert!(input.all_ext_ids.iter().all(|id| id.provider != "tvdb"));
        let mut ambiguous = PendingIngest::new(series, None);
        apply("mapping_ids", MediaDomain::Anime, &mut ambiguous, &rows);
        assert_eq!(ambiguous.all_ext_ids.len(), 1);
        assert!(ambiguous.rules.is_empty());
    }

    #[test]
    fn a_foreign_domain_or_unresolved_target_cannot_authorize_a_translation() {
        let id = ext("anilist", "101");
        let mut foreign = ext("tvdb", "71");
        foreign.domain = to_proto_domain(MediaDomain::Movie).into();
        let row = IdMappingResult {
            source: MessageField::some(id.clone()),
            resolved: vec![foreign.clone()],
            episode_rules: [foreign, ext("anidb", "107")]
                .into_iter()
                .map(|target| EpisodeOffsetRule {
                    target_external_id: MessageField::some(target),
                    source_episode_start: 1,
                    episode_offset: 7,
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        };
        let rows = Responses::from([(provider_id(&id), row)]);
        let mut item = PendingIngest::new(id, None);
        apply("mapping_ids", MediaDomain::Anime, &mut item, &rows);
        assert!(item.rules.is_empty());
        assert_eq!(item.all_ext_ids.len(), 1);
    }
}
