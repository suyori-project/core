//! Convert wire observations to domain contributions, then atomically publish one entry.
use super::*;
use crate::api::conversions::metadata_contribution;
use crate::store::media_pg::Claim;
use sha2::{Digest, Sha256};
use suyori_contracts::suyori::common::v1::RelationType as Wire;
use suyori_domain::media::{CanonicalRelation, RelationType, merge_metadata, numbering::Numbering};
use time::Duration;

type Policy = BTreeMap<String, Vec<String>>;

pub(super) fn config_key(state: &CoreState) -> Result<String, String> {
    let providers: Vec<_> = ["metadata", "mapping"]
        .into_iter()
        .flat_map(|kind| state.plugins.by_category(kind))
        .map(|entry| entry.config.id.clone())
        .collect();
    let bytes = serde_json::to_vec(&(&state.effective_config.config.metadata, providers))
        .map_err(|_| "cannot fingerprint metadata settings")?;
    Ok(format!("{:x}", Sha256::digest(&bytes)))
}

pub(in crate::api::sync_runtime) fn source(
    domain: MediaDomain,
    pid: &str,
    meta: &ProtoMediaMetadata,
    native_id: ProviderId,
) -> Source {
    let claims = meta
        .relations
        .iter()
        .filter_map(|relation| {
            let target = relation
                .target_external_id
                .as_option()
                .filter(|id| in_domain(id, domain))?;
            let kind = match relation.relation_type.as_known()? {
                Wire::RELATION_TYPE_PREQUEL => RelationType::Prequel,
                Wire::RELATION_TYPE_SEQUEL => RelationType::Sequel,
                Wire::RELATION_TYPE_SIDE_STORY => RelationType::SideStory,
                Wire::RELATION_TYPE_SPIN_OFF => RelationType::SpinOff,
                Wire::RELATION_TYPE_ADAPTATION => RelationType::Adaptation,
                Wire::RELATION_TYPE_PARENT => RelationType::Parent,
                Wire::RELATION_TYPE_SUMMARY => RelationType::Summary,
                Wire::RELATION_TYPE_ALTERNATIVE => RelationType::Alternative,
                Wire::RELATION_TYPE_COLLECTION => RelationType::Collection,
                _ => return None,
            };
            Some(Claim {
                kind,
                target: provider_id(target),
            })
        })
        .collect();
    Source {
        native_id,
        metadata: metadata_contribution(domain, meta, pid),
        claims,
        fetched_at: OffsetDateTime::now_utc(),
    }
}

fn rank(policy: &Policy, field: &str, pid: &str) -> usize {
    policy
        .get(field)
        .and_then(|p| p.iter().position(|x| x == pid))
        .unwrap_or(usize::MAX)
}

fn numbering(
    state: &CoreState,
    item: &PendingIngest,
    domain: MediaDomain,
    policy: &Policy,
) -> Numbering {
    if domain == MediaDomain::Movie {
        return Numbering::default();
    }
    let old = item.previous.as_ref().map(|p| &p.numbering);
    let mut rules = item.rules.clone();
    if item.incomplete
        && let Some(existing) = old
    {
        rules.extend(existing.rules.iter().cloned());
    }
    rules.sort();
    rules.dedup();
    let mut keys: Vec<_> = item.all_ext_ids.iter().map(provider_id).collect();
    keys.extend(item.sources.values().map(|s| s.native_id.clone()));
    keys.sort();
    keys.dedup();
    // Drive the canonical numbering anchor exclusively from declarative domain
    // precedence (`numbering`, falling back to `episodes`, `titles`, then
    // deterministic enabled metadata plugin order) and each plugin's declared
    // `native_id_provider`. A temporary outage never alters an established anchor.
    let enabled_plugins: Vec<String> = state
        .plugins
        .by_category("metadata")
        .into_iter()
        .map(|entry| entry.config.id.clone())
        .collect();
    let configured = ["numbering", "episodes", "titles"]
        .into_iter()
        .flat_map(|field| policy.get(field).into_iter().flatten().map(String::as_str))
        .chain(enabled_plugins.iter().map(String::as_str))
        .find_map(|pid| {
            let namespace = item
                .plugin_native_providers
                .get(pid)
                .map(String::as_str)
                .or_else(|| item.sources.get(pid).map(|s| s.native_id.provider.as_str()))?;
            keys.iter()
                .find(|key| key.provider.eq_ignore_ascii_case(namespace))
                .cloned()
        });
    let anchor = old
        .and_then(|r| r.anchor.clone())
        .or(configured)
        .or_else(|| keys.into_iter().next());
    Numbering { anchor, rules }
}

fn use_cached_observations(state: &CoreState, item: &mut PendingIngest, now: OffsetDateTime) {
    let Some(old) = &item.previous else {
        return;
    };
    let config = &state.effective_config.config.metadata;
    let window = config
        .cache_ttl_seconds
        .saturating_add(config.stale_while_revalidate_seconds);
    let lifetime = Duration::seconds(window.min(i32::MAX as u64) as i64);
    let enabled = state.plugins.by_category("metadata");
    for cached in &old.sources {
        let pid = &cached.metadata.plugin_id;
        if now - cached.fetched_at <= lifetime && enabled.iter().any(|p| &p.config.id == pid) {
            item.sources
                .entry(pid.clone())
                .or_insert_with(|| cached.clone());
        }
    }
}

async fn combine(
    state: &CoreState,
    id: Uuid,
    domain: MediaDomain,
    item: &PendingIngest,
    numbering: &Numbering,
    policy: &Policy,
    now: OffsetDateTime,
) -> Result<CanonicalMedia, String> {
    let mut contributions = Vec::new();
    for source in item.sources.values() {
        let mut metadata = source.metadata.clone();
        metadata.external_ids.retain(|e| {
            !item
                .blocked
                .contains(&ProviderId::new(&e.provider, &e.value))
        });
        if domain == MediaDomain::Anime
            && let Some(number) = metadata.next_airing_episode
        {
            metadata.next_airing_episode = numbering
                .to_canonical(
                    &source.native_id,
                    suyori_domain::media::numbering::Coordinate {
                        season: None,
                        number,
                    },
                )
                .map(|c| c.number);
            if metadata.next_airing_episode.is_none() {
                metadata.next_airing_at = None;
            }
        }
        if domain == MediaDomain::Anime
            && let Some(total) = metadata.total_episodes
            && total <= MAX_SYNTHESIZED_EPISODES
            && numbering.anchor.as_ref() != Some(&source.native_id)
            && !numbering.rules.is_empty()
        {
            // Discard episodes outside this entry's declared slice.
            metadata.total_episodes = (1..=total).rev().find_map(|number| {
                numbering
                    .to_canonical(
                        &source.native_id,
                        suyori_domain::media::numbering::Coordinate {
                            season: None,
                            number,
                        },
                    )
                    .map(|c| c.number)
            });
        }
        for claim in &source.claims {
            if let Some(target_id) = state
                .store
                .find_media_by_external_id(&claim.target.provider, domain, &claim.target.value)
                .await?
                && target_id != id
            {
                metadata.relations.push(CanonicalRelation {
                    target_id,
                    relation_type: claim.kind,
                    source_plugin_id: metadata.plugin_id.clone(),
                });
            }
        }
        contributions.push(metadata);
    }
    let root = item.current.as_ref().and_then(|m| m.franchise_root_id);
    merge_metadata(id, domain, &contributions, policy, root, now)
        .map_err(|_| "invalid metadata contributions".into())
}

pub(super) async fn commit(
    state: &CoreState,
    domain: MediaDomain,
    mut item: PendingIngest,
    discovery: bool,
    config_key: &str,
) -> Result<Uuid, String> {
    let now = OffsetDateTime::now_utc();
    let cfg = &state.effective_config.config.metadata;
    let policy = cfg
        .domain_precedence
        .get(domain.as_str())
        .cloned()
        .unwrap_or_default();
    let id = item
        .current
        .as_ref()
        .map(|m| m.canonical_id)
        .unwrap_or_else(Uuid::now_v7);
    if item.incomplete {
        use_cached_observations(state, &mut item, now);
    }
    let good = item
        .current
        .as_ref()
        .filter(|m| !is_placeholder_media(m, &item.primary_ext.provider, &item.primary_ext.value));
    if item.sources.is_empty()
        && good.is_none()
        && let Some((pid, hit)) = &item.hit
    {
        item.sources.insert(
            pid.clone(),
            source(domain, pid, hit, provider_id(&item.primary_ext)),
        );
        item.incomplete = true;
    }
    let numbering = numbering(state, &item, domain, &policy);
    let mut media = if !item.sources.is_empty() {
        combine(state, id, domain, &item, &numbering, &policy, now).await?
    } else if let Some(current) = good {
        // An unavailable origin must never replace a detail record with a search abbreviation.
        if let Some(old) = &item.previous {
            item.sources = old
                .sources
                .iter()
                .map(|s| (s.metadata.plugin_id.clone(), s.clone()))
                .collect();
        }
        item.incomplete = true;
        current.clone()
    } else if discovery {
        return Err("incomplete catalog metadata".into());
    } else {
        build_placeholder_media(id, domain, &item.primary_ext, &item.all_ext_ids)
    };
    merge_proto_external_ids(&mut media, &item.all_ext_ids, domain);
    let episodes = if !discovery
        && domain == MediaDomain::Anime
        && let Some(total @ 1..=MAX_SYNTHESIZED_EPISODES) = media.total_episodes
        && (item.current.is_none() || state.store.list_episodes(id).await?.is_empty())
    {
        synthesize_regular_episodes(id, total, media.runtime_seconds)
    } else {
        Vec::new()
    };
    let mut sources: Vec<_> = item.sources.into_values().collect();
    sources.sort_by_key(|s| rank(&policy, "relations", &s.metadata.plugin_id));
    let ttl = if item.incomplete {
        cfg.cache_ttl_seconds.min(5)
    } else {
        cfg.cache_ttl_seconds
    };
    let record = MetadataRecord {
        numbering,
        sources,
        config_key: config_key.to_owned(),
        refresh_after: now + Duration::seconds(ttl.min(i32::MAX as u64) as i64),
    };
    state
        .store
        .persist_media(media, episodes, Some(record))
        .await
}
