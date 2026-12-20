//! Individual and batched imports share mapping and precedence policy.
use super::*;

/// Resolve an external ID and request detailed episodes only for an individual lookup.
pub async fn resolve_or_ingest_media(
    state: &CoreState,
    domain: MediaDomain,
    ext_id: &ExternalId,
) -> Result<Uuid, String> {
    let resolved =
        resolve_or_ingest_media_batch(state, domain, std::slice::from_ref(ext_id)).await?;
    let id = *resolved
        .get(&key(ext_id))
        .ok_or("canonical media not found")?;
    if let Some(media) = state.store.get_media(id).await? {
        let mut episodes = state.store.list_episodes(id).await?;
        crate::api::media::episodes::enrich(state, &media, &mut episodes).await;
    }
    Ok(id)
}
