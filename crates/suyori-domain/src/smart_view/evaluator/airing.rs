//! Airing and follow-up predicates shared by in-memory SmartView evaluation.
use super::{
    CanonicalMedia, InMemoryDataset, LibraryEntryState, OffsetDateTime, RelationType, Uuid,
    WatchStatus,
};
use crate::media::{CanonicalEpisode, EpisodeKind, ReleaseStatus};

fn regular(dataset: &InMemoryDataset, id: Uuid) -> impl Iterator<Item = &CanonicalEpisode> {
    dataset
        .episodes
        .get(&id)
        .into_iter()
        .flatten()
        .filter(move |e| e.canonical_media_id == id && e.kind == EpisodeKind::Regular)
}

pub(super) fn aired(media: &CanonicalMedia, dataset: &InMemoryDataset) -> u64 {
    let now = OffsetDateTime::now_utc();
    let (mut known, mut past, mut total) = (0, 0, 0);
    for ep in regular(dataset, media.canonical_id) {
        total += 1;
        if let Some(when) = ep.aired_at {
            known += 1;
            past += u64::from(when <= now);
        }
    }
    // A finished title can supply missing dates and even missing episode rows.
    // Explicitly scheduled future episodes never count as already released.
    if media.release_status == ReleaseStatus::Finished {
        past += total.max(u64::from(media.total_episodes.unwrap_or_default())) - known;
    }
    past
}

pub(super) fn sequel(
    media: &CanonicalMedia,
    entry: Option<&LibraryEntryState>,
    dataset: &InMemoryDataset,
    profile: Uuid,
) -> bool {
    let now = OffsetDateTime::now_utc();
    if entry.is_some_and(|e| e.status != WatchStatus::PlanToWatch)
        || matches!(
            media.release_status,
            ReleaseStatus::NotYetReleased | ReleaseStatus::Cancelled
        )
        || media.started_at.is_some_and(|start| start > now)
    {
        return false;
    }
    let dates = |id| regular(dataset, id).filter_map(|e| e.aired_at);
    if !dates(media.canonical_id).any(|t| t <= now)
        && (!matches!(
            media.release_status,
            ReleaseStatus::Releasing | ReleaseStatus::Finished
        ) || dates(media.canonical_id).any(|t| t > now))
    {
        return false;
    }
    dataset.libraries.get(&profile).is_some_and(|library| {
        library.iter().any(|(&id, entry)| {
            let Some(previous) = dataset.media.get(&id) else {
                return false;
            };
            previous.domain == media.domain
                && (entry.status == WatchStatus::Completed
                    || (entry.status == WatchStatus::Watching
                        && previous
                            .total_episodes
                            .is_some_and(|n| n > 0 && entry.progress_count >= n)
                        && !dates(id).any(|t| t > now)))
                && previous.relations.iter().any(|r| {
                    r.relation_type == RelationType::Sequel && r.target_id == media.canonical_id
                })
        })
    })
}
