//! Link only resolved targets in the same canonical domain. No other
//! profile's entry, tracker details or relation source is returned.
use std::collections::HashMap;
use suyori_contracts::connectrpc::ConnectError;
use suyori_contracts::suyori::api::v1::CanonicalMediaRelation;
use suyori_contracts::suyori::common::v1::RelationType as Wire;
use suyori_domain::{
    media::{CanonicalMedia, RelationType},
    sync::LibraryEntryState,
};

use super::media_to_proto;
use crate::state::CoreState;
use crate::store::ProfileRecord;

pub(super) async fn details(
    state: &CoreState,
    profile: &ProfileRecord,
    media: &CanonicalMedia,
) -> Result<(Option<LibraryEntryState>, Vec<CanonicalMediaRelation>), ConnectError> {
    let mut ids = vec![media.canonical_id];
    ids.extend(media.relations.iter().map(|r| r.target_id));
    ids.sort_unstable();
    ids.dedup();
    let mut rows: HashMap<_, _> = state
        .store
        .display_media(profile, &ids)
        .await
        .map_err(|_| ConnectError::internal("cannot read media detail"))?
        .into_iter()
        .map(|(m, entry)| (m.canonical_id, (m, entry)))
        .collect();
    let (_, entry) = rows
        .remove(&media.canonical_id)
        .ok_or_else(|| ConnectError::not_found("media no longer available"))?;
    let mut links = Vec::new();
    for edge in &media.relations {
        let Some((target, _)) = rows.get(&edge.target_id) else {
            continue;
        };
        if target.domain != media.domain {
            continue;
        }
        let wire = media_to_proto(target, profile.profile_id, None);
        links.push(CanonicalMediaRelation {
            target: wire.r#ref,
            titles: wire
                .metadata
                .into_option()
                .map(|m| m.titles)
                .unwrap_or_default(),
            relation_type: kind(edge.relation_type).into(),
            ..Default::default()
        });
    }
    links.sort_by(|a, b| a.target.canonical_id.cmp(&b.target.canonical_id));
    Ok((entry, links))
}

fn kind(k: RelationType) -> Wire {
    match k {
        RelationType::Prequel => Wire::RELATION_TYPE_PREQUEL,
        RelationType::Sequel => Wire::RELATION_TYPE_SEQUEL,
        RelationType::SideStory => Wire::RELATION_TYPE_SIDE_STORY,
        RelationType::SpinOff => Wire::RELATION_TYPE_SPIN_OFF,
        RelationType::Adaptation => Wire::RELATION_TYPE_ADAPTATION,
        RelationType::Parent => Wire::RELATION_TYPE_PARENT,
        RelationType::Summary => Wire::RELATION_TYPE_SUMMARY,
        RelationType::Alternative => Wire::RELATION_TYPE_ALTERNATIVE,
        RelationType::Collection => Wire::RELATION_TYPE_COLLECTION,
    }
}
