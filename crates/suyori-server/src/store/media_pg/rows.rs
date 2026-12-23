use sqlx::Row;
use suyori_domain::media::{
    AnimeFormat, Artwork, CanonicalEpisode, CanonicalMedia, CanonicalRelation, EpisodeKind,
    ExternalId, LocalizedText, MediaDomain, RelationType, ReleaseStatus,
};
use time::OffsetDateTime;
use uuid::Uuid;

pub(super) async fn load_external_ids(
    pool: &sqlx::PgPool,
    canonical_id: Uuid,
) -> Result<Vec<ExternalId>, String> {
    let rows = sqlx::query(
        "SELECT provider, domain, external_value, confidence, source_plugin_id
         FROM media_external_ids WHERE canonical_id = $1",
    )
    .bind(canonical_id)
    .fetch_all(pool)
    .await
    .map_err(|e| format!("load_external_ids failed: {e}"))?;
    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        let dom_raw: String = r.try_get("domain").map_err(|e| e.to_string())?;
        let domain = MediaDomain::parse(&dom_raw).unwrap_or(MediaDomain::Anime);
        out.push(ExternalId {
            provider: r.try_get("provider").map_err(|e| e.to_string())?,
            domain,
            value: r.try_get("external_value").map_err(|e| e.to_string())?,
            confidence: r.try_get("confidence").unwrap_or(1.0),
            source_plugin_id: r.try_get("source_plugin_id").map_err(|e| e.to_string())?,
            globally_unique_episode_id: false,
        });
    }
    Ok(out)
}

pub(super) async fn load_relations(
    pool: &sqlx::PgPool,
    canonical_id: Uuid,
) -> Result<Vec<CanonicalRelation>, String> {
    let rows = sqlx::query(
        "SELECT target_id, relation_type, source_plugin_id
         FROM media_relations WHERE source_id = $1",
    )
    .bind(canonical_id)
    .fetch_all(pool)
    .await
    .map_err(|e| format!("load_relations failed: {e}"))?;
    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        let rt_raw: String = r.try_get("relation_type").map_err(|e| e.to_string())?;
        if let Ok(relation_type) = RelationType::parse(&rt_raw) {
            out.push(CanonicalRelation {
                target_id: r.try_get("target_id").map_err(|e| e.to_string())?,
                relation_type,
                source_plugin_id: r.try_get("source_plugin_id").map_err(|e| e.to_string())?,
            });
        }
    }
    Ok(out)
}

pub(super) fn media_from_row(row: &sqlx::postgres::PgRow) -> Result<CanonicalMedia, String> {
    let dom_raw: String = row.try_get("domain").map_err(|e| e.to_string())?;
    let domain = MediaDomain::parse(&dom_raw).unwrap_or(MediaDomain::Anime);
    let fmt_raw: Option<String> = row.try_get("anime_format").unwrap_or(None);
    let anime_format = fmt_raw.as_deref().and_then(|s| match s {
        "tv" => Some(AnimeFormat::Tv),
        "movie" => Some(AnimeFormat::Movie),
        "ova" => Some(AnimeFormat::Ova),
        "ona" => Some(AnimeFormat::Ona),
        "special" => Some(AnimeFormat::Special),
        "music" => Some(AnimeFormat::Music),
        _ => None,
    });
    let rel_raw: String = row.try_get("release_status").unwrap_or_default();
    let release_status = match rel_raw.as_str() {
        "finished" => ReleaseStatus::Finished,
        "releasing" => ReleaseStatus::Releasing,
        "not_yet_released" => ReleaseStatus::NotYetReleased,
        "cancelled" => ReleaseStatus::Cancelled,
        "hiatus" => ReleaseStatus::Hiatus,
        _ => ReleaseStatus::Unknown,
    };
    let titles_val: serde_json::Value = row
        .try_get("titles_json")
        .unwrap_or_else(|_| serde_json::json!([]));
    let synopses_val: serde_json::Value = row
        .try_get("synopses_json")
        .unwrap_or_else(|_| serde_json::json!([]));
    let artwork_val: serde_json::Value = row
        .try_get("artwork_json")
        .unwrap_or_else(|_| serde_json::json!([]));
    let titles: Vec<LocalizedText> = serde_json::from_value(titles_val).unwrap_or_default();
    let synopses: Vec<LocalizedText> = serde_json::from_value(synopses_val).unwrap_or_default();
    let artwork: Vec<Artwork> = serde_json::from_value(artwork_val).unwrap_or_default();
    let release_year: Option<i32> = row.try_get("release_year").unwrap_or(None);
    let total_ep: Option<i32> = row.try_get("total_episodes").unwrap_or(None);
    let runtime: Option<i32> = row.try_get("runtime_seconds").unwrap_or(None);

    Ok(CanonicalMedia {
        canonical_id: row.try_get("canonical_id").map_err(|e| e.to_string())?,
        domain,
        anime_format,
        release_status,
        primary_title: row.try_get("primary_title").map_err(|e| e.to_string())?,
        titles,
        synopses,
        release_year: release_year.and_then(|v| u32::try_from(v).ok()),
        started_at: row.try_get("started_at").unwrap_or(None),
        ended_at: row.try_get("ended_at").unwrap_or(None),
        backdrop_url: row.try_get("backdrop_url").unwrap_or(None),
        next_airing_episode: row
            .try_get::<Option<i32>, _>("next_airing_episode")
            .unwrap_or(None)
            .and_then(|v| u32::try_from(v).ok()),
        next_airing_at: row.try_get("next_airing_at").unwrap_or(None),
        total_episodes: total_ep.and_then(|v| u32::try_from(v).ok()),
        runtime_seconds: runtime.and_then(|v| u32::try_from(v).ok()),
        genres: row.try_get("genres").unwrap_or_default(),
        tags: row.try_get("tags").unwrap_or_default(),
        studios: row.try_get("studios").unwrap_or_default(),
        community_score: row.try_get("community_score").unwrap_or(None),
        artwork,
        is_adult: row.try_get("is_adult").unwrap_or(false),
        franchise_root_id: row.try_get("franchise_root_id").unwrap_or(None),
        external_ids: Vec::new(),
        relations: Vec::new(),
        updated_at: row
            .try_get("updated_at")
            .unwrap_or_else(|_| OffsetDateTime::now_utc()),
    })
}

pub(in crate::store) fn episode_from_row(
    row: &sqlx::postgres::PgRow,
) -> Result<CanonicalEpisode, String> {
    let kind_raw: String = row.try_get("kind").unwrap_or_default();
    let kind = match kind_raw.as_str() {
        "special" => EpisodeKind::Special,
        "credit" => EpisodeKind::Credit,
        "trailer" => EpisodeKind::Trailer,
        "parody" => EpisodeKind::Parody,
        "other" => EpisodeKind::Other,
        _ => EpisodeKind::Regular,
    };
    let titles_val: serde_json::Value = row
        .try_get("titles_json")
        .unwrap_or_else(|_| serde_json::json!([]));
    let titles: Vec<LocalizedText> = serde_json::from_value(titles_val).unwrap_or_default();
    let season: Option<i32> = row.try_get("season_number").unwrap_or(None);
    let ep_num: i32 = row.try_get("episode_number").unwrap_or(1);
    let abs_num: Option<i32> = row.try_get("absolute_number").unwrap_or(None);
    let runtime: Option<i32> = row.try_get("runtime_seconds").unwrap_or(None);

    Ok(CanonicalEpisode {
        canonical_episode_id: row
            .try_get("canonical_episode_id")
            .map_err(|e| e.to_string())?,
        canonical_media_id: row
            .try_get("canonical_media_id")
            .map_err(|e| e.to_string())?,
        kind,
        season_number: season.and_then(|v| u32::try_from(v).ok()),
        episode_number: ep_num.max(0) as u32,
        absolute_number: abs_num.and_then(|v| u32::try_from(v).ok()),
        titles,
        aired_at: row.try_get("aired_at").unwrap_or(None),
        still_url: row.try_get("still_url").unwrap_or(None),
        is_filler: row.try_get("is_filler").unwrap_or(None),
        is_recap: row.try_get("is_recap").unwrap_or(None),
        external_ids: row
            .try_get::<sqlx::types::Json<Vec<ExternalId>>, _>("external_ids_json")
            .map(|ids| ids.0)
            .unwrap_or_default(),
        runtime_seconds: runtime.and_then(|v| u32::try_from(v).ok()),
    })
}
