//! Versioned, credential-free user records. Import requires exactly these
//! shapes, including the profile and media references between streams.
use super::{Error, bad};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use suyori_domain::export::{ExportScope, Records};
use time::OffsetDateTime;
use uuid::Uuid;

#[derive(Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(super) struct Profile {
    pub profile_id: Uuid,
    pub name: String,
    pub is_default: bool,
    pub default_domain: Option<String>,
    #[serde(with = "time::serde::rfc3339")]
    pub created_at: OffsetDateTime,
    #[serde(with = "time::serde::rfc3339")]
    pub updated_at: OffsetDateTime,
}

#[derive(Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(super) struct Preferences {
    pub profile_id: Uuid,
    #[serde(deserialize_with = "string_list")]
    pub preferred_audio_languages: Vec<String>,
    #[serde(deserialize_with = "string_list")]
    pub preferred_subtitle_languages: Vec<String>,
    pub auto_skip_intro: bool,
    pub auto_skip_outro: bool,
    pub prefer_original_audio: bool,
    #[serde(
        default = "default_stream_selection_mode",
        deserialize_with = "stream_selection_mode"
    )]
    pub stream_selection_mode: String,
}

#[derive(Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(super) struct Entry {
    pub profile_id: Uuid,
    pub canonical_media_id: Uuid,
    pub status: String,
    pub progress_count: i32,
    pub rewatch_count: i32,
    pub score_normalized: Option<i32>,
    #[serde(with = "time::serde::rfc3339::option")]
    pub started_at: Option<OffsetDateTime>,
    #[serde(with = "time::serde::rfc3339::option")]
    pub completed_at: Option<OffsetDateTime>,
    #[serde(with = "time::serde::rfc3339::option")]
    pub last_watched_at: Option<OffsetDateTime>,
    pub notes: String,
    pub is_private: bool,
    #[serde(with = "time::serde::rfc3339")]
    pub updated_at: OffsetDateTime,
}

#[derive(Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(super) struct Lists {
    pub profile_id: Uuid,
    pub canonical_media_id: Uuid,
    #[serde(deserialize_with = "string_list")]
    pub custom_lists: Vec<String>,
}

#[derive(Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(super) struct Watch {
    pub profile_id: Uuid,
    pub canonical_media_id: Uuid,
    pub canonical_episode_id: Uuid,
    pub completed: bool,
    #[serde(with = "time::serde::rfc3339")]
    pub watched_at: OffsetDateTime,
}

#[derive(Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(super) struct Progress {
    pub profile_id: Uuid,
    pub canonical_media_id: Uuid,
    pub canonical_episode_id: Option<Uuid>,
    pub position_seconds: f64,
    pub duration_seconds: f64,
    #[serde(with = "time::serde::rfc3339")]
    pub recorded_at: OffsetDateTime,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Media {
    pub canonical_media_id: Uuid,
    pub domain: String,
    pub primary_title: String,
    pub anime_format: Option<String>,
    pub release_year: Option<i32>,
    pub total_episodes: Option<i32>,
    pub runtime_seconds: Option<i32>,
    pub external_ids: Vec<External>,
    pub episodes: Vec<Episode>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct External {
    pub provider: String,
    pub value: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Episode {
    pub canonical_episode_id: Uuid,
    pub kind: String,
    pub season_number: Option<i32>,
    pub episode_number: i32,
    pub absolute_number: Option<i32>,
    pub runtime_seconds: Option<i32>,
}

#[derive(Default)]
pub(super) struct Data {
    pub profiles: Vec<Profile>,
    pub preferences: Vec<Preferences>,
    pub media: Vec<Media>,
    pub entries: Vec<Entry>,
    pub lists: Vec<Lists>,
    pub watched: Vec<Watch>,
    pub progress: Vec<Progress>,
}

fn domain(raw: &str) -> bool {
    matches!(raw, "anime" | "show" | "movie")
}
fn valid_text(raw: &str) -> bool {
    !raw.trim().is_empty() && !raw.contains('\0')
}
fn valid_time(t: OffsetDateTime) -> bool {
    t.nanosecond().is_multiple_of(1000) && t.year() > 0
}
fn default_stream_selection_mode() -> String {
    "auto_best".to_owned()
}
fn stream_selection_mode<'de, D: serde::Deserializer<'de>>(de: D) -> Result<String, D::Error> {
    let raw = Option::<String>::deserialize(de)?;
    match raw.as_deref() {
        None | Some("auto_best") => Ok("auto_best".to_owned()),
        Some("always_choose") => Ok("always_choose".to_owned()),
        Some(_) => Err(serde::de::Error::custom("invalid stream_selection_mode")),
    }
}
fn string_list<'de, D: serde::Deserializer<'de>>(de: D) -> Result<Vec<String>, D::Error> {
    // Enforce per-row limits while decoding, before accumulating whole streams.
    let values = Vec::<String>::deserialize(de)?;
    if values.len() > 1024 || values.iter().any(|s| s.contains('\0')) {
        return Err(serde::de::Error::custom("invalid portable list"));
    }
    Ok(values)
}

impl Data {
    pub fn read(rows: &Records) -> Result<Self, Error> {
        let out = Self {
            profiles: rows.rows("profiles").map_err(|_| bad())?,
            media: rows.rows("canonical_media_refs").map_err(|_| bad())?,
            preferences: rows.rows("playback_preferences").map_err(|_| bad())?,
            entries: rows.rows("library_entries").map_err(|_| bad())?,
            lists: rows.rows("custom_lists").map_err(|_| bad())?,
            watched: rows.rows("watched_episodes").map_err(|_| bad())?,
            progress: rows.rows("playback_progress").map_err(|_| bad())?,
        };
        Ok(out)
    }

    pub fn validate(&self, scope: ExportScope) -> Result<(), Error> {
        let mut profiles = BTreeSet::new();
        let defaults = self.profiles.iter().filter(|p| p.is_default).count();
        if scope == ExportScope::Instance
            || (scope == ExportScope::Profile && self.profiles.len() != 1)
            || (scope == ExportScope::User && !self.profiles.is_empty() && defaults != 1)
        {
            return Err(bad());
        }
        for p in &self.profiles {
            if !profiles.insert(p.profile_id)
                || p.profile_id.is_nil()
                || !valid_text(&p.name)
                || p.default_domain.as_deref().is_some_and(|d| !domain(d))
                || !valid_time(p.created_at)
                || !valid_time(p.updated_at)
            {
                return Err(bad());
            }
        }
        let mut missing = profiles.clone();
        for p in &self.preferences {
            if !missing.remove(&p.profile_id) {
                return Err(bad());
            }
        }
        if !missing.is_empty() {
            return Err(bad());
        }

        let mut referenced = BTreeSet::new();
        let mut lists = BTreeSet::new();
        for e in &self.entries {
            if !profiles.contains(&e.profile_id)
                || !lists.insert((e.profile_id, e.canonical_media_id))
                || !matches!(
                    e.status.as_str(),
                    "watching"
                        | "rewatching"
                        | "paused"
                        | "completed"
                        | "plan_to_watch"
                        | "dropped"
                )
                || e.progress_count < 0
                || e.rewatch_count < 0
                || e.score_normalized.is_some_and(|s| !(0..=100).contains(&s))
                || e.notes.contains('\0')
                || ![
                    Some(e.updated_at),
                    e.started_at,
                    e.completed_at,
                    e.last_watched_at,
                ]
                .into_iter()
                .flatten()
                .all(valid_time)
            {
                return Err(bad());
            }
            referenced.insert(e.canonical_media_id);
        }
        for l in &self.lists {
            if !lists.remove(&(l.profile_id, l.canonical_media_id)) {
                return Err(bad());
            }
        }
        if !lists.is_empty() {
            return Err(bad());
        }

        let mut positions = BTreeMap::new();
        let mut episodes = BTreeSet::new();
        for w in &self.watched {
            if !profiles.contains(&w.profile_id)
                || positions
                    .insert(
                        (w.profile_id, w.canonical_episode_id),
                        (w.canonical_media_id, w.watched_at),
                    )
                    .is_some()
            {
                return Err(bad());
            }
            referenced.insert(w.canonical_media_id);
            episodes.insert((w.canonical_media_id, w.canonical_episode_id));
        }
        let mut titles = BTreeSet::new();
        for p in &self.progress {
            if !profiles.contains(&p.profile_id)
                || !valid_time(p.recorded_at)
                || !p.duration_seconds.is_finite()
                || p.duration_seconds < 0.0
                || !p.position_seconds.is_finite()
                || p.position_seconds < 0.0
            {
                return Err(bad());
            }
            if let Some(ep) = p.canonical_episode_id {
                if positions.remove(&(p.profile_id, ep))
                    != Some((p.canonical_media_id, p.recorded_at))
                {
                    return Err(bad());
                }
            } else if !titles.insert((p.profile_id, p.canonical_media_id)) {
                return Err(bad());
            }
            referenced.insert(p.canonical_media_id);
        }
        if !positions.is_empty() {
            return Err(bad());
        }

        let mut ids = BTreeSet::new();
        let mut aliases = BTreeSet::new();
        for media in &self.media {
            if !referenced.remove(&media.canonical_media_id)
                || media.canonical_media_id.is_nil()
                || !valid_text(&media.primary_title)
                || !domain(&media.domain)
                || media.anime_format.as_deref().is_some_and(|f| {
                    media.domain != "anime"
                        || !matches!(f, "tv" | "movie" | "ova" | "ona" | "special" | "music")
                })
                || [
                    media.release_year,
                    media.total_episodes,
                    media.runtime_seconds,
                ]
                .into_iter()
                .flatten()
                .any(|n| n < 0)
            {
                return Err(bad());
            }
            for alias in &media.external_ids {
                if ![&alias.provider, &alias.value]
                    .iter()
                    .all(|s| valid_text(s) && s.len() <= 512 && !s.contains("://"))
                    || !aliases.insert((&media.domain, &alias.provider, &alias.value))
                {
                    return Err(bad());
                }
            }
            let mut coords = BTreeSet::new();
            for ep in &media.episodes {
                if !episodes.remove(&(media.canonical_media_id, ep.canonical_episode_id))
                    || ep.canonical_episode_id.is_nil()
                    || !ids.insert(ep.canonical_episode_id)
                    || !coords.insert((&ep.kind, ep.season_number, ep.episode_number))
                    || !matches!(
                        ep.kind.as_str(),
                        "regular" | "special" | "credit" | "trailer" | "parody" | "other"
                    )
                    || [
                        ep.season_number,
                        Some(ep.episode_number),
                        ep.absolute_number,
                        ep.runtime_seconds,
                    ]
                    .into_iter()
                    .flatten()
                    .any(|n| n < 0)
                {
                    return Err(bad());
                }
            }
        }
        if !referenced.is_empty() || !episodes.is_empty() {
            return Err(bad());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::Preferences;
    use uuid::Uuid;

    #[test]
    fn preferences_preserve_stream_selection_mode_and_default_legacy_rows() {
        let id = Uuid::now_v7();
        let legacy = serde_json::json!({
            "profile_id": id,
            "preferred_audio_languages": ["ja"],
            "preferred_subtitle_languages": ["en"],
            "auto_skip_intro": true,
            "auto_skip_outro": false,
            "prefer_original_audio": true,
        });
        let parsed: Preferences = serde_json::from_value(legacy).unwrap();
        assert_eq!(parsed.stream_selection_mode, "auto_best");

        let explicit = serde_json::json!({
            "profile_id": id,
            "preferred_audio_languages": ["ja"],
            "preferred_subtitle_languages": ["en"],
            "auto_skip_intro": true,
            "auto_skip_outro": false,
            "prefer_original_audio": true,
            "stream_selection_mode": "always_choose",
        });
        let parsed: Preferences = serde_json::from_value(explicit).unwrap();
        assert_eq!(parsed.stream_selection_mode, "always_choose");
        let serialized = serde_json::to_value(&parsed).unwrap();
        assert_eq!(serialized["stream_selection_mode"], "always_choose");

        let invalid = serde_json::json!({
            "profile_id": id,
            "preferred_audio_languages": [],
            "preferred_subtitle_languages": [],
            "auto_skip_intro": false,
            "auto_skip_outro": false,
            "prefer_original_audio": false,
            "stream_selection_mode": "manual",
        });
        assert!(serde_json::from_value::<Preferences>(invalid).is_err());
    }
}
