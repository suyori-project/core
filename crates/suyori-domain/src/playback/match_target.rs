//! Provider-agnostic episode coordinate derivation and strict candidate release matching.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::media::{
    AnimeFormat, CanonicalEpisode, CanonicalMedia, EpisodeKind, MediaDomain, RelationType,
    numbering::{EpisodeOffset, Numbering, ProviderId},
};

use super::parse::{ParsedRelease, parse_part, parse_season_number, strip_group};

/// Derived provider-agnostic episode coordinates used for discovery and release matching.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EpisodeCoordinates {
    /// Expected season number (`Some(0)` for specials when applicable).
    pub season_number: Option<u32>,
    /// Canonical one-based episode number within the entry or season.
    pub episode_number: Option<u32>,
    /// Shifted episode number within the same expected season (e.g. split-cour Part 2 -> ep + 12).
    pub shifted_episode: Option<u32>,
    /// Continuous absolute episode number across the series when supported by numbering rules or S1.
    pub absolute_number: Option<u32>,
    /// Explicit part or cour number parsed from media titles (e.g. `Part 2`, `Cour 2`).
    pub part: Option<u32>,
}

/// Provider-agnostic target facts derived from canonical media, episode, and numbering rules.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MatchTarget {
    /// Media domain.
    pub domain: Option<MediaDomain>,
    /// Anime format when `domain == Some(MediaDomain::Anime)`.
    pub anime_format: Option<AnimeFormat>,
    /// True when the requested episode is a special or season 0.
    pub is_special: bool,
    /// Expected season number (mirrors `coordinates.season_number`).
    pub expected_season: Option<u32>,
    /// Canonical episode number (mirrors `coordinates.episode_number`).
    pub episode_number: Option<u32>,
    /// Shifted same-season episode number (mirrors `coordinates.shifted_episode`).
    pub shifted_episode: Option<u32>,
    /// Accurate continuous absolute episode number (mirrors `coordinates.absolute_number`).
    pub absolute_number: Option<u32>,
    /// Explicit part or cour number (mirrors `coordinates.part`).
    pub part: Option<u32>,
    /// Deduplicated media titles (primary title plus localized titles).
    pub titles: Vec<String>,
    /// Full derived episode coordinate bundle.
    pub coordinates: EpisodeCoordinates,
}

fn collect_titles(media: &CanonicalMedia) -> Vec<String> {
    let mut titles = Vec::new();
    let mut push_unique = |raw: &str| {
        let trimmed = raw.trim();
        if !trimmed.is_empty()
            && !titles
                .iter()
                .any(|t: &String| t.eq_ignore_ascii_case(trimmed))
        {
            titles.push(trimmed.to_owned());
        }
    };
    push_unique(&media.primary_title);
    for localized in &media.titles {
        push_unique(&localized.value);
    }
    titles
}

fn matching_forward_rules<'a>(
    media: &CanonicalMedia,
    numbering: &'a Numbering,
    ep_num: u32,
) -> Vec<&'a EpisodeOffset> {
    if numbering.rules.is_empty() || ep_num == 0 {
        return Vec::new();
    }
    let media_ids: BTreeSet<ProviderId> = if numbering.anchor.is_none() {
        media
            .external_ids
            .iter()
            .filter(|e| e.domain == media.domain && !e.provider.is_empty() && !e.value.is_empty())
            .map(|e| ProviderId::new(&e.provider, &e.value))
            .collect()
    } else {
        BTreeSet::new()
    };

    numbering
        .rules
        .iter()
        .filter(|rule| {
            rule.valid()
                && rule.contains(ep_num)
                && match &numbering.anchor {
                    Some(anchor) => rule.source == *anchor,
                    None => media_ids.contains(&rule.source),
                }
        })
        .collect()
}

fn add_positive_offset(ep_num: u32, offset: i32) -> Option<u32> {
    if offset <= 0 {
        return None;
    }
    let shifted = i64::from(ep_num).checked_add(i64::from(offset))?;
    u32::try_from(shifted)
        .ok()
        .filter(|&v| v > 0 && v <= i32::MAX as u32)
}

fn consensus_positive_season_offset(rules: &[&EpisodeOffset]) -> Option<(u32, i32)> {
    // Group positive-offset season-bearing rules by target_season.
    let mut by_season: BTreeMap<u32, Vec<i32>> = BTreeMap::new();
    for rule in rules {
        if let Some(season) = rule.target_season.filter(|&s| s > 0)
            && rule.offset > 0
        {
            by_season.entry(season).or_default().push(rule.offset);
        }
    }
    if by_season.is_empty() {
        return None;
    }
    // Prefer the most frequent target_season; break ties toward higher season numbers
    // so a seasonal split-cour rule (e.g. S2 + 12) beats a continuous S1 rule (e.g. S1 + 35).
    let (&best_season, offsets) = by_season
        .iter()
        .max_by_key(|&(&season, list)| (list.len(), season))?;

    // Within that season, pick the most frequent offset (tie-break smallest positive offset).
    let mut offset_counts: BTreeMap<i32, usize> = BTreeMap::new();
    for &off in offsets {
        *offset_counts.entry(off).or_default() += 1;
    }
    let best_offset = offset_counts
        .into_iter()
        .max_by(|&(off_a, cnt_a), &(off_b, cnt_b)| {
            cnt_a.cmp(&cnt_b).then_with(|| off_b.cmp(&off_a))
        })
        .map(|(off, _)| off)?;
    Some((best_season, best_offset))
}

fn continuous_s1_absolute(rules: &[&EpisodeOffset], ep_num: u32) -> Option<u32> {
    let mut counts: BTreeMap<u32, usize> = BTreeMap::new();
    for rule in rules {
        if rule.target_season == Some(1)
            && rule.offset > 0
            && let Some(abs) = add_positive_offset(ep_num, rule.offset)
        {
            *counts.entry(abs).or_default() += 1;
        }
    }
    counts
        .into_iter()
        .max_by(|&(abs_a, cnt_a), &(abs_b, cnt_b)| {
            cnt_a.cmp(&cnt_b).then_with(|| abs_a.cmp(&abs_b))
        })
        .map(|(abs, _)| abs)
}

fn fallback_anime_season(media: &CanonicalMedia, titles: &[String]) -> Option<u32> {
    if media.domain != MediaDomain::Anime || media.anime_format == Some(AnimeFormat::Movie) {
        return None;
    }
    for title in titles {
        if let Some(season) = parse_season_number(title) {
            return Some(season);
        }
    }
    let has_prequel = media
        .relations
        .iter()
        .any(|r| r.relation_type == RelationType::Prequel);
    if media.anime_format == Some(AnimeFormat::Tv) && !has_prequel {
        Some(1)
    } else {
        None
    }
}

/// Derive provider-agnostic playback season, episode, shifted episode, and absolute coordinates
/// from canonical media, optional episode, and persisted [`Numbering`] rules.
pub fn derive_playback_coordinates(
    media: &CanonicalMedia,
    episode: Option<&CanonicalEpisode>,
    numbering: &Numbering,
) -> MatchTarget {
    let titles = collect_titles(media);
    let part = titles.iter().find_map(|title| parse_part(title));

    let Some(ep) = episode.filter(|e| e.canonical_media_id == media.canonical_id) else {
        let is_special = matches!(
            media.anime_format,
            Some(AnimeFormat::Ova | AnimeFormat::Special)
        );
        let expected_season = if media.domain == MediaDomain::Movie
            || media.anime_format == Some(AnimeFormat::Movie)
            || is_special
        {
            None
        } else {
            let probe_rules = matching_forward_rules(media, numbering, 1);
            let zero_offset_season = probe_rules
                .iter()
                .filter(|r| r.offset == 0)
                .filter_map(|r| r.target_season.filter(|&s| s > 0))
                .max();
            zero_offset_season
                .or_else(|| consensus_positive_season_offset(&probe_rules).map(|(s, _)| s))
                .or_else(|| fallback_anime_season(media, &titles))
        };
        let coordinates = EpisodeCoordinates {
            season_number: expected_season,
            episode_number: None,
            shifted_episode: None,
            absolute_number: None,
            part,
        };
        return MatchTarget {
            domain: Some(media.domain),
            anime_format: media.anime_format,
            is_special,
            expected_season,
            episode_number: None,
            shifted_episode: None,
            absolute_number: None,
            part,
            titles,
            coordinates,
        };
    };

    let ep_num = ep.episode_number;
    if ep.kind != EpisodeKind::Regular || ep.season_number == Some(0) {
        let season_number = if ep.kind == EpisodeKind::Special {
            ep.season_number.or(Some(0))
        } else {
            ep.season_number
        };
        let coordinates = EpisodeCoordinates {
            season_number,
            episode_number: Some(ep_num),
            shifted_episode: None,
            absolute_number: None,
            part,
        };
        return MatchTarget {
            domain: Some(media.domain),
            anime_format: media.anime_format,
            is_special: true,
            expected_season: season_number,
            episode_number: Some(ep_num),
            shifted_episode: None,
            absolute_number: None,
            part,
            titles,
            coordinates,
        };
    }

    let rules = matching_forward_rules(media, numbering, ep_num);
    let zero_offset_season = rules
        .iter()
        .filter(|r| r.offset == 0)
        .filter_map(|r| r.target_season.filter(|&s| s > 0))
        .max();

    let mut shifted_episode = None;
    let expected_season = if let Some(explicit_s) = ep.season_number.filter(|&s| s > 0) {
        // Respect an explicit season already stored on the episode. If numbering only supplies
        // positive-offset rules for this exact season, still capture the shifted episode.
        let has_zero_for_season = rules
            .iter()
            .any(|r| r.target_season == Some(explicit_s) && r.offset == 0);
        if !has_zero_for_season {
            let matching_pos: Vec<&EpisodeOffset> = rules
                .iter()
                .copied()
                .filter(|r| r.target_season == Some(explicit_s) && r.offset > 0)
                .collect();
            if let Some((_, off)) = consensus_positive_season_offset(&matching_pos) {
                shifted_episode = add_positive_offset(ep_num, off);
            }
        }
        Some(explicit_s)
    } else if let Some(season) = zero_offset_season {
        Some(season)
    } else if let Some((season, off)) = consensus_positive_season_offset(&rules) {
        shifted_episode = add_positive_offset(ep_num, off);
        Some(season)
    } else {
        fallback_anime_season(media, &titles)
    };

    // Derive continuous absolute_number accurately:
    // 1. Prefer an explicit continuous S1 positive-offset numbering rule (e.g. S2 + 11, S3 + 24,
    //    or S1 split-cour + 12).
    // 2. For Season 1 anime without a shift, absolute_number == ep_num.
    // 3. For Season 2+ without a continuous S1 rule, NEVER claim absolute_number == ep_num
    //    (only preserve a stored absolute_number strictly greater than ep_num).
    let absolute_number = if let Some(abs) = continuous_s1_absolute(&rules, ep_num) {
        Some(abs)
    } else if expected_season == Some(1) {
        if let Some(shifted) = shifted_episode {
            Some(shifted)
        } else if media.domain == MediaDomain::Anime {
            ep.absolute_number.filter(|&a| a > 0).or(Some(ep_num))
        } else {
            ep.absolute_number.filter(|&a| a > 0)
        }
    } else if expected_season.is_some_and(|s| s > 1) {
        let min_valid = shifted_episode.unwrap_or(ep_num);
        ep.absolute_number.filter(|&a| a > min_valid)
    } else {
        let has_prequel = media
            .relations
            .iter()
            .any(|r| r.relation_type == RelationType::Prequel);
        if has_prequel {
            ep.absolute_number.filter(|&a| a > ep_num)
        } else {
            ep.absolute_number.filter(|&a| a > 0)
        }
    };

    let coordinates = EpisodeCoordinates {
        season_number: expected_season,
        episode_number: Some(ep_num),
        shifted_episode,
        absolute_number,
        part,
    };

    MatchTarget {
        domain: Some(media.domain),
        anime_format: media.anime_format,
        is_special: false,
        expected_season,
        episode_number: Some(ep_num),
        shifted_episode,
        absolute_number,
        part,
        titles,
        coordinates,
    }
}

/// Evaluate whether a parsed release candidate matches the target media and episode coordinates.
///
/// Returns `Ok(())` when the candidate passes all guardrails, or `Err(reason)` with a concise,
/// trace-safe diagnostic reason when it must be rejected before availability/intelligence RPCs.
pub fn evaluate_release_match(
    target: &MatchTarget,
    release_title: &str,
    parsed: &ParsedRelease,
    id_scoped_indexer: bool,
) -> Result<(), String> {
    // 1. Auxiliary reject (NCOP/NCED/OST/Trailer/Preview/PV/CM/BDMenu/Creditless/Sample/Teaser).
    if parsed.is_auxiliary {
        return Err("auxiliary or non-episode media excluded".into());
    }

    // 2. Special/Regular mismatch.
    let target_is_ova_or_special = matches!(
        target.anime_format,
        Some(AnimeFormat::Ova | AnimeFormat::Special)
    );
    if !target.is_special
        && !target_is_ova_or_special
        && !parsed.multi_season
        && (parsed.explicit_special || parsed.season == Some(0))
    {
        return Err("special/OVA release rejected for regular episode".into());
    }
    if target.is_special
        && parsed.season.is_some_and(|s| s > 0)
        && !parsed.multi_season
        && !parsed.explicit_special
    {
        return Err("regular season release rejected for special episode".into());
    }

    // 3. Season mismatch (when expected_season > 0).
    let mut continuous_s1_matched = false;
    if let Some(exp_s) = target.expected_season.filter(|&s| s > 0) {
        if parsed.multi_season {
            if let (Some(s_lo), Some(s_hi)) = (parsed.season, parsed.season_end)
                && (exp_s < s_lo || exp_s > s_hi)
            {
                return Err(format!(
                    "multi-season pack S{s_lo:02}-S{s_hi:02} excludes expected season {exp_s}"
                ));
            }
        } else if let Some(cand_s) = parsed.season {
            if cand_s != exp_s {
                let s1_abs_ok = cand_s == 1
                    && target.absolute_number.is_some_and(|abs| {
                        parsed.episode == Some(abs)
                            || parsed
                                .episode_range
                                .is_some_and(|(lo, hi)| abs >= lo && abs <= hi)
                    });
                let subtitle_ok =
                    id_scoped_indexer && matches_sequel_subtitle(target, release_title);
                if s1_abs_ok {
                    continuous_s1_matched = true;
                } else if !subtitle_ok {
                    return Err(format!(
                        "release targets season {cand_s}, expected season {exp_s}"
                    ));
                }
            }
        } else if exp_s > 1 && !id_scoped_indexer {
            let abs_ok = target.absolute_number.is_some_and(|abs| {
                abs != target.episode_number.unwrap_or(0)
                    && (parsed.episode == Some(abs)
                        || parsed
                            .episode_range
                            .is_some_and(|(lo, hi)| abs >= lo && abs <= hi))
            });
            let subtitle_ok = matches_sequel_subtitle(target, release_title);
            if !abs_ok && !subtitle_ok {
                return Err(format!("unscoped release omits season {exp_s} indicator"));
            }
        }
    }

    // 4. Part/Cour mismatch.
    if let (Some(exp_p), Some(cand_p)) = (target.part, parsed.part)
        && cand_p != exp_p
        && !parsed.multi_season
    {
        return Err(format!(
            "release targets part {cand_p}, expected part {exp_p}"
        ));
    }

    // 5. Single-episode and episode-range mismatch.
    if let Some(ep_num) = target.episode_number {
        let mut valid_eps = Vec::new();
        let mut push_ep = |n: u32| {
            if !valid_eps.contains(&n) {
                valid_eps.push(n);
            }
        };
        if continuous_s1_matched {
            if let Some(abs) = target.absolute_number {
                push_ep(abs);
            }
        } else if let Some(shifted) = target.shifted_episode {
            let part_aligned =
                (target.part.is_some() && parsed.part == target.part) || id_scoped_indexer;
            if part_aligned {
                push_ep(ep_num);
            }
            push_ep(shifted);
            if let Some(abs) = target.absolute_number {
                push_ep(abs);
            }
        } else if let Some(exp_s) = target.expected_season.filter(|&s| s > 1)
            && parsed.season == Some(exp_s)
        {
            // Explicit season S02+ release uses season-local episode numbering (not continuous abs).
            push_ep(ep_num);
        } else {
            push_ep(ep_num);
            if let Some(abs) = target.absolute_number {
                push_ep(abs);
            }
        }

        if parsed.is_season_pack == Some(false)
            && let Some(cand_ep) = parsed.episode
            && !valid_eps.contains(&cand_ep)
        {
            let expected_list: Vec<String> = valid_eps.iter().map(u32::to_string).collect();
            return Err(format!(
                "release targets episode {cand_ep}, expected {}",
                expected_list.join(" or ")
            ));
        }
        if !parsed.multi_season
            && let Some((lo, hi)) = parsed.episode_range
            && !valid_eps.iter().any(|&e| e >= lo && e <= hi)
        {
            return Err(format!("release range {lo}-{hi} excludes expected episode"));
        }
    }

    // 6. Title relevance check (only for unscoped indexers when target titles are known).
    if !id_scoped_indexer
        && !target.titles.is_empty()
        && !release_matches_any_title(&target.titles, release_title)
    {
        return Err("release title does not match target media".into());
    }

    Ok(())
}

fn is_title_stopword(token: &str) -> bool {
    if matches!(
        token,
        "the"
            | "a"
            | "an"
            | "of"
            | "in"
            | "on"
            | "at"
            | "to"
            | "for"
            | "and"
            | "or"
            | "by"
            | "with"
            | "from"
            | "no"
            | "wa"
            | "ga"
            | "wo"
            | "ni"
            | "de"
            | "x"
            | "season"
            | "seasons"
            | "part"
            | "parts"
            | "pt"
            | "cour"
            | "cours"
            | "ova"
            | "oad"
            | "ona"
            | "movie"
            | "film"
            | "special"
            | "specials"
            | "tv"
            | "series"
            | "ii"
            | "iii"
            | "iv"
    ) {
        return true;
    }
    // Ordinal season tokens like "1st", "2nd", "3rd", "4th" or "s1".."s99" or pure digits.
    if token.chars().all(|c| c.is_ascii_digit()) {
        return true;
    }
    if let Some(rest) = token.strip_prefix('s')
        && !rest.is_empty()
        && rest.len() <= 2
        && rest.chars().all(|c| c.is_ascii_digit())
    {
        return true;
    }
    if let Some(prefix) = token
        .strip_suffix("st")
        .or_else(|| token.strip_suffix("nd"))
        .or_else(|| token.strip_suffix("rd"))
        .or_else(|| token.strip_suffix("th"))
        && !prefix.is_empty()
        && prefix.chars().all(|c| c.is_ascii_digit())
    {
        return true;
    }
    false
}

fn is_tech_token(token: &str) -> bool {
    matches!(
        token,
        "1080p"
            | "720p"
            | "2160p"
            | "480p"
            | "4k"
            | "uhd"
            | "hevc"
            | "avc"
            | "av1"
            | "x264"
            | "x265"
            | "h264"
            | "h265"
            | "10bit"
            | "8bit"
            | "aac"
            | "flac"
            | "opus"
            | "ac3"
            | "eac3"
            | "ddp"
            | "dts"
            | "truehd"
            | "bluray"
            | "bdrip"
            | "bdremux"
            | "remux"
            | "web"
            | "webdl"
            | "webrip"
            | "dl"
            | "hdtv"
            | "mkv"
            | "mp4"
            | "webm"
            | "avi"
            | "dual"
            | "audio"
            | "multi"
            | "sub"
            | "subs"
            | "dub"
            | "hdr"
            | "hdr10"
            | "sdr"
            | "dv"
            | "dovi"
            | "complete"
            | "batch"
    ) || token
        .strip_prefix('s')
        .and_then(|rest| rest.split_once('e'))
        .is_some_and(|(s, e)| {
            !s.is_empty()
                && !e.is_empty()
                && s.chars().all(|c| c.is_ascii_digit())
                && e.chars().all(|c| c.is_ascii_digit())
        })
        || token
            .strip_prefix('e')
            .is_some_and(|e| !e.is_empty() && e.chars().all(|c| c.is_ascii_digit()))
}

fn raw_tokens(text: &str) -> Vec<String> {
    let cleaned = text.replace(['\'', '’', 'ʼ', '`'], "");
    cleaned
        .to_lowercase()
        .split(|c: char| !c.is_alphanumeric())
        .filter(|tok| !tok.is_empty())
        .map(str::to_owned)
        .collect()
}

fn compact_alnum(text: &str) -> String {
    text.to_lowercase()
        .chars()
        .filter(|c| c.is_alphanumeric())
        .collect()
}

fn is_cjk_char(c: char) -> bool {
    matches!(
        c as u32,
        0x3040..=0x30FF // Hiragana & Katakana
        | 0x3400..=0x4DBF // CJK Extension A
        | 0x4E00..=0x9FFF // CJK Unified Ideographs
        | 0xAC00..=0xD7AF // Hangul Syllables
        | 0xF900..=0xFAFF // CJK Compatibility Ideographs
    )
}

fn strip_extension(text: &str) -> &str {
    text.rsplit_once('.')
        .filter(|(_, ext)| {
            matches!(
                ext.to_ascii_lowercase().as_str(),
                "mkv" | "mp4" | "webm" | "m4v" | "avi" | "ts"
            )
        })
        .map_or(text, |(stem, _)| stem)
}

fn normalized_release_surface(release_title: &str) -> String {
    let (_, without_group) = strip_group(release_title);
    let body = strip_extension(&without_group);
    let body_tokens = raw_tokens(body);
    let has_body_words = body_tokens
        .iter()
        .any(|tok| tok.chars().any(char::is_alphabetic) && !is_tech_token(tok));
    if has_body_words {
        body.to_owned()
    } else {
        strip_extension(release_title.trim()).to_owned()
    }
}

fn significant_tokens(text: &str) -> Vec<String> {
    let all = raw_tokens(text);
    let filtered: Vec<String> = all
        .iter()
        .filter(|tok| !is_title_stopword(tok))
        .cloned()
        .collect();
    let source = if filtered.is_empty() { all } else { filtered };
    let mut out = Vec::with_capacity(source.len());
    for tok in source {
        if !out.contains(&tok) {
            out.push(tok);
        }
    }
    out
}

fn title_variant_matches(
    variant: &str,
    release_tokens: &BTreeSet<String>,
    release_compact: &str,
) -> bool {
    // Handle CJK / non-spaced scripts via compact substring matching.
    let cjk_only: String = variant.chars().filter(|&c| is_cjk_char(c)).collect();
    if cjk_only.chars().count() >= 2 {
        let target_compact = compact_alnum(variant);
        if target_compact.chars().count() >= 2 && release_compact.contains(&target_compact) {
            return true;
        }
        if release_compact.contains(&cjk_only) {
            return true;
        }
    }

    let sig = significant_tokens(variant);
    if sig.is_empty() {
        return false;
    }

    let matched = sig
        .iter()
        .filter(|tok| release_tokens.contains(tok.as_str()))
        .count();

    if sig.len() <= 3 {
        if matched == sig.len() {
            return true;
        }
    } else if matched >= 2 && matched * 100 >= sig.len() * 65 {
        return true;
    }

    // Fallback for concatenated punctuation-stripped titles (e.g. "Steins;Gate" vs "SteinsGate").
    let target_compact: String = sig.concat();
    target_compact.chars().count() >= 6 && release_compact.contains(&target_compact)
}

fn strip_parentheticals(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut depth = 0usize;
    for ch in text.chars() {
        match ch {
            '(' | '（' => depth += 1,
            ')' | '）' => depth = depth.saturating_sub(1),
            _ if depth == 0 => out.push(ch),
            _ => {}
        }
    }
    out
}

fn is_specific_variant(text: &str) -> bool {
    let sig = significant_tokens(text);
    sig.len() >= 2 || sig.first().is_some_and(|tok| tok.chars().count() >= 5)
}

fn release_matches_any_title(target_titles: &[String], release_title: &str) -> bool {
    let surface = normalized_release_surface(release_title);
    let release_tokens: BTreeSet<String> = raw_tokens(&surface).into_iter().collect();
    let release_compact = compact_alnum(&surface);
    if release_tokens.is_empty() && release_compact.is_empty() {
        return false;
    }

    for title in target_titles {
        if title_variant_matches(title, &release_tokens, &release_compact) {
            return true;
        }
        // Many releases omit parenthetical qualifiers such as region/disambiguation tags
        // (e.g. "Show Name (US)" -> "Show Name S01E01").
        if title.contains(['(', '（']) {
            let without_parens = strip_parentheticals(title);
            if is_specific_variant(&without_parens)
                && title_variant_matches(&without_parens, &release_tokens, &release_compact)
            {
                return true;
            }
        }
        // Many releases omit the long subtitle after ":" (e.g. "Main Title: Subtitle" -> "Main Title").
        if let Some((prefix, _)) = title.split_once(':')
            && is_specific_variant(prefix)
            && title_variant_matches(prefix, &release_tokens, &release_compact)
        {
            return true;
        }
    }
    false
}

fn matches_sequel_subtitle(target: &MatchTarget, release_title: &str) -> bool {
    let surface = normalized_release_surface(release_title);
    let release_tokens: BTreeSet<String> = raw_tokens(&surface).into_iter().collect();
    let release_compact = compact_alnum(&surface);

    for title in &target.titles {
        // 1. Check distinctive subtitle after ":", "：", " - ", " – ", " — ", " / ", "〜", or "~".
        for sep in [":", "：", " - ", " – ", " — ", " / ", "〜", "~"] {
            if let Some((_, subtitle)) = title.split_once(sep) {
                let sub_tokens: Vec<String> = raw_tokens(subtitle)
                    .into_iter()
                    .filter(|tok| {
                        !is_title_stopword(tok)
                            && tok.chars().any(char::is_alphabetic)
                            && tok.chars().count() >= 3
                    })
                    .collect();
                if sub_tokens.is_empty() {
                    // Check CJK subtitle (e.g. "星光アイドル：第二章").
                    let cjk: String = subtitle.chars().filter(|&c| is_cjk_char(c)).collect();
                    if cjk.chars().count() >= 2 && release_compact.contains(&cjk) {
                        return true;
                    }
                    continue;
                }
                let matched = sub_tokens
                    .iter()
                    .filter(|tok| release_tokens.contains(tok.as_str()))
                    .count();
                if (sub_tokens.len() <= 2 && matched == sub_tokens.len())
                    || (sub_tokens.len() >= 3 && matched * 100 >= sub_tokens.len() * 75)
                {
                    return true;
                }
            }
        }

        // 2. Check explicit trailing sequel Roman numeral (e.g. "Hero Academy III").
        let tokens = raw_tokens(title);
        if let Some(last) = tokens.last()
            && matches!(last.as_str(), "ii" | "iii" | "iv" | "v")
            && release_tokens.contains(last.as_str())
        {
            return true;
        }
    }
    false
}
