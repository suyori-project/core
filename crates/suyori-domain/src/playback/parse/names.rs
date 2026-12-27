use super::ParsedRelease;

fn is_group(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value.chars().any(|c| c.is_alphabetic())
        && value
            .chars()
            .all(|c| c.is_alphanumeric() || " ._+&-'".contains(c))
        && !has!(
            value,
            r"(?i)^(?:\d{3,4}[pi]|\d{3,4}x\d{3,4}|bd|hevc|aac|jpn|eng|dual|sub(?:s|titles)?)\b"
        )
        && !has!(
            value,
            r"(?i)^(?:[0-9a-f]{8}|s\d+e?\d*|e\d+|[0-9]+[pi]|v\d+|[0-9]+bit|uhd|[248]k|hevc|av1|[hx]26[45]|aac|flac|multi|dual[ ._-]*audio|audio|web[ ._-]*dl|dl|rip|hd|hdma|ray|bluray|bd|remux|complete|batch|hdr\d*|dv|sdr|proper|repack|sub[s]?|dub(?:bed)?|subtitles?|hd[ ._-]?(?:cam|ts)|cam(?:rip)?|ts|telesync|tc|hc|hard[ ._-]?sub(?:s|bed)?|truehd|dts|opus|e?ac3|atmos|dv[ ._-]?only|p[58]|jpn|eng|hi10p?)$"
        )
}

/// Avoid interpreting WEB-DL, Blu-ray, episode numbers and checksums as groups.
pub(super) fn group(title: &str) -> (Option<String>, String) {
    let (stem, extension) = title
        .rsplit_once('.')
        .filter(|(_, ext)| {
            matches!(
                ext.to_ascii_lowercase().as_str(),
                "mkv" | "mp4" | "webm" | "m4v" | "avi" | "ts"
            )
        })
        .map_or((title, ""), |(stem, _)| (stem, &title[stem.len()..]));
    if let Some((label, rest)) = stem.strip_prefix('[').and_then(|s| s.split_once(']'))
        && is_group(label.trim())
    {
        return (Some(label.trim().into()), format!("{rest}{extension}"));
    }
    if let Some((left, right)) = stem.rsplit_once('-')
        && !left.ends_with(' ')
        && !right.contains([' ', '.'])
        && is_group(right)
        && has!(
            left,
            r"(?i)(?:\d{3,4}[pi]|[xh]\.?26[45]|av1|hevc|aac|flac|blu[ ._-]*ray|web[ ._-]*dl|webrip|hdtv|remux|s\d+e\d+|cam|telesync|hdr|dts|\bts\b)"
        )
    {
        return (Some(right.into()), format!("{left}{extension}"));
    }
    (None, title.into())
}

pub(in crate::playback) fn strip_group(title: &str) -> (Option<String>, String) {
    group(title.trim())
}

fn parse_digits(raw: &str) -> Option<u32> {
    let ascii: String = raw
        .chars()
        .map(|c| match c {
            '０'..='９' => char::from(b'0' + (c as u32 - '０' as u32) as u8),
            other => other,
        })
        .collect();
    ascii.parse().ok()
}

fn is_aspect_ratio(first: u32, second: u32) -> bool {
    matches!((first, second), (4, 3) | (16, 9) | (16, 10) | (21, 9))
}

struct SeasonMatch {
    season: Option<u32>,
    season_end: Option<u32>,
    multi_season: bool,
    end_offset: Option<usize>,
}

fn parse_season(title: &str) -> SeasonMatch {
    // 1. Explicit multi-season ranges where both bounds carry S/Season markers.
    if let Some(m) = pattern!(
        r"\bs(?:easons?[ ._-]*)?([0-9]{1,2})\s*(?:[-~–—+&]|to)\s*s(?:eason[ ._-]*)?([0-9]{1,2})\b"
    )
    .and_then(|re| re.captures(title))
        && let (Some(lo), Some(hi)) = (m[1].parse::<u32>().ok(), m[2].parse::<u32>().ok())
        && hi > lo
    {
        return SeasonMatch {
            season: Some(lo),
            season_end: Some(hi),
            multi_season: true,
            end_offset: Some(m.get(0).map_or(0, |g| g.end())),
        };
    }

    // 2. Plural "Seasons 1-2", "Seasons 1 + 2", "Season 1 + 2", "Season 1 & 2", "Season 1 to 2".
    if let Some(m) = pattern!(r"\bseasons[ ._-]*([0-9]{1,2})\s*(?:[-~–—+&]|to)\s*([0-9]{1,2})\b")
        .and_then(|re| re.captures(title))
        .or_else(|| {
            pattern!(r"\bseason[ ._-]*([0-9]{1,2})\s*(?:[+&]|to)\s*([0-9]{1,2})\b")
                .and_then(|re| re.captures(title))
        })
        && let (Some(lo), Some(hi)) = (m[1].parse::<u32>().ok(), m[2].parse::<u32>().ok())
        && hi > lo
    {
        return SeasonMatch {
            season: Some(lo),
            season_end: Some(hi),
            multi_season: true,
            end_offset: Some(m.get(0).map_or(0, |g| g.end())),
        };
    }

    // 3. Compact "S01-02", "S01~03", "Season 1-2" without spaces around the separator
    // (preserving "Season 2 - 17" as Season 2 Episode 17).
    if let Some(m) =
        pattern!(r"\bs([0-9]{1,2})[-~–—]([0-9]{1,2})\b").and_then(|re| re.captures(title))
        && let (Some(lo), Some(hi)) = (m[1].parse::<u32>().ok(), m[2].parse::<u32>().ok())
        && hi > lo
    {
        return SeasonMatch {
            season: Some(lo),
            season_end: Some(hi),
            multi_season: true,
            end_offset: Some(m.get(0).map_or(0, |g| g.end())),
        };
    }
    if let Some(m) = pattern!(r"\bseason[ ._-]*([0-9]{1,2})[-~–—]([0-9]{1,2})\b")
        .and_then(|re| re.captures(title))
        && let (Some(lo), Some(hi)) = (m[1].parse::<u32>().ok(), m[2].parse::<u32>().ok())
        && hi > lo
        && hi.saturating_sub(lo) <= 10
    {
        return SeasonMatch {
            season: Some(lo),
            season_end: Some(hi),
            multi_season: true,
            end_offset: Some(m.get(0).map_or(0, |g| g.end())),
        };
    }

    // 4. Cross-season episode range like "S01E01-S02E12".
    if let Some(m) = pattern!(r"\bs([0-9]{1,2})e[0-9]{1,3}\s*[-~–—]+\s*s([0-9]{1,2})e[0-9]{1,3}\b")
        .and_then(|re| re.captures(title))
        && let (Some(lo), Some(hi)) = (m[1].parse::<u32>().ok(), m[2].parse::<u32>().ok())
        && hi > lo
    {
        return SeasonMatch {
            season: Some(lo),
            season_end: Some(hi),
            multi_season: true,
            end_offset: Some(m.get(0).map_or(0, |g| g.end())),
        };
    }

    // 5. CJK multi-season range like "第1-2期" or "第1期-第2期".
    if let Some(m) = pattern!(
        r"第\s*([0-9０-９]{1,2})\s*[期季]?\s*[-~–—+&]\s*(?:第\s*)?([0-9０-９]{1,2})\s*[期季]"
    )
    .and_then(|re| re.captures(title))
        && let (Some(lo), Some(hi)) = (parse_digits(&m[1]), parse_digits(&m[2]))
        && hi > lo
    {
        return SeasonMatch {
            season: Some(lo),
            season_end: Some(hi),
            multi_season: true,
            end_offset: Some(m.get(0).map_or(0, |g| g.end())),
        };
    }

    // 6. Unbounded complete-series marker.
    if has!(title, r"\bcomplete[ ._-]+series\b") {
        return SeasonMatch {
            season: None,
            season_end: None,
            multi_season: true,
            end_offset: None,
        };
    }

    // 7. Single-season patterns: ordinal "2nd Season", CJK "第2期", S02 / S02E08 / Season 2,
    //    "2x08", and "Season II".
    // Check ordinal seasons before "Season N" so "2nd Season - 08" never misreads "- 08".
    if let Some(m) =
        pattern!(r"\b([0-9]{1,2})(?:st|nd|rd|th)[ ._-]+season\b").and_then(|re| re.captures(title))
        && let Ok(num) = m[1].parse::<u32>()
    {
        return SeasonMatch {
            season: Some(num),
            season_end: None,
            multi_season: false,
            end_offset: m.get(0).map(|g| g.end()),
        };
    }
    if let Some(m) = pattern!(r"第\s*([0-9０-９]{1,2})\s*[期季]").and_then(|re| re.captures(title))
        && let Some(num) = parse_digits(&m[1])
    {
        return SeasonMatch {
            season: Some(num),
            season_end: None,
            multi_season: false,
            end_offset: m.get(0).map(|g| g.end()),
        };
    }
    if let Some(m) = pattern!(r"\b(?:s([0-9]{1,3})|season(?:[ ._]*|-)([0-9]{1,3}))(?:\b|e[0-9])")
        .and_then(|re| re.captures(title))
        && let Some(g) = m.get(1).or_else(|| m.get(2))
        && let Ok(num) = g.as_str().parse::<u32>()
    {
        return SeasonMatch {
            season: Some(num),
            season_end: None,
            multi_season: false,
            end_offset: Some(g.end()),
        };
    }
    if let Some(re) = pattern!(r"(?:^|[^0-9a-z])([0-9]{1,2})x([0-9]{1,3})(?:v\d+)?\b") {
        for m in re.captures_iter(title) {
            if let (Ok(s), Ok(ep)) = (m[1].parse::<u32>(), m[2].parse::<u32>())
                && s <= 50
                && ep > 0
                && !is_aspect_ratio(s, ep)
            {
                return SeasonMatch {
                    season: Some(s),
                    season_end: None,
                    multi_season: false,
                    end_offset: m.get(0).map(|g| g.end()),
                };
            }
        }
    }
    if let Some(m) = pattern!(r"\bseason[ ._-]+(ii|iii|iv|v)\b").and_then(|re| re.captures(title)) {
        let num = match &m[1] {
            "ii" => 2,
            "iii" => 3,
            "iv" => 4,
            "v" => 5,
            _ => 0,
        };
        if num > 0 {
            return SeasonMatch {
                season: Some(num),
                season_end: None,
                multi_season: false,
                end_offset: m.get(0).map(|g| g.end()),
            };
        }
    }

    SeasonMatch {
        season: None,
        season_end: None,
        multi_season: false,
        end_offset: None,
    }
}

/// Extract an explicit single positive season number from a media title.
pub(in crate::playback) fn parse_season_number(raw: &str) -> Option<u32> {
    let lower = raw.to_ascii_lowercase().replace('_', " ");
    let found = parse_season(&lower);
    if found.multi_season {
        None
    } else {
        found.season.filter(|&s| s > 0)
    }
}

/// Extract an explicit single part/cour number (`Part 2`, `Cour 2`, `Pt 2`).
pub(in crate::playback) fn parse_part(raw: &str) -> Option<u32> {
    let lower = raw.to_ascii_lowercase().replace('_', " ");
    parse_part_lower(&lower)
}

fn parse_part_lower(title: &str) -> Option<u32> {
    // Do not assign a single part when a pack covers multiple parts (e.g. "Part 1 + 2",
    // "Parts 1-2", "Part 1-Part 2", "Cour 1 & 2").
    if has!(
        title,
        r"\b(?:(?:part|cour|pt\.?)[ ._-]*\d{1,2}\s*(?:[-~–—+&]|and|to)\s*(?:part|cour|pt\.?)[ ._-]*\d{1,2}|(?:parts|cours)[ ._-]*\d{1,2}\s*(?:[-~–—+&]|and|to)\s*\d{1,2}|(?:part|cour|pt\.?)[ ._-]*\d{1,2}\s*(?:[+&]|and|to)\s*\d{1,2})\b"
    ) {
        return None;
    }
    if let Some(m) = pattern!(r"\b(?:part|cour|pt\.?)[ ._-]*([0-9]{1,2})[-~–—]([0-9]{1,2})\b")
        .and_then(|re| re.captures(title))
        && let (Ok(lo), Ok(hi)) = (m[1].parse::<u32>(), m[2].parse::<u32>())
        && hi == lo + 1
    {
        return None;
    }
    pattern!(r"\b(?:part|cour|pt\.?)[ ._-]*([0-9]{1,2})\b")
        .and_then(|re| re.captures(title))
        .and_then(|m| m[1].parse::<u32>().ok())
        .filter(|&n| (1..=20).contains(&n))
}

pub(super) fn parse(title: &str, release: &mut ParsedRelease) {
    release.revision_tag = if has!(title, r"\brepack(?:\d+)?\b") {
        Some("repack".into())
    } else if has!(title, r"\bproper(?:\d+)?\b") {
        Some("proper".into())
    } else {
        pattern!(r"(?:^|[^a-z])(v[2-9][0-9]*)\b")
            .and_then(|re| re.captures(title))
            .map(|m| m[1].to_owned())
    };
    let quality = title.strip_suffix(".ts").unwrap_or(title);
    for (present, tag) in [
        (has!(title, r"\b(?:hd[ ._-]*)?cam(?:rip|r|hd)?\b"), "cam"),
        (
            has!(
                quality,
                r"\b(?:hd[ ._-]*)?(?:ts|telesync|tele[ ._-]+sync)\b"
            ),
            "ts",
        ),
        (has!(title, r"\b(?:telesync|tele[ ._-]+sync)\b"), "telesync"),
        (has!(title, r"\b(?:hd)?(?:tc|telecine)\b"), "telecine"),
        (
            has!(
                title,
                r"\b(?:hard[ ._-]*sub(?:s|bed)?|hc|hardsubbed|burned[ ._-]*in)\b"
            ),
            "hardsub",
        ),
        (
            has!(
                title,
                r"\b(?:dvdscr|screener|workprint|low[ ._-]*quality)\b"
            ),
            "low_quality",
        ),
        (has!(title, r"\b(?:ova|oad|ona)\b"), "special"),
    ] {
        if present {
            release.tags.push(tag.into());
        }
    }
    if release
        .tags
        .iter()
        .any(|tag| matches!(tag.as_str(), "cam" | "ts" | "telecine"))
    {
        release.tags.push("low_quality".into());
    }

    let season_match = parse_season(title);
    release.season = season_match.season;
    release.season_end = season_match.season_end;
    release.multi_season = season_match.multi_season;
    release.part = parse_part_lower(title);

    let has_pack_keyword = has!(
        title,
        r"\b(?:complete|batch|season[ ._-]*pack|box[ ._-]*set|full[ ._-]*season)\b"
    );
    if !release.multi_season {
        // Part, cour and season ordinals are not episode numbers. Remove
        // them before matching ranges so "Part 2 - 13-24" retains 13-24.
        let body = pattern!(
            r"(?:\b(?:part|pt\.?|cour|season|vol(?:ume)?)[ ._-]*\d{1,3}\b|\b\d{1,2}(?:st|nd|rd|th)[ ._-]+season\b|第\s*[0-9０-９]{1,2}\s*[期季])(?:[ .]*[-–—][ .]*)?"
        )
        .map(|re| re.replace_all(title, " "))
        .unwrap_or_else(|| title.into());
        if let Some((count, bounds)) = range(&body) {
            release.episode_count = Some(count);
            release.episode_range = Some(bounds);
        }
    }

    // Regular multi-episode packs often advertise bundled extras (e.g. "S01 (01-12) + OVA",
    // "Batch + NCOP/NCED + Specials"). Strip bonus clauses on packs so bundled extras do not
    // misclassify a regular season pack as auxiliary-only or special-only.
    let regular_pack_present =
        release.multi_season || release.episode_range.is_some() || has_pack_keyword;
    let effective_title = if regular_pack_present {
        pattern!(
            r"(?:\+|&|\b(?:with|and|incl(?:uding)?)\b)[\s._-]*(?:nc(?:op|ed)\d*|op\d*|ed\d*|ost|soundtracks?|bd[ ._-]*menus?|menus?|creditless|pvs?\d*|cm\d*|trailers?|previews?|teasers?|specials?|ovas?|oads?)(?:[\s._/+,&-]+(?:nc(?:op|ed)\d*|op\d*|ed\d*|ost|soundtracks?|bd[ ._-]*menus?|menus?|creditless|pvs?\d*|cm\d*|trailers?|previews?|teasers?|specials?|ovas?|oads?))*"
        )
        .map(|re| re.replace_all(title, " "))
        .unwrap_or_else(|| title.into())
    } else {
        title.into()
    };

    release.is_auxiliary = has!(
        &effective_title,
        r"\b(?:nc(?:op|ed)\d*|ost|soundtracks?|trailers?|previews?|pv\d*|cm\d*|bd[ ._-]*menus?|creditless|samples?|teasers?)\b"
    );
    release.explicit_special = (release.season == Some(0) && !release.multi_season)
        || (!release.multi_season
            && has!(
                &effective_title,
                r"\b(?:ova|oad|specials?|sp[ ._-]?\d{1,3})\b"
            ));

    let is_movie_title = has!(title, r"\b(?:movie|film)\b");
    if !release.multi_season && release.episode_range.is_none() {
        release.episode = parse_single_episode(
            title,
            season_match.end_offset,
            has_pack_keyword,
            is_movie_title,
            release.is_auxiliary,
        );
    }

    let collection =
        release.season.is_some() || has_pack_keyword || has!(title, r"\bcour[ ._-]*[0-9]+\b");
    if release.episode_range.is_some()
        || release.multi_season
        || (!release.is_auxiliary && release.episode.is_none() && collection)
    {
        release.is_season_pack = Some(true);
    } else if release.episode.is_some() || has!(title, r"\b(?:movie|film|ova|oad)\b") {
        release.is_season_pack = Some(false);
    }
}

fn followed_by_non_episode_unit(rest: &str, has_version_suffix: bool) -> bool {
    // Reject decimal numbers like "5.1" or "2.0" (when not a dot-separated tag like ".10bit" or ".1080p")
    // and technical units immediately attached to the number like "10bit", "10 bit", "6ch", "24fps".
    if !has_version_suffix && has!(rest, r"^\.[0-9](?:$|[^0-9a-z]|ch\b)") {
        return true;
    }
    has!(
        rest,
        r"^[ _-]*(?:bits?|ch(?:annels?)?|fps|kbps|khz|mbps|hz)\b"
    )
}

fn parse_single_episode(
    title: &str,
    season_end_offset: Option<usize>,
    has_pack_keyword: bool,
    is_movie_title: bool,
    is_auxiliary: bool,
) -> Option<u32> {
    // 1. Explicit SnnEnn (e.g. S02E08, S01.E08v2).
    if let Some(m) =
        pattern!(r"\bs[0-9]{1,3}[ ._-]*e([0-9]{1,4})(?:v\d+)?\b").and_then(|re| re.captures(title))
        && let Ok(ep) = m[1].parse::<u32>()
    {
        return Some(ep);
    }

    // 2. Explicit NxNN (e.g. 2x08, 1x02).
    if let Some(re) = pattern!(r"(?:^|[^0-9a-z])([0-9]{1,2})x([0-9]{1,3})(?:v\d+)?\b") {
        for m in re.captures_iter(title) {
            if let (Ok(s), Ok(ep)) = (m[1].parse::<u32>(), m[2].parse::<u32>())
                && s <= 50
                && ep > 0
                && !is_aspect_ratio(s, ep)
            {
                return Some(ep);
            }
        }
    }

    // 3. Explicit E08 / E.08 / Ep 08 / Episode 08.
    if let Some(re) = pattern!(r"\b(?:ep(?:isode)?[ ._-]*|e\.?)([0-9]{1,4})(v\d+)?\b") {
        for m in re.captures_iter(title) {
            let end = m.get(0).map_or(title.len(), |g| g.end());
            let has_ver = m.get(2).is_some();
            if followed_by_non_episode_unit(&title[end..], has_ver) {
                continue;
            }
            if let Ok(ep) = m[1].parse::<u32>()
                && (has_ver || !(1900..=2099).contains(&ep))
            {
                return Some(ep);
            }
        }
    }

    // 4. Dash-delimited episode number (e.g. " - 08 ", " - 08v2", "Part 2 - 17v2", "第2期 - 08").
    if let Some(re) = pattern!(
        r"(?:[ .]|\b(?:part|pt\.?|cour|season|vol(?:ume)?)[ ._-]*\d{1,3}|\b\d{1,2}(?:st|nd|rd|th)[ ._-]+season|第\s*[0-9０-９]{1,2}\s*[期季])[ .]*[-–—][ .]*([0-9]{1,4})(v\d+)?\b"
    ) {
        for m in re.captures_iter(title) {
            let end = m.get(0).map_or(title.len(), |g| g.end());
            let rest = &title[end..];
            let has_ver = m.get(2).is_some();
            if followed_by_non_episode_unit(rest, has_ver) {
                continue;
            }
            if !rest.is_empty()
                && !rest.starts_with(|c: char| c.is_whitespace() || ".[](),-".contains(c))
            {
                continue;
            }
            if let Ok(ep) = m[1].parse::<u32>()
                && (has_ver || !(1900..=2099).contains(&ep))
            {
                return Some(ep);
            }
        }
    }

    // 5. Explicit special episode number ("OVA 02", "OAD 01", "Special 03", "SP01").
    if !is_auxiliary
        && let Some(m) = pattern!(r"\b(?:ova|oad|special|sp)[ ._-]*([0-9]{1,3})(?:v\d+)?\b")
            .and_then(|re| re.captures(title))
        && let Ok(ep) = m[1].parse::<u32>()
        && ep > 0
    {
        return Some(ep);
    }

    // 6. Standalone delimited 2-3 digit episode number (e.g. "Show S02 08 [1080p]",
    //    "Show 08v2 [1080p]"), excluding resolutions, codecs, years, CRC32s and audio channels.
    if has_pack_keyword || is_movie_title || is_auxiliary {
        return None;
    }
    let slice = match season_end_offset {
        Some(offset) if offset < title.len() => &title[offset..],
        Some(_) => return None,
        None => title,
    };
    let cleaned = pattern!(
        r"\[[0-9a-f]{8}\]|\([0-9a-f]{8}\)|\b(?:19|20)[0-9]{2}\b|\b\d{3,5}[x×]\d{3,4}[pi]?\b|\b\d{3,4}[pi]\b|\b[xh][ ._-]?26[45](?:p?10)?\b|\bav[ ._-]?1\b|\bvp[ ._-]?[89]\b|\be?[ ._-]?ac[ ._-]?3\b|\bmp3\b|\bhdr\d*\b|\bp(?:rofile)?[ ._-]*\d+(?:\.\d+)?\b|\b\d+[ ._-]*bits?\b|\b[1257]\.[01](?:[ ._-]*ch)?\b|\b[1-8][ ._-]*ch(?:annels?)?\b|\b\d+[ ._-]*fps\b|\b\d+[ ._-]*k(?:bps|hz)?\b|\bbd\d+\b|\bhi10p?\b|\bmain[ ._-]?10\b|\b(?:part|pt\.?|cour|vol(?:ume)?)[ ._-]*\d{1,3}\b"
    )
    .map(|re| re.replace_all(slice, " "))
    .unwrap_or_else(|| slice.into());

    let re = pattern!(r"(?:^|[\s.\[(])([0-9]{2,3})(v\d+)?\b")?;
    for m in re.captures_iter(&cleaned) {
        let start = m.get(1).map_or(0, |g| g.start());
        let end = m.get(0).map_or(cleaned.len(), |g| g.end());
        if season_end_offset.is_none() && !cleaned[..start].chars().any(char::is_alphabetic) {
            continue;
        }
        let rest = &cleaned[end..];
        let has_ver = m.get(2).is_some();
        if followed_by_non_episode_unit(rest, has_ver) {
            continue;
        }
        if !rest.is_empty() && !rest.starts_with(|c: char| c.is_whitespace() || ".])".contains(c)) {
            continue;
        }
        let trimmed_rest = rest.trim_matches(|c: char| c.is_whitespace() || "._-".contains(c));
        let ok_trailing = trimmed_rest.is_empty()
            || trimmed_rest.starts_with(['[', '('])
            || has!(
                trimmed_rest,
                r"^(?:mkv|mp4|webm|m4v|avi|ts|bd(?:rip|remux)?|bluray|blu[ .-]?ray|web[ .-]?dl|webrip|hdtv|remux|hevc|avc|aac|flac|opus|dts|truehd|ddp|dual|multi|jpn|eng|sub|dub|sdr|dv|dovi|hlg)\b"
            );
        if !ok_trailing {
            continue;
        }
        if let Ok(ep) = m[1].parse::<u32>()
            && ep > 0
            && !matches!(ep, 240 | 264 | 265 | 360 | 480 | 576 | 720)
        {
            return Some(ep);
        }
    }
    None
}

fn range(title: &str) -> Option<(u32, (u32, u32))> {
    // A season prefix must consume its E. Otherwise S02E12 could backtrack
    // into season 0 and an invented range of episodes 2 through 12.
    let re = pattern!(
        r"(?:^|[\s.\[(])(?:s([0-9]{1,3})e|ep(?:isodes?)?[ ._-]*|e)?([0-9]{1,3})(?:v\d+)?\s*(?:[-~–—]+\s*(?:s([0-9]{1,3})e|e)?|to\s+|e)([0-9]{1,3})(?:v\d+)?\b"
    )?;
    let mut ranges = Vec::<(u32, u32)>::new();
    for m in re.captures_iter(title) {
        let first = m[2].parse::<u32>().ok()?;
        let last = m[4].parse::<u32>().ok()?;
        if m.get(3).is_some() && m.get(1).map(|s| s.as_str()) != m.get(3).map(|s| s.as_str()) {
            return None;
        }
        if first > 0 && last > first {
            ranges.push((first, last));
        }
    }
    // Multiple cours may be labelled with overlapping ranges.
    ranges.sort_unstable();
    let min_first = ranges.first()?.0;
    let mut max_last = 0;
    let mut count = 0;
    let mut through = 0;
    for (first, last) in ranges {
        max_last = max_last.max(last);
        let start = first.max(through + 1);
        if start <= last {
            count += last - start + 1;
            through = last;
        }
    }
    (count > 0).then_some((count, (min_first, max_last)))
}
