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
    release.season = pattern!(r"\bs(?:eason[ ._-]*)?([0-9]{1,3})(?:\b|e[0-9])")
        .and_then(|re| re.captures(title))
        .and_then(|m| m[1].parse().ok());
    release.multi_season = has!(
        title,
        r"\b(?:s(?:easons?[ .-]*)?\d{1,3}\s*(?:[-~+&]|to)\s*s(?:eason[ .-]*)?\d{1,3}|seasons[ .-]*\d{1,3}\s*(?:[-~+&]|to)\s*\d{1,3}|s\d{1,3}[-~]\d{1,3}|complete[ .-]+series)\b"
    );
    if !release.multi_season {
        // Part, cour and season ordinals are not episode numbers. Remove
        // them before matching ranges so "Part 2 - 13-24" retains 13-24.
        let body =
            pattern!(r"\b(?:part|pt|cour|season|vol(?:ume)?)[ .-]*\d{1,3}\b(?:[ .]*[-–—][ .]*)?")
                .map(|re| re.replace_all(title, " "))
                .unwrap_or_else(|| title.into());
        release.episode_count = range(&body);
    }
    let episode = has!(
        title,
        r"\b(?:s[0-9]{1,3})?e(?:p(?:isode)?)?[ ._-]*[0-9]{1,4}(?:v\d+)?\b|\b[0-9]{1,2}x[0-9]{1,3}\b|(?:[ .]|\b(?:part|pt|cour|season|vol(?:ume)?)[ .-]*\d{1,3})[ .]*[-–—][ .]*[0-9]{1,4}(?:v\d+)?\b"
    );
    let collection = release.season.is_some()
        || has!(
            title,
            r"\b(?:complete|batch|season[ .-]*pack|box[ .-]*set|full[ .-]*season|cour[ .-]*[0-9]+)\b"
        );
    if release.episode_count.is_some() || release.multi_season || !episode && collection {
        release.is_season_pack = Some(true);
    } else if episode || has!(title, r"\b(?:movie|film|ova|oad)\b") {
        release.is_season_pack = Some(false);
    }
}

fn range(title: &str) -> Option<u32> {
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
    let mut count = 0;
    let mut through = 0;
    for (first, last) in ranges {
        let start = first.max(through + 1);
        if start <= last {
            count += last - start + 1;
            through = last;
        }
    }
    (count > 0).then_some(count)
}
