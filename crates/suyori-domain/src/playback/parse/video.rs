use super::{DolbyVision, ParsedRelease};

pub(super) fn parse(title: &str, release: &mut ParsedRelease) {
    release.height = pattern!(r"\b(?:(?:[0-9]{3,5}[x×])([0-9]{3,4})[pi]?|([0-9]{3,4})[pi])\b")
        .and_then(|re| re.captures(title))
        .and_then(|m| m.get(1).or(m.get(2))?.as_str().parse().ok())
        .filter(|height| (144..=8640).contains(height))
        .or_else(|| {
            if has!(title, r"\b8k\b") {
                Some(4320)
            } else if has!(title, r"\b(?:4k|uhd)\b") {
                Some(2160)
            } else if has!(title, r"\b(?:fhd|full[ .-]?hd)\b") {
                Some(1080)
            } else {
                None
            }
        });
    release.video_codec = if has!(title, r"\bav[ .-]?1\b") {
        Some("av1")
    } else if has!(title, r"\bvp[ .-]?9\b") {
        Some("vp9")
    } else if has!(title, r"\bvp[ .-]?8\b") {
        Some("vp8")
    } else if has!(title, r"\b(?:hevc|[xh][ .-]?265)(?:p?10)?\b") {
        Some("hevc")
    } else if has!(title, r"\b(?:[xh][ .-]?264|avc|hi10p?)\b") {
        Some("h264")
    } else {
        None
    }
    .map(str::to_owned);
    release.bit_depth = if has!(title, r"\b12[ .-]?bits?\b") {
        Some(12)
    } else if has!(
        title,
        r"\b(?:hi10p?|main[ .-]?10|10[ .-]?bits?|[xh]265p?10)\b"
    ) {
        Some(10)
    } else if has!(title, r"\b8[ .-]?bits?\b") {
        Some(8)
    } else {
        None
    };
    release.container = pattern!(r"\b(mkv|mp4|webm|m4v|avi)\b")
        .and_then(|re| re.captures(title))
        .map(|m| m[1].to_owned());
    release.is_remux = has!(title, r"\b(?:bd)?remux\b");
    release.is_bluray = has!(
        title,
        r"\b(?:blu[ .-]?ray|bd(?:rip|remux|mux|25|50|66|100)?|brrip)\b"
    );
    release.source_tier = if release.is_remux {
        Some("remux")
    } else if release.is_bluray {
        Some("bluray")
    } else if has!(title, r"\bweb[ .-]?dl\b") {
        Some("web-dl")
    } else if has!(title, r"\bweb[ .-]?rip\b") {
        Some("webrip")
    } else if has!(title, r"\bhdtv\b") {
        Some("hdtv")
    } else {
        None
    }
    .map(str::to_owned);
    hdr(title, release);
}

fn hdr(title: &str, release: &mut ParsedRelease) {
    let vision = has!(
        title,
        r"\b(?:dolby[ .-]?vision|dovi|dv|dvh1|dvhe)(?:[ .-]?(?:profile|p)?0?[578])?\b"
    );
    let hdr10 = has!(title, r"\bhdr[ .-]?10(?:plus)?\b");
    let profile = if vision {
        if has!(
            title,
            r"\b(?:dv|dovi|dvh1|dvhe|dolby[ .-]?vision)[ .-]*(?:p(?:rofile)?[ .-]*)?0?5\b|\b(?:dv[ .-]?only|p(?:rofile)?[ .-]*0?5)\b"
        ) {
            release.dolby_vision_profile = Some(DolbyVision::Required);
        } else if hdr10
            || has!(
                title,
                r"\b(?:dv|dovi|dvh1|dvhe|dolby[ .-]?vision)[ .-]*(?:p(?:rofile)?[ .-]*)?0?8[.]1\b|\bp(?:rofile)?[ .-]*0?8[.]1\b"
            )
        {
            release.dolby_vision_profile = Some(DolbyVision::Hdr10Base);
        }
        "dolby_vision"
    } else if has!(title, r"\bhdr[ .-]?10(?:\+|plus\b)") {
        "hdr10_plus"
    } else if hdr10 || has!(title, r"\bhdr\b") {
        "hdr10"
    } else if has!(title, r"\bhlg\b") {
        "hlg"
    } else {
        if has!(title, r"\bsdr\b") {
            release.tags.push("sdr".into());
        }
        "sdr"
    };
    release.hdr_profile = profile.into();
}
