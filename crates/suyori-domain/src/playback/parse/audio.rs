use super::ParsedRelease;

pub(super) fn parse(title: &str, release: &mut ParsedRelease) {
    // Keep codec and layout adjacent for names such as DDP5.1 and AAC2.0.
    let audio = pattern!(r"\b(truehd|flac|dts(?:[ .-]?hd(?:[ .-]?ma)?)?|opus|e[ .-]?ac[ .-]?3|ddp|dd\+|dd|ac[ .-]?3|aac)([1257]\.[01])")
        .map(|re| re.replace_all(title,"$1 $2")).unwrap_or_else(|| title.into());
    let audio = audio.as_ref();
    release.audio_codec = if has!(audio, r"\btrue[ .-]?hd\b") {
        Some("truehd")
    } else if has!(audio, r"\bdts[ .-]?hd(?:[ .-]?ma)?\b") {
        Some("dts-hd")
    } else if has!(audio, r"\bdts\b") {
        Some("dts")
    } else if has!(audio, r"\bflac\b") {
        Some("flac")
    } else if has!(audio, r"\bopus\b") {
        Some("opus")
    } else if has!(
        audio,
        r"\b(?:e[ .-]?ac[ .-]?3\b|ddp\b|dd\+|dolby[ .-]?digital[ .-]?plus\b)"
    ) {
        Some("eac3")
    } else if has!(audio, r"\b(?:ac[ .-]?3|dd|dolby[ .-]?digital)\b") {
        Some("ac3")
    } else if has!(audio, r"\b(?:he[ .-]?)?aac(?:-lc)?\b") {
        Some("aac")
    } else if has!(audio, r"\bmp3\b") {
        Some("mp3")
    } else {
        None
    }
    .map(str::to_owned);
    release.audio_channels = pattern!(r"\b([1257])[.]([01])\s*(ch(?:annels?)?)?\b")
        .and_then(|re| {
            re.captures_iter(audio)
                .filter(|m| release.audio_codec.is_some() || m.get(3).is_some())
                .filter_map(|m| {
                    let base = m[1].parse::<u32>().ok()?;
                    let sub = m[2].parse::<u32>().ok()?;
                    (base > 1 || sub == 0).then_some(base + sub)
                })
                .max()
        })
        .or_else(|| {
            pattern!(r"\b([1-8])[ .-]?ch(?:annels?)?\b")
                .and_then(|re| re.captures(audio))
                .and_then(|m| m[1].parse().ok())
        });
    // A release may contain both codecs on different tracks. Either can
    // be a hard exclusion, even when it is not the primary audio label.
    if has!(audio, r"\bdts[ .-]?hd(?:[ .-]?ma)?\b") {
        release.tags.push("dts-hd".into());
    }
    if has!(title, r"\batmos\b") {
        release.tags.push("atmos".into());
    }
    release.is_dual_audio = has!(title, r"\bdual[ .-]?(?:audio|lang(?:uage)?)\b");
    for section in title.split(['[', ']', '(', ')', '|', ';']) {
        languages(section, release);
    }
}

fn language(value: &str) -> Option<&'static str> {
    Some(match value {
        "ja" | "jp" | "jpn" | "japanese" => "ja",
        "en" | "eng" | "english" => "en",
        "fr" | "fra" | "fre" | "french" => "fr",
        "de" | "deu" | "ger" | "german" => "de",
        "it" | "ita" | "italian" => "it",
        "es" | "esp" | "spa" | "spanish" => "es",
        "pt" | "por" | "portuguese" => "pt",
        "ru" | "rus" | "russian" => "ru",
        "ko" | "kor" | "korean" => "ko",
        "zh" | "chi" | "zho" | "chinese" | "mandarin" => "zh",
        "ar" | "ara" | "arabic" => "ar",
        "hi" | "hin" | "hindi" => "hi",
        "tr" | "tur" | "turkish" => "tr",
        "pl" | "pol" | "polish" => "pl",
        "nl" | "nld" | "dut" | "dutch" => "nl",
        "th" | "tha" | "thai" => "th",
        _ => return None,
    })
}

/// Normalize common provider language codes while retaining regional subtags.
pub fn normalize_language(value: &str) -> Option<String> {
    let value = value.trim().to_ascii_lowercase().replace('_', "-");
    let mut parts = value.split('-');
    let base = parts.next()?;
    if matches!(base, "und" | "mul" | "sub" | "dub" | "zxx") {
        return None;
    }
    let mut result = language(base).unwrap_or(base).to_owned();
    if !(2..=3).contains(&result.len()) || !result.bytes().all(|b| b.is_ascii_alphabetic()) {
        return None;
    }
    for part in parts {
        if !(1..=8).contains(&part.len()) || !part.bytes().all(|b| b.is_ascii_alphanumeric()) {
            return None;
        }
        result.push('-');
        result.push_str(part);
    }
    Some(result)
}

fn subtitles(word: &str) -> bool {
    matches!(
        word,
        "sub"
            | "subs"
            | "subbed"
            | "subtitle"
            | "subtitles"
            | "hardsub"
            | "hardsubs"
            | "softsub"
            | "softsubs"
            | "multisub"
            | "multisubs"
    )
}

fn languages(section: &str, release: &mut ParsedRelease) {
    let words: Vec<_> = section
        .split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|s| !s.is_empty())
        .collect();
    let language_list = words.len() > 1 && words.iter().all(|word| language(word).is_some());
    let mut subtitle_list = false;
    for (i, &word) in words.iter().enumerate() {
        match word {
            "audio" | "dub" | "dubs" | "dubbed" => {
                subtitle_list = false;
                if word != "audio" {
                    release.tags.push("dub".into());
                }
                continue;
            }
            "multi" | "multiaudio" | "multisub" | "multisubs" => {
                release.tags.push("multi".into());
                if word.contains("sub") {
                    subtitle_list = true;
                    release.tags.push("sub".into());
                }
                continue;
            }
            w if subtitles(w) => {
                subtitle_list = true;
                release.tags.push("sub".into());
                continue;
            }
            _ => {}
        }
        let Some(code) = language(word) else {
            subtitle_list = false;
            continue;
        };
        // Short words such as "It" or "De" can be part of the title.
        let next = words.get(i + 1).copied().unwrap_or_default();
        let prefix = i
            .checked_sub(1)
            .and_then(|n| words.get(n))
            .copied()
            .unwrap_or_default();
        let audio = matches!(next, "audio" | "dub" | "dubbed");
        if word.len() == 2
            && !language_list
            && !subtitle_list
            && !subtitles(next)
            && !audio
            && !matches!(prefix, "audio" | "dub" | "dual")
        {
            continue;
        }
        if subtitles(next) || subtitle_list && !audio {
            release.subtitle_languages.push(code.into());
        } else {
            release.audio_languages.push(code.into());
        }
    }
}
