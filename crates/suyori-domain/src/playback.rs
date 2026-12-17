//! Deterministic release filename parser, declarative guardrail ranker, and
//! direct-play-first delivery mode negotiator with transparent `FallbackTrace` (ADR-0007).

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use suyori_config::{DeliveryPolicyConfig, RankingProfileConfig};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::DomainError;

/// Parsed technical traits extracted deterministically from a release title.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParsedRelease {
    /// Release group name (e.g., `SubsPlease`, `EMBER`).
    pub release_group: Option<String>,
    /// Vertical pixel resolution (e.g., `2160`, `1080`, `720`, `480`).
    pub height: Option<u32>,
    /// Video codec (`av1`, `hevc`, `h264`).
    pub video_codec: Option<String>,
    /// Audio codec (`truehd`, `dts-hd`, `flac`, `opus`, `eac3`, `ac3`, `aac`).
    pub audio_codec: Option<String>,
    /// Container hint (`mkv`, `mp4`, `webm`).
    pub container: Option<String>,
    /// HDR profile (`dolby_vision`, `hdr10_plus`, `hdr10`, `hlg`, `sdr`).
    pub hdr_profile: String,
    /// True if 10-bit depth detected.
    pub is_10bit: bool,
    /// True if Blu-ray remux detected.
    pub is_remux: bool,
    /// True if Blu-ray encode detected.
    pub is_bluray: bool,
    /// True if WEB-DL / WEBRip detected.
    pub is_web: bool,
    /// True if dual audio detected.
    pub is_dual_audio: bool,
}

/// Parse common anime/movie/show release naming conventions deterministically.
pub fn parse_release_title(title: &str) -> ParsedRelease {
    let lower = title.to_ascii_lowercase();

    let release_group = if let Some(rest) = title.trim_start().strip_prefix('[') {
        rest.split(']')
            .next()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
    } else {
        title
            .rsplit_once('-')
            .map(|(_, tail)| {
                tail.split(['.', ' ', '['])
                    .next()
                    .unwrap_or("")
                    .trim()
                    .to_string()
            })
            .filter(|s| !s.is_empty() && s.len() <= 24)
    };

    let height = if lower.contains("2160p") || lower.contains("4k") || lower.contains("uhd") {
        Some(2160)
    } else if lower.contains("1080p") {
        Some(1080)
    } else if lower.contains("720p") {
        Some(720)
    } else if lower.contains("480p") {
        Some(480)
    } else {
        None
    };

    let video_codec = if lower.contains("av1") {
        Some("av1".into())
    } else if lower.contains("hevc")
        || lower.contains("h265")
        || lower.contains("h.265")
        || lower.contains("x265")
    {
        Some("hevc".into())
    } else if lower.contains("h264")
        || lower.contains("h.264")
        || lower.contains("x264")
        || lower.contains("avc")
    {
        Some("h264".into())
    } else {
        None
    };

    let audio_codec = if lower.contains("truehd") {
        Some("truehd".into())
    } else if lower.contains("dts-hd") || lower.contains("dtshd") {
        Some("dts-hd".into())
    } else if lower.contains("flac") {
        Some("flac".into())
    } else if lower.contains("opus") {
        Some("opus".into())
    } else if lower.contains("eac3") || lower.contains("ddp") || lower.contains("dd+") {
        Some("eac3".into())
    } else if lower.contains("ac3") || lower.contains("dd5.1") {
        Some("ac3".into())
    } else if lower.contains("aac") {
        Some("aac".into())
    } else {
        None
    };

    let container = if lower.ends_with(".mkv") || lower.contains("mkv") {
        Some("mkv".into())
    } else if lower.ends_with(".mp4") || lower.contains("mp4") {
        Some("mp4".into())
    } else if lower.ends_with(".webm") {
        Some("webm".into())
    } else {
        None
    };

    let hdr_profile = if lower.contains("dolby vision")
        || lower.contains(".dv.")
        || lower.contains(" dv ")
        || lower.contains("[dv]")
    {
        "dolby_vision".into()
    } else if lower.contains("hdr10+") || lower.contains("hdr10plus") {
        "hdr10_plus".into()
    } else if lower.contains("hdr10") || lower.contains(" hdr ") || lower.contains(".hdr.") {
        "hdr10".into()
    } else if lower.contains("hlg") {
        "hlg".into()
    } else {
        "sdr".into()
    };

    ParsedRelease {
        release_group,
        height,
        video_codec,
        audio_codec,
        container,
        hdr_profile,
        is_10bit: lower.contains("10bit") || lower.contains("10-bit") || lower.contains("hi10"),
        is_remux: lower.contains("remux"),
        is_bluray: lower.contains("bluray") || lower.contains("blu-ray") || lower.contains("bdrip"),
        is_web: lower.contains("web-dl") || lower.contains("webdl") || lower.contains("webrip"),
        is_dual_audio: lower.contains("dual-audio") || lower.contains("dual audio"),
    }
}

/// Source availability state mirrored from `suyori.plugin.v1.AvailabilityState`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CandidateAvailabilityState {
    /// Immediately cached and ready for instant direct stream/redirect.
    InstantCached,
    /// On-demand streamable without full download wait.
    OnDemandStreamable,
    /// Requires uncached acquisition before streaming.
    UncachedDownloadRequired,
    /// Currently unavailable.
    Unavailable,
}

/// Candidate input for declarative guardrail filtering and ranking.
#[derive(Debug, Clone)]
pub struct CandidateInput {
    /// Unique candidate ID.
    pub candidate_id: String,
    /// Release title.
    pub title: String,
    /// Protocol name (`bittorrent`, `usenet_nzb`, `http_direct`, `storage_path`).
    pub protocol: String,
    /// Size in bytes.
    pub size_bytes: u64,
    /// Availability state from source plugin.
    pub availability: CandidateAvailabilityState,
    /// Source plugin ID able to serve this candidate.
    pub source_plugin_id: String,
}

/// Advisory signal contributed by a `release_intelligence` plugin.
#[derive(Debug, Clone)]
pub struct IntelSignal {
    /// Target candidate ID.
    pub candidate_id: String,
    /// Machine-readable signal key (e.g., `verified_release_best`, `hdr_dv_only`).
    pub signal_key: String,
    /// Default score delta hint.
    pub score_delta_hint: i32,
    /// Human-readable badges (`Best`, `Dual Audio`, `BD`).
    pub badges: Vec<String>,
}

/// Playback delivery mode ordered from highest fidelity to last-resort transcode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryMode {
    /// Direct HTTP 307 / CDN URL redirect with zero server media proxying.
    DirectRedirect,
    /// Direct unmodified byte-range stream.
    DirectStream,
    /// Container-only lossless remux via optional `worker-ffmpeg`.
    LosslessRemux,
    /// Video stream copied untouched, audio transcoded via optional `worker-ffmpeg`.
    AudioTranscode,
    /// Last-resort HW-accelerated video transcode via optional `worker-ffmpeg`.
    VideoTranscode,
}

/// Client playback capabilities reported per request.
#[derive(Debug, Clone, Default)]
pub struct ClientProfile {
    /// Supported direct containers (`mkv`, `mp4`, `webm`).
    pub direct_containers: Vec<String>,
    /// Supported video codecs (`h264`, `hevc`, `av1`).
    pub video_codecs: Vec<String>,
    /// Supported audio codecs (`aac`, `eac3`, `ac3`, `opus`, `flac`, `truehd`, `dts-hd`).
    pub audio_codecs: Vec<String>,
    /// Supported subtitle formats (`ass`, `srt`, `webvtt`, `pgs`).
    pub subtitle_formats: Vec<String>,
    /// Supported HDR profiles (`sdr`, `hdr10`, `hdr10_plus`, `dolby_vision`, `hlg`).
    pub hdr_profiles: Vec<String>,
    /// Maximum vertical resolution.
    pub max_height: u32,
    /// True if client can follow direct CDN URLs.
    pub supports_direct_redirect: bool,
}

/// Technical stream properties of a resolved media stream.
#[derive(Debug, Clone)]
pub struct StreamSpec {
    /// Source plugin ID.
    pub source_plugin_id: String,
    /// Container (`mkv`, `mp4`, `webm`).
    pub container: String,
    /// Video codec (`h264`, `hevc`, `av1`).
    pub video_codec: String,
    /// Audio codec (`aac`, `eac3`, `opus`, `flac`, `truehd`, `dts-hd`).
    pub audio_codec: String,
    /// HDR profile (`sdr`, `hdr10`, `hdr10_plus`, `dolby_vision`, `hlg`).
    pub hdr_profile: String,
    /// Vertical pixel height.
    pub height: u32,
    /// True when source can issue a direct redirect URL.
    pub supports_direct_redirect: bool,
}

/// Optional `worker-ffmpeg` transform plugin capability snapshot.
#[derive(Debug, Clone)]
pub struct TransformWorkerSnapshot {
    /// Worker plugin ID.
    pub plugin_id: String,
    /// Supported transform modes.
    pub supported_modes: Vec<DeliveryMode>,
    /// Supported hardware accelerators (`qsv`, `vaapi`, `nvenc`, `none`).
    pub hardware_accel: Vec<String>,
    /// Preserves ASS/SSA subtitles.
    pub preserves_ass_subtitles: bool,
    /// Preserves embedded fonts.
    pub preserves_embedded_fonts: bool,
    /// Preserves chapters.
    pub preserves_chapters: bool,
    /// Preserves HDR metadata.
    pub preserves_hdr_metadata: bool,
    /// Max concurrent sessions.
    pub max_concurrent_sessions: u32,
    /// Active sessions currently running.
    pub active_sessions: u32,
}

/// One transparent trace step explaining why a candidate or delivery mode was chosen or skipped.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FallbackDecisionRecord {
    /// Pipeline step (`guardrail`, `ranking`, `direct_play`, `remux`, `audio_transcode`, `video_transcode`).
    pub step: String,
    /// Candidate or worker ID.
    pub candidate_id: String,
    /// `selected`, `accepted`, `rejected`, or `skipped`.
    pub outcome: String,
    /// Human-readable rationale.
    pub reason: String,
}

/// Complete transparent playback negotiation trace surfaced to clients and `OpsService`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FallbackTraceRecord {
    /// Unique trace UUIDv7.
    pub trace_id: Uuid,
    /// Final selected delivery mode.
    pub selected_mode: DeliveryMode,
    /// Selected source plugin ID.
    pub selected_source_plugin_id: String,
    /// Optional selected transform worker plugin ID (empty for direct play).
    pub transform_worker_plugin_id: String,
    /// Selected hardware accelerator (`none`, `qsv`, `vaapi`, `nvenc`).
    pub selected_hw_accel: String,
    /// Ordered trace decisions.
    pub decisions: Vec<FallbackDecisionRecord>,
    /// Evaluation timestamp.
    pub evaluated_at: OffsetDateTime,
}

/// Ranked stream candidate ready for playback resolution.
#[derive(Debug, Clone)]
pub struct RankedCandidate {
    /// Original candidate input.
    pub candidate: CandidateInput,
    /// Parsed release attributes.
    pub parsed: ParsedRelease,
    /// Computed total ranking score.
    pub total_score: i32,
    /// Badges aggregated from parser + intelligence signals.
    pub badges: Vec<String>,
    /// Predicted delivery mode for this candidate on the requesting client.
    pub predicted_mode: DeliveryMode,
}

/// Filter candidates by hard declarative guardrails and rank the survivors deterministically.
pub fn rank_candidates(
    candidates: &[CandidateInput],
    signals: &[IntelSignal],
    profile: &RankingProfileConfig,
    client: &ClientProfile,
    delivery_policy: &DeliveryPolicyConfig,
) -> (Vec<RankedCandidate>, Vec<FallbackDecisionRecord>) {
    let mut decisions = Vec::new();
    let mut signal_index: BTreeMap<&str, Vec<&IntelSignal>> = BTreeMap::new();
    for sig in signals {
        signal_index
            .entry(sig.candidate_id.as_str())
            .or_default()
            .push(sig);
    }

    let mut ranked = Vec::new();
    for cand in candidates {
        // Hard guardrail 1: cached_only
        if profile.cached_only
            && !matches!(
                cand.availability,
                CandidateAvailabilityState::InstantCached
                    | CandidateAvailabilityState::OnDemandStreamable
            )
        {
            decisions.push(FallbackDecisionRecord {
                step: "guardrail".into(),
                candidate_id: cand.candidate_id.clone(),
                outcome: "rejected".into(),
                reason: "rejected by ranking_profile.cached_only=true (candidate not cached)"
                    .into(),
            });
            continue;
        }

        if cand.availability == CandidateAvailabilityState::Unavailable {
            decisions.push(FallbackDecisionRecord {
                step: "guardrail".into(),
                candidate_id: cand.candidate_id.clone(),
                outcome: "rejected".into(),
                reason: "candidate unavailable from source plugin".into(),
            });
            continue;
        }

        // Hard guardrail 2: allowed_protocols
        if !profile.allowed_protocols.is_empty()
            && !profile
                .allowed_protocols
                .iter()
                .any(|p| p.eq_ignore_ascii_case(&cand.protocol))
        {
            decisions.push(FallbackDecisionRecord {
                step: "guardrail".into(),
                candidate_id: cand.candidate_id.clone(),
                outcome: "rejected".into(),
                reason: format!("protocol `{}` excluded by ranking_profile", cand.protocol),
            });
            continue;
        }

        // Hard guardrail 3: max_size_bytes
        if let Some(max_bytes) = profile.max_size_bytes
            && cand.size_bytes > max_bytes
        {
            decisions.push(FallbackDecisionRecord {
                step: "guardrail".into(),
                candidate_id: cand.candidate_id.clone(),
                outcome: "rejected".into(),
                reason: format!(
                    "size {} bytes exceeds max_size_bytes {}",
                    cand.size_bytes, max_bytes
                ),
            });
            continue;
        }

        let parsed = parse_release_title(&cand.title);
        let mut score: i32 = match cand.availability {
            CandidateAvailabilityState::InstantCached => 300,
            CandidateAvailabilityState::OnDemandStreamable => 200,
            CandidateAvailabilityState::UncachedDownloadRequired => 0,
            CandidateAvailabilityState::Unavailable => -1000,
        };

        let mut badges = Vec::new();
        if let Some(h) = parsed.height {
            badges.push(format!("{h}p"));
            if client.max_height == 0 || h <= client.max_height {
                score += match h {
                    2160 => 120,
                    1080 => 100,
                    720 => 60,
                    _ => 20,
                };
            } else {
                score -= 150;
            }
        }
        if parsed.is_dual_audio {
            badges.push("Dual Audio".into());
        }
        if parsed.is_bluray || parsed.is_remux {
            badges.push(if parsed.is_remux { "Remux" } else { "BD" }.into());
            score += 40;
        }

        // Apply release intelligence signals + operator signal_weights overrides.
        if let Some(cand_signals) = signal_index.get(cand.candidate_id.as_str()) {
            for sig in cand_signals {
                let weight = profile
                    .signal_weights
                    .get(&sig.signal_key)
                    .copied()
                    .unwrap_or(sig.score_delta_hint);
                score += weight;
                for badge in &sig.badges {
                    if !badges.contains(badge) {
                        badges.push(badge.clone());
                    }
                }
            }
        }

        // Capability-aware direct-play compatibility prediction bonus.
        let predicted_spec = StreamSpec {
            source_plugin_id: cand.source_plugin_id.clone(),
            container: parsed.container.clone().unwrap_or_else(|| "mkv".into()),
            video_codec: parsed.video_codec.clone().unwrap_or_else(|| "h264".into()),
            audio_codec: parsed.audio_codec.clone().unwrap_or_else(|| "aac".into()),
            hdr_profile: parsed.hdr_profile.clone(),
            height: parsed.height.unwrap_or(1080),
            supports_direct_redirect: delivery_policy.prefer_direct_redirect,
        };
        let predicted_mode = predict_delivery_mode(&predicted_spec, client, delivery_policy);
        score += match predicted_mode {
            DeliveryMode::DirectRedirect => 150,
            DeliveryMode::DirectStream => 120,
            DeliveryMode::LosslessRemux => 40,
            DeliveryMode::AudioTranscode => 10,
            DeliveryMode::VideoTranscode => -100,
        };

        decisions.push(FallbackDecisionRecord {
            step: "ranking".into(),
            candidate_id: cand.candidate_id.clone(),
            outcome: "accepted".into(),
            reason: format!("scored {score} (predicted {:?})", predicted_mode),
        });

        ranked.push(RankedCandidate {
            candidate: cand.clone(),
            parsed,
            total_score: score,
            badges,
            predicted_mode,
        });
    }

    ranked.sort_by(|a, b| {
        b.total_score
            .cmp(&a.total_score)
            .then_with(|| a.candidate.candidate_id.cmp(&b.candidate.candidate_id))
    });

    (ranked, decisions)
}

fn predict_delivery_mode(
    spec: &StreamSpec,
    client: &ClientProfile,
    policy: &DeliveryPolicyConfig,
) -> DeliveryMode {
    let container_ok = matches_capability(&client.direct_containers, &spec.container);
    let video_ok = matches_capability(&client.video_codecs, &spec.video_codec)
        && (client.max_height == 0 || spec.height <= client.max_height)
        && matches_capability(&client.hdr_profiles, &spec.hdr_profile);
    let audio_ok = matches_capability(&client.audio_codecs, &spec.audio_codec);

    if container_ok && video_ok && audio_ok {
        if policy.prefer_direct_redirect
            && client.supports_direct_redirect
            && spec.supports_direct_redirect
        {
            DeliveryMode::DirectRedirect
        } else {
            DeliveryMode::DirectStream
        }
    } else if video_ok && audio_ok {
        DeliveryMode::LosslessRemux
    } else if video_ok {
        DeliveryMode::AudioTranscode
    } else {
        DeliveryMode::VideoTranscode
    }
}

/// Negotiate the highest-fidelity permitted delivery path for a resolved stream,
/// cascading strictly from Direct Redirect/Stream -> Lossless Remux -> Audio Transcode ->
/// Last-Resort HW Video Transcode (only if policy + optional transform worker allow).
pub fn negotiate_delivery(
    stream: &StreamSpec,
    client: &ClientProfile,
    policy: &DeliveryPolicyConfig,
    worker: Option<&TransformWorkerSnapshot>,
    mut prior_decisions: Vec<FallbackDecisionRecord>,
    now: OffsetDateTime,
) -> Result<FallbackTraceRecord, DomainError> {
    let container_ok = matches_capability(&client.direct_containers, &stream.container);
    let hdr_ok = matches_capability(&client.hdr_profiles, &stream.hdr_profile);
    let height_ok = client.max_height == 0 || stream.height <= client.max_height;
    let video_ok =
        matches_capability(&client.video_codecs, &stream.video_codec) && hdr_ok && height_ok;
    let audio_ok = matches_capability(&client.audio_codecs, &stream.audio_codec);

    // Step 1: Direct play (CDN redirect preferred over proxied direct stream).
    if container_ok && video_ok && audio_ok {
        let mode = if policy.prefer_direct_redirect
            && client.supports_direct_redirect
            && stream.supports_direct_redirect
        {
            DeliveryMode::DirectRedirect
        } else {
            DeliveryMode::DirectStream
        };
        prior_decisions.push(FallbackDecisionRecord {
            step: "direct_play".into(),
            candidate_id: stream.source_plugin_id.clone(),
            outcome: "selected".into(),
            reason: format!(
                "client direct-plays {}/{}/{} ({})",
                stream.container, stream.video_codec, stream.audio_codec, stream.hdr_profile
            ),
        });
        return Ok(FallbackTraceRecord {
            trace_id: Uuid::now_v7(),
            selected_mode: mode,
            selected_source_plugin_id: stream.source_plugin_id.clone(),
            transform_worker_plugin_id: String::new(),
            selected_hw_accel: "none".into(),
            decisions: prior_decisions,
            evaluated_at: now,
        });
    }

    prior_decisions.push(FallbackDecisionRecord {
        step: "direct_play".into(),
        candidate_id: stream.source_plugin_id.clone(),
        outcome: "skipped".into(),
        reason: format!(
            "direct play incompatible (container_ok={container_ok}, video_ok={video_ok}, audio_ok={audio_ok}, hdr_ok={hdr_ok}, height_ok={height_ok})"
        ),
    });

    // Transform steps require an active optional worker under concurrency caps.
    let Some(w) = worker else {
        prior_decisions.push(FallbackDecisionRecord {
            step: "transform_worker".into(),
            candidate_id: "none".into(),
            outcome: "rejected".into(),
            reason: "no playback_transform worker plugin configured".into(),
        });
        return Err(DomainError::PlaybackUnavailable(
            "stream requires remux/transcode but no playback_transform worker is configured".into(),
        ));
    };

    let capacity_limit = w
        .max_concurrent_sessions
        .min(policy.max_concurrent_transforms);
    if w.active_sessions >= capacity_limit {
        return Err(DomainError::PlaybackUnavailable(format!(
            "transform worker `{}` at concurrency limit ({}/{})",
            w.plugin_id, w.active_sessions, capacity_limit
        )));
    }

    // Step 2: Lossless Remux (container mismatch only).
    if video_ok && audio_ok {
        if policy.allow_lossless_remux
            && w.supported_modes.contains(&DeliveryMode::LosslessRemux)
            && worker_preserves_fidelity(w, policy, false)
        {
            prior_decisions.push(FallbackDecisionRecord {
                step: "remux".into(),
                candidate_id: w.plugin_id.clone(),
                outcome: "selected".into(),
                reason: format!("lossless container remux from `{}`", stream.container),
            });
            return Ok(FallbackTraceRecord {
                trace_id: Uuid::now_v7(),
                selected_mode: DeliveryMode::LosslessRemux,
                selected_source_plugin_id: stream.source_plugin_id.clone(),
                transform_worker_plugin_id: w.plugin_id.clone(),
                selected_hw_accel: "none".into(),
                decisions: prior_decisions,
                evaluated_at: now,
            });
        }
        prior_decisions.push(FallbackDecisionRecord {
            step: "remux".into(),
            candidate_id: w.plugin_id.clone(),
            outcome: "rejected".into(),
            reason: "lossless remux disallowed by policy or unsupported by worker".into(),
        });
    }

    // Step 3: Audio-only transcode (video + HDR copied untouched).
    if video_ok {
        if policy.allow_audio_transcode
            && w.supported_modes.contains(&DeliveryMode::AudioTranscode)
            && worker_preserves_fidelity(w, policy, false)
        {
            prior_decisions.push(FallbackDecisionRecord {
                step: "audio_transcode".into(),
                candidate_id: w.plugin_id.clone(),
                outcome: "selected".into(),
                reason: format!(
                    "video stream `{}` copied untouched; audio `{}` transcoded",
                    stream.video_codec, stream.audio_codec
                ),
            });
            return Ok(FallbackTraceRecord {
                trace_id: Uuid::now_v7(),
                selected_mode: DeliveryMode::AudioTranscode,
                selected_source_plugin_id: stream.source_plugin_id.clone(),
                transform_worker_plugin_id: w.plugin_id.clone(),
                selected_hw_accel: "none".into(),
                decisions: prior_decisions,
                evaluated_at: now,
            });
        }
        prior_decisions.push(FallbackDecisionRecord {
            step: "audio_transcode".into(),
            candidate_id: w.plugin_id.clone(),
            outcome: "rejected".into(),
            reason: "audio-only transcode disallowed by policy or unsupported by worker".into(),
        });
    }

    // Step 4: Last-resort HW-accelerated video transcode.
    if policy.allow_video_transcode
        && w.supported_modes.contains(&DeliveryMode::VideoTranscode)
        && worker_preserves_fidelity(w, policy, true)
    {
        let hw = select_hw_accel(&policy.preferred_hw_accel, &w.hardware_accel);
        prior_decisions.push(FallbackDecisionRecord {
            step: "video_transcode".into(),
            candidate_id: w.plugin_id.clone(),
            outcome: "selected".into(),
            reason: format!("last-resort video transcode using hw_accel `{hw}`"),
        });
        return Ok(FallbackTraceRecord {
            trace_id: Uuid::now_v7(),
            selected_mode: DeliveryMode::VideoTranscode,
            selected_source_plugin_id: stream.source_plugin_id.clone(),
            transform_worker_plugin_id: w.plugin_id.clone(),
            selected_hw_accel: hw,
            decisions: prior_decisions,
            evaluated_at: now,
        });
    }

    Err(DomainError::PlaybackUnavailable(
        "no direct-play or policy-permitted transform path available for client".into(),
    ))
}

fn worker_preserves_fidelity(
    worker: &TransformWorkerSnapshot,
    policy: &DeliveryPolicyConfig,
    is_video_transcode: bool,
) -> bool {
    if policy.preserve_ass_subtitles && !worker.preserves_ass_subtitles {
        return false;
    }
    if policy.preserve_embedded_fonts && !worker.preserves_embedded_fonts {
        return false;
    }
    if policy.preserve_chapters && !worker.preserves_chapters {
        return false;
    }
    if !is_video_transcode && policy.preserve_hdr_metadata && !worker.preserves_hdr_metadata {
        return false;
    }
    true
}

fn select_hw_accel(preferred: &[String], available: &[String]) -> String {
    for pref in preferred {
        if available.iter().any(|a| a.eq_ignore_ascii_case(pref)) {
            return pref.clone();
        }
    }
    available
        .first()
        .cloned()
        .unwrap_or_else(|| "none".to_string())
}

fn matches_capability(supported: &[String], required: &str) -> bool {
    if supported.is_empty() {
        return false;
    }
    supported
        .iter()
        .any(|item| item.eq_ignore_ascii_case(required))
}
