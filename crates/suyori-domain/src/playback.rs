//! Deterministic release filename parser, declarative guardrail ranker, and
//! direct-play-first delivery mode negotiator with transparent `FallbackTrace` (ADR-0007).

mod delivery;
mod match_target;
mod parse;
mod policy;
mod rank;

pub use delivery::{
    delivery_policy_rejection, negotiate_delivery, negotiate_delivery_with_options,
    worker_can_video_transcode,
};
pub use match_target::{
    EpisodeCoordinates, MatchTarget, derive_playback_coordinates, evaluate_release_match,
};
pub use parse::{
    DolbyVision, EpisodeContext, ParsedRelease, normalize_language, parse_release_title,
};
pub use policy::{PlaybackPolicy, effective_policy, matching_variant};
pub use rank::rank_candidates;

use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use uuid::Uuid;

/// Source availability state mirrored from `suyori.plugin.v1.AvailabilityState`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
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
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CandidateInput {
    /// Unique candidate ID.
    pub candidate_id: String,
    /// Release title.
    pub title: String,
    /// Normalized typed observations. Title-only callers can leave this absent.
    #[serde(default)]
    pub parsed: Option<ParsedRelease>,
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
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IntelSignal {
    /// Originating rule pack. Independent analyst signals have no pack.
    pub pack_id: Option<String>,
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
    /// No candidate could be delivered. Used only on an unsuccessful trace.
    Unavailable,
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
    /// Highest supported video sample depth, or zero if unspecified.
    pub max_bit_depth: u32,
    /// An additional ceiling for players whose AVC decoder is more limited.
    pub max_h264_bit_depth: u32,
    /// Largest supported audio layout, or zero if unspecified.
    pub max_audio_channels: u32,
    /// Deprecated: Core always mediates delivery via `/media/` using `DirectStream`.
    pub supports_direct_redirect: bool,
    /// True if client supports WebGPU rendering and WGSL shader pipelines.
    pub supports_webgpu: bool,
    /// Video codecs decodable client-side via supplemental decoders (e.g. WASM/WGSL).
    pub supplemental_video_codecs: Vec<String>,
    /// Audio codecs decodable client-side via supplemental decoders (e.g. WASM).
    pub supplemental_audio_codecs: Vec<String>,
    /// Client-side subtitle rendering engines available (e.g. `jassub`, `libass`, `pgs`, `webvtt`).
    pub supported_subtitle_renderers: Vec<String>,
    /// True if client can tone-map HDR/Dolby Vision streams to SDR in real time.
    pub supports_tone_mapping: bool,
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
    /// Video sample depth when known.
    pub bit_depth: Option<u32>,
    /// Channels in the primary audio track when known.
    pub audio_channels: Option<u32>,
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
