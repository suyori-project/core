//! Canonical portable `.tar.zst` NDJSON export archive builder and integrity verifier (ADR-0009).
//!
//! Strictly enforces `includes_secrets: false` and validates `manifest.json` against
//! `schemas/v1/export-manifest.schema.json`.

use std::collections::BTreeMap;
use std::io::Write;

mod verify;
pub use verify::unpack;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use suyori_config::schema::{EXPORT_MANIFEST_SCHEMA_JSON, validate_against_schema};
use time::OffsetDateTime;

use crate::DomainError;

/// Allowed export archive scopes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExportScope {
    /// Single profile library, watched episodes, custom lists, and playback preferences.
    Profile,
    /// Every profile owned by one authenticated account.
    User,
    /// Full instance portable user data (still excluding credentials and secrets).
    Instance,
}

/// Stream entry recorded inside `manifest.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExportStreamEntry {
    /// Archive path (e.g., `data/library_entries.ndjson`).
    pub path: String,
    /// Canonical record type enum.
    pub record_type: String,
    /// Exact line/record count.
    pub record_count: u64,
    /// Lowercase hex SHA-256 of the raw uncompressed NDJSON stream.
    pub sha256: String,
}

/// Manifest stored at `manifest.json` inside every `.tar.zst` archive.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExportArchiveManifest {
    /// Must be `suyori.io/v1`.
    #[serde(rename = "apiVersion")]
    pub api_version: String,
    /// Must be `ExportArchiveManifest`.
    pub kind: String,
    /// Content identifier of this snapshot.
    pub archive_id: String,
    /// RFC 3339 UTC timestamp.
    #[serde(with = "time::serde::rfc3339")]
    pub exported_at: OffsetDateTime,
    /// Exporting server version.
    pub server_version: String,
    /// Archive scope.
    pub scope: ExportScope,
    /// Must always be `false`.
    pub includes_secrets: bool,
    /// Declared NDJSON data streams.
    pub streams: Vec<ExportStreamEntry>,
}

/// Input bundle used to build a portable `.tar.zst` export archive.
#[derive(Debug, Clone)]
pub struct ExportBundleInput {
    /// Exporting server version string.
    pub server_version: String,
    /// Scope of the export.
    pub scope: ExportScope,
    /// Export timestamp.
    pub exported_at: OffsetDateTime,
    /// Exported profile metadata records (zero credentials).
    pub profiles: Vec<Value>,
    /// Referenced canonical media IDs & external IDs.
    pub canonical_media_refs: Vec<Value>,
    /// Canonical library entries.
    pub library_entries: Vec<Value>,
    /// Per-episode watch records.
    pub watched_episodes: Vec<Value>,
    /// Episode and whole-title playback positions.
    pub playback_progress: Vec<Value>,
    /// Custom list definitions.
    pub custom_lists: Vec<Value>,
    /// Personal playback preferences.
    pub playback_preferences: Vec<Value>,
}

/// Verified decoded export archive returned by [`read_and_verify_export_archive`].
#[derive(Debug, Clone)]
pub struct VerifiedExportArchive {
    /// Validated manifest.
    pub manifest: ExportArchiveManifest,
    /// Parsed JSON records grouped by `record_type`.
    pub records_by_type: BTreeMap<String, Vec<Value>>,
}

/// Maximum compressed archive size. The uncompressed data limit leaves
/// space for tar headers, the manifest and zstd overhead.
pub const MAX_ARCHIVE: usize = 34 * 1024 * 1024;
const MAX_DATA: usize = 32 * 1024 * 1024;
const MAX_RECORDS: usize = 150_000;
/// Maximum byte length of a single NDJSON record.
pub const MAX_LINE: usize = 256 * 1024;

/// Fixed v1 member names, in stable archive order.
pub const STREAMS: [&str; 7] = [
    "profiles",
    "canonical_media_refs",
    "library_entries",
    "watched_episodes",
    "playback_progress",
    "custom_lists",
    "playback_preferences",
];

/// Bounded, uncompressed NDJSON. Rows retain their original JSON so typed
/// deserializers can also reject duplicate keys during import.
pub struct Records {
    data: BTreeMap<String, Vec<u8>>,
    size: usize,
    count: usize,
}

impl Default for Records {
    fn default() -> Self {
        Self {
            data: STREAMS.map(|s| (s.into(), Vec::new())).into(),
            size: 0,
            count: 0,
        }
    }
}

impl Records {
    /// Append one JSON line in deterministic key order from a trusted producer.
    pub fn push(&mut self, name: &str, line: &[u8]) -> Result<(), DomainError> {
        if line.is_empty()
            || line.len() > MAX_LINE
            || line.contains(&b'\n')
            || self.size + line.len() + 1 > MAX_DATA
            || self.count >= MAX_RECORDS
        {
            return Err(invalid());
        }
        let data = self.data.get_mut(name).ok_or_else(invalid)?;
        data.extend_from_slice(line);
        data.push(b'\n');
        self.size += line.len() + 1;
        self.count += 1;
        Ok(())
    }

    /// Deserialize a complete stream into its version-specific row type.
    pub fn rows<T: serde::de::DeserializeOwned>(&self, name: &str) -> Result<Vec<T>, DomainError> {
        let raw = self.data.get(name).ok_or_else(invalid)?;
        raw.split(|c| *c == b'\n')
            .filter(|line| !line.is_empty())
            .map(|line| serde_json::from_slice(line).map_err(|_| invalid()))
            .collect()
    }

    /// Write the manifest first, then stream members directly through zstd.
    /// The timestamp denotes the most recent change in the snapshot.
    pub fn write_to(
        &self,
        output: impl Write,
        scope: ExportScope,
        exported_at: OffsetDateTime,
        server_version: &str,
    ) -> Result<(), DomainError> {
        let mut streams = Vec::new();
        for name in STREAMS {
            let data = &self.data[name];
            streams.push(ExportStreamEntry {
                path: format!("data/{name}.ndjson"),
                record_type: name.to_owned(),
                record_count: data.iter().filter(|c| **c == b'\n').count() as u64,
                sha256: digest(data),
            });
        }
        let mut manifest = ExportArchiveManifest {
            api_version: "suyori.io/v1".into(),
            kind: "ExportArchiveManifest".into(),
            archive_id: String::new(),
            exported_at,
            server_version: server_version.to_owned(),
            scope,
            includes_secrets: false,
            streams,
        };
        manifest.archive_id = digest(&serde_json::to_vec(&manifest)?);
        check_manifest(&manifest)?;
        let mut compressor = zstd::Encoder::new(output, 3).map_err(|_| invalid())?;
        compressor.include_checksum(true).map_err(|_| invalid())?;
        {
            let mut tar = tar::Builder::new(&mut compressor);
            append(
                &mut tar,
                "manifest.json",
                &serde_json::to_vec_pretty(&manifest)?,
            )?;
            for spec in &manifest.streams {
                append(&mut tar, &spec.path, &self.data[&spec.record_type])?;
            }
            tar.finish().map_err(|_| invalid())?;
        }
        compressor.finish().map_err(|_| invalid())?;
        Ok(())
    }
}

fn digest(data: &[u8]) -> String {
    format!("{:x}", Sha256::digest(data))
}

fn invalid() -> DomainError {
    DomainError::Export("invalid or oversized portable archive".into())
}

fn check_manifest(manifest: &ExportArchiveManifest) -> Result<(), DomainError> {
    validate_against_schema(
        "export-manifest.schema.json",
        EXPORT_MANIFEST_SCHEMA_JSON,
        &serde_json::to_value(manifest)?,
    )?;
    Ok(())
}

fn append<W: Write>(
    builder: &mut tar::Builder<W>,
    path: &str,
    data: &[u8],
) -> Result<(), DomainError> {
    let mut header = tar::Header::new_gnu();
    header.set_size(data.len() as u64);
    header.set_mode(0o600);
    header.set_cksum();
    builder
        .append_data(&mut header, path, data)
        .map_err(|_| invalid())
}

/// Build an in-memory archive for callers with small, already structured data.
pub fn write_export_archive(input: &ExportBundleInput) -> Result<Vec<u8>, DomainError> {
    let mut rows = Records::default();
    for (name, records) in STREAMS.into_iter().zip([
        &input.profiles,
        &input.canonical_media_refs,
        &input.library_entries,
        &input.watched_episodes,
        &input.playback_progress,
        &input.custom_lists,
        &input.playback_preferences,
    ]) {
        for row in records {
            rows.push(name, &serde_json::to_vec(row)?)?;
        }
    }
    let mut bytes = Vec::new();
    rows.write_to(
        &mut bytes,
        input.scope,
        input.exported_at,
        &input.server_version,
    )?;
    Ok(bytes)
}

/// Verify every member, then parse its individual NDJSON records.
pub fn read_and_verify_export_archive(bytes: &[u8]) -> Result<VerifiedExportArchive, DomainError> {
    let (manifest, rows) = unpack(bytes)?;
    let mut records_by_type = BTreeMap::new();
    for name in STREAMS {
        records_by_type.insert(name.to_owned(), rows.rows(name)?);
    }
    Ok(VerifiedExportArchive {
        manifest,
        records_by_type,
    })
}
