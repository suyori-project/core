//! Canonical portable `.tar.zst` NDJSON export archive builder and integrity verifier (ADR-0009).
//!
//! Strictly enforces `includes_secrets: false` and validates `manifest.json` against
//! `schemas/v1/export-manifest.schema.json`.

use std::collections::BTreeMap;
use std::io::{Cursor, Read};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use suyori_config::schema::{EXPORT_MANIFEST_SCHEMA_JSON, validate_against_schema};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::DomainError;

/// Allowed export archive scopes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExportScope {
    /// Single profile library, watched episodes, custom lists, and playback preferences.
    Profile,
    /// Full instance portable user data (still excluding credentials and secrets).
    Instance,
}

/// Stream entry recorded inside `manifest.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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
pub struct ExportArchiveManifest {
    /// Must be `suyori.io/v1`.
    #[serde(rename = "apiVersion")]
    pub api_version: String,
    /// Must be `ExportArchiveManifest`.
    pub kind: String,
    /// Unique archive ID.
    pub archive_id: String,
    /// RFC 3339 UTC timestamp.
    #[serde(with = "time::serde::rfc3339")]
    pub exported_at: OffsetDateTime,
    /// Exporting server version.
    pub server_version: String,
    /// Archive scope (`profile` or `instance`).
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

/// Serialize, SHA-256 hash, JSON-Schema validate, and zstd-compress a portable export archive.
pub fn write_export_archive(input: &ExportBundleInput) -> Result<Vec<u8>, DomainError> {
    let stream_specs: [(&str, &str, &[Value]); 6] = [
        ("data/profiles.ndjson", "profiles", &input.profiles),
        (
            "data/canonical_media_refs.ndjson",
            "canonical_media_refs",
            &input.canonical_media_refs,
        ),
        (
            "data/library_entries.ndjson",
            "library_entries",
            &input.library_entries,
        ),
        (
            "data/watched_episodes.ndjson",
            "watched_episodes",
            &input.watched_episodes,
        ),
        (
            "data/custom_lists.ndjson",
            "custom_lists",
            &input.custom_lists,
        ),
        (
            "data/playback_preferences.ndjson",
            "playback_preferences",
            &input.playback_preferences,
        ),
    ];

    let mut rendered_streams: Vec<(String, Vec<u8>, ExportStreamEntry)> =
        Vec::with_capacity(stream_specs.len());

    for (path, record_type, records) in stream_specs {
        let mut buf = Vec::new();
        for rec in records {
            let line = serde_json::to_string(rec)?;
            buf.extend_from_slice(line.as_bytes());
            buf.push(b'\n');
        }
        let digest = sha256_hex(&buf);
        rendered_streams.push((
            path.to_string(),
            buf,
            ExportStreamEntry {
                path: path.to_string(),
                record_type: record_type.to_string(),
                record_count: records.len() as u64,
                sha256: digest,
            },
        ));
    }

    let manifest = ExportArchiveManifest {
        api_version: "suyori.io/v1".into(),
        kind: "ExportArchiveManifest".into(),
        archive_id: Uuid::now_v7().to_string(),
        exported_at: input.exported_at,
        server_version: input.server_version.clone(),
        scope: input.scope,
        includes_secrets: false,
        streams: rendered_streams.iter().map(|(_, _, s)| s.clone()).collect(),
    };

    let manifest_value = serde_json::to_value(&manifest)?;
    validate_against_schema(
        "export-manifest.schema.json",
        EXPORT_MANIFEST_SCHEMA_JSON,
        &manifest_value,
    )?;
    let manifest_bytes = serde_json::to_vec_pretty(&manifest)?;

    let mut tar_buf = Vec::new();
    {
        let mut builder = tar::Builder::new(&mut tar_buf);
        append_tar_file(&mut builder, "manifest.json", &manifest_bytes)?;
        for (path, bytes, _) in &rendered_streams {
            append_tar_file(&mut builder, path, bytes)?;
        }
        builder
            .finish()
            .map_err(|err| DomainError::Export(format!("failed finalizing tar archive: {err}")))?;
    }

    zstd::stream::encode_all(Cursor::new(tar_buf), 3)
        .map_err(|err| DomainError::Export(format!("zstd compression failed: {err}")))
}

/// Decompress, JSON-Schema validate, and cryptographically verify every NDJSON stream
/// inside a portable `.tar.zst` export archive.
pub fn read_and_verify_export_archive(
    archive_bytes: &[u8],
) -> Result<VerifiedExportArchive, DomainError> {
    let tar_bytes = zstd::stream::decode_all(Cursor::new(archive_bytes))
        .map_err(|err| DomainError::Export(format!("zstd decompression failed: {err}")))?;

    let mut archive = tar::Archive::new(Cursor::new(tar_bytes));
    let mut files: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    let entries = archive
        .entries()
        .map_err(|err| DomainError::Export(format!("invalid tar archive: {err}")))?;

    for entry_res in entries {
        let mut entry =
            entry_res.map_err(|err| DomainError::Export(format!("corrupt tar entry: {err}")))?;
        let path = entry
            .path()
            .map_err(|err| DomainError::Export(format!("invalid tar entry path: {err}")))?
            .to_string_lossy()
            .into_owned();
        let mut content = Vec::new();
        entry
            .read_to_end(&mut content)
            .map_err(|err| DomainError::Export(format!("failed reading `{path}`: {err}")))?;
        files.insert(path, content);
    }

    let manifest_raw = files
        .get("manifest.json")
        .ok_or_else(|| DomainError::Export("export archive missing manifest.json".into()))?;
    let manifest_val: Value = serde_json::from_slice(manifest_raw)?;
    validate_against_schema(
        "export-manifest.schema.json",
        EXPORT_MANIFEST_SCHEMA_JSON,
        &manifest_val,
    )?;

    let manifest: ExportArchiveManifest = serde_json::from_value(manifest_val)?;
    if manifest.includes_secrets {
        return Err(DomainError::Export(
            "portable export archive must never set includes_secrets=true".into(),
        ));
    }

    let mut records_by_type: BTreeMap<String, Vec<Value>> = BTreeMap::new();
    for stream in &manifest.streams {
        let raw = files.get(&stream.path).ok_or_else(|| {
            DomainError::Export(format!("archive missing declared stream `{}`", stream.path))
        })?;
        let actual_sha = sha256_hex(raw);
        if actual_sha != stream.sha256 {
            return Err(DomainError::Export(format!(
                "SHA-256 mismatch on `{}`: expected {}, got {}",
                stream.path, stream.sha256, actual_sha
            )));
        }
        let text = std::str::from_utf8(raw).map_err(|err| {
            DomainError::Export(format!(
                "stream `{}` is not valid UTF-8: {err}",
                stream.path
            ))
        })?;
        let mut rows = Vec::new();
        for line in text.lines() {
            if line.trim().is_empty() {
                continue;
            }
            rows.push(serde_json::from_str::<Value>(line)?);
        }
        if rows.len() as u64 != stream.record_count {
            return Err(DomainError::Export(format!(
                "record count mismatch on `{}`: manifest={}, actual={}",
                stream.path,
                stream.record_count,
                rows.len()
            )));
        }
        records_by_type.insert(stream.record_type.clone(), rows);
    }

    Ok(VerifiedExportArchive {
        manifest,
        records_by_type,
    })
}

fn append_tar_file(
    builder: &mut tar::Builder<&mut Vec<u8>>,
    path: &str,
    bytes: &[u8],
) -> Result<(), DomainError> {
    let mut header = tar::Header::new_gnu();
    header.set_size(bytes.len() as u64);
    header.set_mode(0o644);
    header.set_cksum();
    builder
        .append_data(&mut header, path, bytes)
        .map_err(|err| DomainError::Export(format!("failed appending `{path}` to tar: {err}")))
}

fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    format!("{:x}", hasher.finalize())
}
