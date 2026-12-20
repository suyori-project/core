//! Portable archives contain a single bounded zstd frame, a manifest and
//! seven regular files. No archive member is ever extracted to disk.
use super::{
    DomainError, ExportArchiveManifest, MAX_ARCHIVE, MAX_DATA, MAX_LINE, MAX_RECORDS, Records,
    STREAMS, check_manifest, digest, invalid,
};
use std::collections::BTreeMap;
use std::io::{Cursor, Read};

const MAX_MANIFEST: usize = 16 * 1024;
const MAX_TAR: usize = MAX_DATA + 64 * 1024;

/// Validate the entire frame and archive, including any trailing bytes,
/// then return the manifest and bounded streams for typed deserialization.
pub fn unpack(bytes: &[u8]) -> Result<(ExportArchiveManifest, Records), DomainError> {
    if bytes.len() > MAX_ARCHIVE || !bytes.starts_with(&[0x28, 0xb5, 0x2f, 0xfd]) {
        return Err(invalid());
    }
    let mut decoder = zstd::Decoder::with_buffer(Cursor::new(bytes))
        .map_err(|_| invalid())?
        .single_frame();
    decoder.window_log_max(25).map_err(|_| invalid())?;
    let mut plain = Vec::new();
    decoder
        .by_ref()
        .take((MAX_TAR + 1) as u64)
        .read_to_end(&mut plain)
        .map_err(|_| invalid())?;
    if plain.len() > MAX_TAR
        || decoder.finish().position() != bytes.len() as u64
        || plain.len() % 512 != 0
    {
        return Err(invalid());
    }
    let mut archive = tar::Archive::new(Cursor::new(&plain));
    let mut files = BTreeMap::new();
    let mut end = 0;
    for item in archive.entries().map_err(|_| invalid())?.raw(true) {
        let item = item.map_err(|_| invalid())?;
        if !item.header().entry_type().is_file()
            || files.len() > STREAMS.len()
            || item.raw_header_position() != end as u64
        {
            return Err(invalid());
        }
        let path = item.header().path_bytes();
        let name = std::str::from_utf8(&path).map_err(|_| invalid())?;
        let max = if name == "manifest.json" {
            MAX_MANIFEST
        } else {
            MAX_DATA
        };
        if item.size() > max as u64 {
            return Err(invalid());
        }
        let start = end + 512;
        let stop = start + item.size() as usize;
        let data = plain.get(start..stop).ok_or_else(invalid)?;
        end = stop.next_multiple_of(512);
        if plain[stop..end].iter().any(|b| *b != 0) || files.insert(name.to_owned(), data).is_some()
        {
            return Err(invalid());
        }
    }
    if plain.len() < end + 1024 || plain[end..].iter().any(|b| *b != 0) {
        return Err(invalid());
    }
    let raw = files.remove("manifest.json").ok_or_else(invalid)?;
    let manifest: ExportArchiveManifest = serde_json::from_slice(raw).map_err(|_| invalid())?;
    check_manifest(&manifest)?;
    if manifest.streams.len() != STREAMS.len()
        || files.len() != STREAMS.len()
        || manifest.archive_id.len() > 128
        || !manifest
            .archive_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_-.".contains(&b))
    {
        return Err(invalid());
    }
    let mut records = Records::default();
    for stream in &manifest.streams {
        let name = stream.record_type.as_str();
        if !STREAMS.contains(&name) || stream.path != format!("data/{name}.ndjson") {
            return Err(invalid());
        }
        let data = files.remove(&stream.path).ok_or_else(invalid)?;
        if digest(data) != stream.sha256 || records.size + data.len() > MAX_DATA {
            return Err(invalid());
        }
        let mut count = 0;
        for line in data.split_inclusive(|b| *b == b'\n') {
            if !line.ends_with(b"\n") || line.len() <= 1 || line.len() > MAX_LINE + 1 {
                return Err(invalid());
            }
            count += 1;
            if records.count + count > MAX_RECORDS {
                return Err(invalid());
            }
        }
        if count as u64 != stream.record_count {
            return Err(invalid());
        }
        records.size += data.len();
        records.count += count;
        records.data.insert(name.to_owned(), data.to_vec());
    }
    if !files.is_empty() {
        return Err(invalid());
    }
    Ok((manifest, records))
}
