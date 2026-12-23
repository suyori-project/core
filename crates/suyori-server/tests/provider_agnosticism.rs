//! Permanent static provider-agnosticism CI gate for `suyori-project/core`.
//!
//! Ensures production Rust code and forward SQL migrations contain zero hardcoded
//! concrete provider names, provider ID alias tables, or plugin category prefix
//! stripping (`library_`, `metadata_`, `recommendation_`, etc.).

use std::fs;
use std::path::{Path, PathBuf};

const FORBIDDEN_PROVIDERS: &[&str] = &[
    "anilist",
    "myanimelist",
    "mal",
    "anidb",
    "anidb_episode",
    "kitsu",
    "simkl",
    "trakt",
    "tvdb",
    "thetvdb",
    "tmdb",
    "themoviedb",
    "imdb",
    "opensubtitles",
    "moviehash",
    "aniskip",
    "prowlarr",
    "torznab",
    "newznab",
    "jellyfin",
    "discord",
];

const FORBIDDEN_PREFIX_STRIPS: &[&str] = &[
    "library_",
    "metadata_",
    "recommendation_",
    "indexer_",
    "source_",
    "storage_",
    "subtitle_",
    "subtitles_",
    "intel_",
    "enrichment_",
];

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("suyori-server sits under <workspace>/crates/suyori-server")
        .to_path_buf()
}

fn collect_files(dir: &Path, ext: &str, out: &mut Vec<PathBuf>) {
    let entries =
        fs::read_dir(dir).unwrap_or_else(|e| panic!("failed reading {}: {e}", dir.display()));
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            if path.file_name().and_then(|n| n.to_str()) == Some("tests") {
                continue;
            }
            collect_files(&path, ext, out);
        } else if path.extension().and_then(|e| e.to_str()) == Some(ext) {
            if path.file_name().and_then(|n| n.to_str()) == Some("tests.rs") {
                continue;
            }
            out.push(path);
        }
    }
}

/// Strip `#[cfg(test)]` modules/blocks so unit tests colocated in production files
/// are excluded while all production code and doc comments remain strictly checked.
fn production_rust_lines(source: &str) -> Vec<(usize, &str)> {
    let mut out = Vec::new();
    let mut in_cfg_test = false;
    let mut pending_cfg_test = false;
    let mut brace_depth: usize = 0;

    for (idx, line) in source.lines().enumerate() {
        let trimmed = line.trim();
        if !in_cfg_test && trimmed.starts_with("#[cfg(test)]") {
            pending_cfg_test = true;
            continue;
        }
        if pending_cfg_test {
            if trimmed.is_empty() || trimmed.starts_with("#[") || trimmed.starts_with("//") {
                continue;
            }
            let opens = line.chars().filter(|&c| c == '{').count();
            let closes = line.chars().filter(|&c| c == '}').count();
            if trimmed.ends_with(';') && opens == 0 {
                pending_cfg_test = false;
                continue;
            }
            if opens > 0 {
                pending_cfg_test = false;
                brace_depth = opens.saturating_sub(closes);
                if brace_depth > 0 {
                    in_cfg_test = true;
                }
                continue;
            }
            continue;
        }
        if in_cfg_test {
            let opens = line.chars().filter(|&c| c == '{').count();
            let closes = line.chars().filter(|&c| c == '}').count();
            brace_depth = brace_depth.saturating_add(opens).saturating_sub(closes);
            if brace_depth == 0 {
                in_cfg_test = false;
            }
            continue;
        }
        out.push((idx + 1, line));
    }
    out
}

fn find_forbidden_provider(line: &str) -> Option<&'static str> {
    for token in line.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_')) {
        if token.is_empty() {
            continue;
        }
        for &provider in FORBIDDEN_PROVIDERS {
            if token.eq_ignore_ascii_case(provider) {
                return Some(provider);
            }
        }
    }
    None
}

fn find_prefix_stripping(line: &str) -> Option<&'static str> {
    let compact: String = line.chars().filter(|c| !c.is_whitespace()).collect();
    for &prefix in FORBIDDEN_PREFIX_STRIPS {
        let pattern = format!("strip_prefix(\"{prefix}");
        if compact.contains(&pattern) {
            return Some(prefix);
        }
    }
    None
}

#[test]
fn production_rust_and_sql_are_strictly_provider_agnostic() {
    let root = workspace_root();
    let mut rust_files = Vec::new();
    for crate_name in [
        "suyori-config",
        "suyori-domain",
        "suyori-infra",
        "suyori-server",
    ] {
        collect_files(
            &root.join("crates").join(crate_name).join("src"),
            "rs",
            &mut rust_files,
        );
    }
    assert!(
        rust_files.len() >= 20,
        "expected production Rust files under crates/*/src, found {}",
        rust_files.len()
    );

    let mut violations = Vec::new();
    for path in &rust_files {
        let content = fs::read_to_string(path)
            .unwrap_or_else(|e| panic!("failed reading {}: {e}", path.display()));
        let rel = path.strip_prefix(&root).unwrap_or(path);
        for (line_no, line) in production_rust_lines(&content) {
            if let Some(provider) = find_forbidden_provider(line) {
                violations.push(format!(
                    "{}:{}: hardcoded provider token `{provider}` -> {}",
                    rel.display(),
                    line_no,
                    line.trim()
                ));
            }
            if let Some(prefix) = find_prefix_stripping(line) {
                violations.push(format!(
                    "{}:{}: plugin category prefix stripping `strip_prefix(\"{prefix}...` -> {}",
                    rel.display(),
                    line_no,
                    line.trim()
                ));
            }
        }
    }

    let migrations_dir = root.join("crates/suyori-infra/migrations");
    let mut sql_files = Vec::new();
    collect_files(&migrations_dir, "sql", &mut sql_files);
    sql_files.sort();

    // Immutable historical migration `0017_episode_id_owners.sql` is superseded by
    // `0018_generic_episode_id_owners.sql` and must retain its checksum for existing databases.
    let generic_migration = migrations_dir.join("0018_generic_episode_id_owners.sql");
    let generic_sql = fs::read_to_string(&generic_migration)
        .expect("0018_generic_episode_id_owners.sql must exist");
    assert!(
        generic_sql.contains("globally_unique_episode_id"),
        "0018_generic_episode_id_owners.sql must derive scope from globally_unique_episode_id"
    );

    for path in &sql_files {
        if path.file_name().and_then(|n| n.to_str()) == Some("0017_episode_id_owners.sql") {
            continue;
        }
        let content = fs::read_to_string(path)
            .unwrap_or_else(|e| panic!("failed reading {}: {e}", path.display()));
        let rel = path.strip_prefix(&root).unwrap_or(path);
        for (idx, line) in content.lines().enumerate() {
            if let Some(provider) = find_forbidden_provider(line) {
                violations.push(format!(
                    "{}:{}: hardcoded provider token `{provider}` -> {}",
                    rel.display(),
                    idx + 1,
                    line.trim()
                ));
            }
        }
    }

    assert!(
        violations.is_empty(),
        "Provider-agnosticism violations detected in production code:\n{}",
        violations.join("\n")
    );
}
