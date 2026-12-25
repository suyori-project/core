//! Bounded, sanitized rejection details from transform worker startup RPCs.

use suyori_contracts::connectrpc::{ConnectError, ErrorCode};

use crate::registry::PluginCallError;

const MAX_REJECTION_DETAIL_CHARS: usize = 240;

const SENSITIVE_KEYS: &[&str] = &[
    "token",
    "access_token",
    "refresh_token",
    "id_token",
    "apikey",
    "api_key",
    "api-key",
    "passkey",
    "secret",
    "password",
    "passwd",
    "signature",
    "sig",
    "x-amz-signature",
    "x-amz-credential",
    "x-amz-security-token",
    "x-api-key",
    "x-auth-token",
    "x-source",
    "x-upstream-secret",
    "authorization",
    "proxy-authorization",
    "cookie",
    "set-cookie",
    "auth",
];

const HEADER_VALUE_KEYS: &[&str] = &[
    "authorization",
    "proxy-authorization",
    "cookie",
    "set-cookie",
    "x-api-key",
    "x-auth-token",
    "x-source",
    "x-upstream-secret",
];

/// Structured, sanitized failure returned when `StartTransformSession` cannot start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::api::playback) struct TransformRejection {
    pub code: &'static str,
    pub detail: String,
}

impl TransformRejection {
    pub(in crate::api::playback) fn new(code: &'static str, detail: impl Into<String>) -> Self {
        Self {
            code,
            detail: sanitize_message(&detail.into()),
        }
    }

    pub(in crate::api::playback) fn from_connect_error(err: &ConnectError) -> Self {
        Self {
            code: err.code.as_str(),
            detail: sanitize_message(err.message.as_deref().unwrap_or_default()),
        }
    }

    pub(in crate::api::playback) fn from_plugin_error(err: &PluginCallError) -> Self {
        match err {
            PluginCallError::NotFound(_) => {
                Self::new("not_found", "transform plugin not found or disabled")
            }
            PluginCallError::CircuitOpen(_) => {
                Self::new("circuit_open", "transform plugin circuit breaker is open")
            }
            PluginCallError::BulkheadSaturated(_) => Self::new(
                "resource_exhausted",
                "transform plugin concurrency bulkhead saturated",
            ),
            PluginCallError::TimedOut(_, ms) => Self::new(
                "deadline_exceeded",
                format!("transform startup timed out after {ms}ms"),
            ),
            PluginCallError::InvalidEndpoint(_, _, _) => {
                Self::new("invalid_endpoint", "transform plugin endpoint is invalid")
            }
            PluginCallError::Rpc(_, msg) => Self::new("rpc_error", msg.as_str()),
        }
    }

    pub(in crate::api::playback) fn format_reason(&self) -> String {
        if self.detail.is_empty() {
            format!("transform start rejected ({})", self.code)
        } else {
            format!("transform start rejected ({}): {}", self.code, self.detail)
        }
    }

    /// Whether this `FailedPrecondition` rejection indicates the worker refused
    /// the candidate because video transcoding was disallowed on this pass.
    pub(in crate::api::playback) fn is_video_transcode_disallowed(&self) -> bool {
        if self.code != ErrorCode::FailedPrecondition.as_str() {
            return false;
        }
        let lower = self.detail.to_ascii_lowercase();
        lower.contains("allow_video_transcode=false")
            || lower.contains("no policy-permitted client codec and container combination")
    }
}

/// Strip URLs, query parameters, auth schemes, sensitive headers, JWTs, and control
/// characters while preserving actionable diagnostic text within a fixed bound.
pub(in crate::api::playback) fn sanitize_message(raw: &str) -> String {
    let single_line: String = raw
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();

    let mut out = String::with_capacity(single_line.len().min(MAX_REJECTION_DETAIL_CHARS));
    let mut state = RedactState::Normal;

    for token in single_line.split_whitespace() {
        match state {
            RedactState::Normal => push_token(&mut out, token, &mut state),
            RedactState::AuthHeader => {
                let lower = token.to_ascii_lowercase();
                if matches!(lower.as_str(), "bearer" | "basic" | "digest") {
                    state = RedactState::OneToken;
                } else {
                    state = RedactState::Normal;
                    if let Some(end_idx) = token.find([';', ','])
                        && end_idx + 1 < token.len()
                    {
                        push_token(&mut out, &token[end_idx + 1..], &mut state);
                    }
                }
            }
            RedactState::OneToken => {
                state = RedactState::Normal;
                if let Some(end_idx) = token.find([';', ','])
                    && end_idx + 1 < token.len()
                {
                    push_token(&mut out, &token[end_idx + 1..], &mut state);
                }
            }
            RedactState::UntilDelimiter => {
                if let Some(end_idx) = token.find([';', ',']) {
                    state = RedactState::Normal;
                    if end_idx + 1 < token.len() {
                        push_token(&mut out, &token[end_idx + 1..], &mut state);
                    }
                }
            }
        }
    }

    let trimmed = out.trim();
    truncate_chars(trimmed, MAX_REJECTION_DETAIL_CHARS)
}

#[derive(Clone, Copy)]
enum RedactState {
    Normal,
    OneToken,
    AuthHeader,
    UntilDelimiter,
}

fn push_token(out: &mut String, token: &str, state: &mut RedactState) {
    let cleaned = sanitize_token(token, state);
    if !out.is_empty() && !cleaned.is_empty() {
        out.push(' ');
    }
    out.push_str(&cleaned);
}

fn sanitize_token(token: &str, state: &mut RedactState) -> String {
    let lower = token.to_ascii_lowercase();

    // Strip any URL containing a scheme separator (`http://`, `https://`, `file://`, etc.).
    if let Some(idx) = find_scheme_start(&lower) {
        let prefix = &token[..idx];
        let trailing = trailing_wrapper(&token[idx..]);
        return format!("{prefix}[url]{trailing}");
    }

    // Strip relay ticket paths that carry opaque bearer tokens in the path segment.
    if lower.contains("/media/streams/") || lower.contains("/media/assets/") {
        return "[url]".into();
    }

    // Strip standalone auth scheme prefixes followed by a credential token.
    if matches!(lower.as_str(), "bearer" | "basic" | "digest") {
        *state = RedactState::OneToken;
        return format!("{token} [redacted]");
    }

    // Strip header-style `Authorization: ...`, `Cookie: ...`, etc.
    if let Some((key, val)) = token.split_once(':') {
        let key_clean = key
            .trim_start_matches(['(', '[', '"', '\''])
            .to_ascii_lowercase();
        if HEADER_VALUE_KEYS.contains(&key_clean.as_str()) {
            let prefix = &token[..token.len() - val.len()];
            if val.is_empty() {
                *state = match key_clean.as_str() {
                    "authorization" | "proxy-authorization" => RedactState::AuthHeader,
                    "cookie" | "set-cookie" => RedactState::UntilDelimiter,
                    _ => RedactState::OneToken,
                };
                return format!("{prefix} [redacted]");
            }
            return format!("{prefix}[redacted]");
        }
        if SENSITIVE_KEYS.contains(&key_clean.as_str()) && !val.is_empty() {
            let prefix = &token[..token.len() - val.len()];
            return format!("{prefix}[redacted]");
        }
    }

    // Strip query-string or key=value secrets while keeping safe flags like `allow_video_transcode=false`.
    if let Some(q_idx) = token.find('?') {
        let (path, rest) = token.split_at(q_idx);
        if rest.contains('=') {
            let trailing = trailing_wrapper(rest);
            return format!("{path}?[redacted]{trailing}");
        }
    }
    if let Some(eq_idx) = token.find('=') {
        let (key, rest) = token.split_at(eq_idx);
        let key_clean = key
            .trim_start_matches(['(', '[', '"', '\'', '&', '?'])
            .to_ascii_lowercase();
        if SENSITIVE_KEYS.contains(&key_clean.as_str()) || key_clean.starts_with("x-amz-") {
            let trailing = trailing_wrapper(&rest[1..]);
            return format!("{key}=[redacted]{trailing}");
        }
    }

    // Strip JWT-shaped tokens (`header.payload.signature`).
    if looks_like_jwt(token) {
        let trailing = trailing_wrapper(token);
        return format!("[redacted]{trailing}");
    }

    token.to_owned()
}

fn find_scheme_start(lower: &str) -> Option<usize> {
    let sep = lower.find("://")?;
    let bytes = lower.as_bytes();
    let mut start = sep;
    while start > 0 {
        let b = bytes[start - 1];
        if b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.') {
            start -= 1;
        } else {
            break;
        }
    }
    if start < sep { Some(start) } else { None }
}

fn trailing_wrapper(s: &str) -> &str {
    let trimmed = s.trim_end_matches([')', ']', '}', ';', ',', '.', '"', '\'']);
    &s[trimmed.len()..]
}

fn looks_like_jwt(token: &str) -> bool {
    let core = token.trim_matches(['(', '[', '"', '\'', ')', ']', ',', ';', '.']);
    let mut parts = core.split('.');
    let Some(header) = parts.next() else {
        return false;
    };
    let Some(payload) = parts.next() else {
        return false;
    };
    header.starts_with("eyJ")
        && header.len() >= 8
        && payload.len() >= 8
        && core
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

fn truncate_chars(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        return s.to_owned();
    }
    let budget = max_chars.saturating_sub(3);
    let mut out: String = s.chars().take(budget).collect();
    out.push_str("...");
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preserves_actionable_diagnostics_and_strips_sensitive_data() {
        let clean = sanitize_message(
            "bit depth 10 exceeds client limit 8 with allow_video_transcode=false",
        );
        assert_eq!(
            clean,
            "bit depth 10 exceeds client limit 8 with allow_video_transcode=false"
        );

        let url_leaked = sanitize_message(
            "failed fetching https://upstream.example.invalid/video.mkv?token=abc&sig=xyz (status 403)",
        );
        assert!(!url_leaked.contains("upstream.example.invalid"));
        assert!(!url_leaked.contains("abc"));
        assert!(!url_leaked.contains("xyz"));
        assert!(url_leaked.contains("[url]"));
        assert!(url_leaked.contains("(status 403)"));

        let auth_leaked = sanitize_message(
            "upstream rejected Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.sigval; retry later",
        );
        assert!(!auth_leaked.contains("eyJ"));
        assert!(!auth_leaked.contains("sigval"));
        assert!(auth_leaked.contains("Authorization: [redacted]"));
        assert!(auth_leaked.contains("retry later"));

        let bearer_leaked = sanitize_message("bad credential Bearer super-secret-value");
        assert!(!bearer_leaked.contains("super-secret-value"));
        assert!(bearer_leaked.contains("Bearer [redacted]"));

        let kv_leaked = sanitize_message("rejected api_key=mysecret123 x-source=hdrval\nnext line");
        assert!(!kv_leaked.contains("mysecret123"));
        assert!(!kv_leaked.contains("hdrval"));
        assert!(!kv_leaked.contains('\n'));
        assert!(kv_leaked.contains("api_key=[redacted]"));
        assert!(kv_leaked.contains("x-source=[redacted]"));

        let relay_leaked = sanitize_message("fetch /media/streams/opaque-ticket-123 failed");
        assert!(!relay_leaked.contains("opaque-ticket-123"));
        assert!(relay_leaked.contains("[url]"));
    }

    #[test]
    fn truncates_long_messages_on_utf8_boundaries() {
        let long = "é".repeat(400);
        let bounded = sanitize_message(&long);
        assert!(bounded.chars().count() <= MAX_REJECTION_DETAIL_CHARS);
        assert!(bounded.ends_with("..."));
    }

    #[test]
    fn connect_error_preserves_code_and_sanitized_message() {
        let err = ConnectError::failed_precondition(
            "bit depth 10 exceeds limit 8 for https://private.example.invalid/item?apikey=secret",
        );
        let rej = TransformRejection::from_connect_error(&err);
        assert_eq!(rej.code, "failed_precondition");
        assert!(rej.detail.contains("bit depth 10 exceeds limit 8"));
        assert!(!rej.detail.contains("private.example.invalid"));
        assert!(!rej.detail.contains("secret"));
        assert!(rej.format_reason().starts_with(
            "transform start rejected (failed_precondition): bit depth 10 exceeds limit 8"
        ));
    }

    #[test]
    fn plugin_call_errors_never_leak_endpoint_uris() {
        let rej = TransformRejection::from_plugin_error(&PluginCallError::InvalidEndpoint(
            "worker".into(),
            "http://secret-internal.local:8080/path".into(),
            "bad uri".into(),
        ));
        assert_eq!(rej.code, "invalid_endpoint");
        assert!(!rej.detail.contains("secret-internal"));

        let timeout = TransformRejection::from_plugin_error(&PluginCallError::TimedOut(
            "worker".into(),
            5000,
        ));
        assert_eq!(timeout.code, "deadline_exceeded");
        assert!(timeout.detail.contains("5000ms"));
    }
}
