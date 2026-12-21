//! OpenCode CLI header set: exact wire order and case.
//!
//! Ported from `internal/route/opencode_headers.go` and the live request head
//! in `transport_cli.go`. The gate compares the head as bytes; this module is
//! the only place allowed to decide its order.

use std::io;
use std::io::Write as _;
use bytes::Bytes;
use flate2::write::GzEncoder;
use flate2::Compression;
use std::sync::atomic::{AtomicU64, Ordering};

use rr_net::{request_head_bytes, Headers};

/// Headers forwarded verbatim from an inbound client request.
pub const OPENCODE_HEADER_ALLOW: &[&str] = &[
    "x-opencode-session",
    "x-opencode-session-id",
    "x-session-affinity",
    "x-session-id",
    "x-opencode-client",
    "x-opencode-project",
];

/// Header aliases that carry the same session id, in precedence order.
pub const SESSION_HEADER_ALIASES: &[&str] = &[
    "x-opencode-session",
    "x-session-affinity",
    "x-opencode-session-id",
    "x-session-id",
];

/// The official 1.19.6 capture path.
pub const CHAT_COMPLETIONS_PATH: &str = "/inference/openai/v1/chat/completions";

/// Default CLI identity sent on the free gate.
///
/// MITM capture 2026-12-20 of the current official CLI (2.6.6) shows the
/// gate expects `opencode/latest/<version>/cli` plus the tracing headers
/// (`b3`, `traceparent`) and all four session aliases. Older 1.19.x/2.5.x
/// identities answer `FreeUsageLimitError` even on a fresh /64, so they are
/// not fallback candidates: rotating to them poisons whole sessions.
pub const OPENCODE_UA_2X: &str = "opencode/latest/2.6.6/cli";

/// Fallback identities tried in order when the gate answers a day-scale 429.
/// Current 2.6.6 first, then the 2.5.x/2.4.3 and 1.19.x/1.20.0 generations;
/// the gate has flipped its accepted generation more than once, and a pinned
/// UA turns a fleet-wide day-scale refusal into a permanent 429 wave.
pub const OPENCODE_UA_CANDIDATES: &[&str] = &[
    OPENCODE_UA_2X,
    "opencode/2.4.3/cli",
    "opencode/2.5.1/cli",
    "opencode/latest/2.5.1/cli",
    "opencode/1.19.7 ai-sdk/provider-utils/4.0.23 runtime/bun/1.4.4",
    "opencode/1.19.6 ai-sdk/provider-utils/4.0.23 runtime/bun/1.4.4",
    "opencode/1.19.5 ai-sdk/provider-utils/4.0.23 runtime/bun/1.4.4",
    "opencode/1.19.4 ai-sdk/provider-utils/4.0.23 runtime/bun/1.4.4",
    "opencode/1.20.0 ai-sdk/provider-utils/4.0.23 runtime/bun/1.4.4",
];

/// Working directory advertised by the canonical `<env>` head.
pub const OPENCODE_PROJECT_DIRECTORY: &str = "/workspace";

/// opencode 2.x sends `x-opencode-project` as `Hash.fast("directory:" + dir)`
/// (SHA-1 hex; official `packages/core/src/project.ts`). The router's
/// canonical head advertises `/workspace`, so the header and the body agree.
pub fn opencode_project_2x() -> &'static str {
    static PROJECT: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
        use sha1::{Digest, Sha1};
        let mut hasher = Sha1::new();
        hasher.update(format!("directory:{OPENCODE_PROJECT_DIRECTORY}").as_bytes());
        let mut out = String::with_capacity(40);
        for byte in hasher.finalize() {
            use std::fmt::Write as _;
            let _ = write!(out, "{byte:02x}");
        }
        out
    });
    PROJECT.as_str()
}

/// 2.x posts here; the router rewrites the legacy `/inference/v1` alias.
pub const CHAT_COMPLETIONS_PATH_2X: &str = "/inference/v1/chat/completions";

/// First non-empty session header from an inbound request.
pub fn client_session(headers: &Headers) -> Option<&str> {
    SESSION_HEADER_ALIASES
        .iter()
        .find_map(|name| headers.get(name).map(str::trim).filter(|v| !v.is_empty()))
}

/// Whitelist inbound headers for forwarding, filling the native session
/// header from an alias when the client only used the compatibility name.
pub fn capture_client_headers(inbound: &Headers) -> Option<Headers> {
    let mut kept = Headers::with_capacity(OPENCODE_HEADER_ALLOW.len());
    for name in OPENCODE_HEADER_ALLOW {
        if let Some(value) = inbound.get(name).map(str::trim).filter(|v| !v.is_empty()) {
            kept.push(*name, value);
        }
    }
    if kept.get("x-opencode-session").is_none() {
        if let Some(session) = client_session(&kept).map(str::to_owned) {
            kept.set("x-opencode-session", session);
        }
    }
    (!kept.is_empty()).then_some(kept)
}

/// Fresh trace ids for one CLI request. The official CLI keeps one trace id
/// per session and mints a new span/parent per request; `b3` and
/// `traceparent` must agree on the trace and span ids.
fn trace_headers(session: Option<&str>, request_id: Option<&str>) -> (String, String) {
    static SEQ: AtomicU64 = AtomicU64::new(1);
    let seq = SEQ.fetch_add(1, Ordering::Relaxed);
    let session = session.unwrap_or("opencode");
    let request = request_id.unwrap_or("");
    let trace_id = format!(
        "{:016x}{:016x}",
        fnv1a64(&[b"trace-a", session.as_bytes()]),
        fnv1a64(&[b"trace-b", session.as_bytes()])
    );
    let seq_bytes = seq.to_be_bytes();
    let span = fnv1a64(&[b"span", session.as_bytes(), request.as_bytes(), &seq_bytes]) | 1;
    let parent = fnv1a64(&[b"parent", session.as_bytes(), request.as_bytes(), &seq_bytes]) | 1;
    (
        format!("{trace_id}-{span:016x}-1-{parent:016x}"),
        format!("00-{trace_id}-{span:016x}-01"),
    )
}

fn fnv1a64(parts: &[&[u8]]) -> u64 {
    let mut hash: u64 = 0xcbf29ce484222325;
    for part in parts {
        for byte in *part {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(0x100000001b3);
        }
    }
    hash
}

/// Encode a gate request body the way the official 2.6.6 CLI does for the
/// `opencode` provider on an `opencode.ai` host: gzip (zlib default level;
/// level 1 above 2 MiB). The official client falls back to plain JSON when
/// zlib is unavailable, so a compression error here must do the same.
///
/// The official CLI only enables gzip when the provider host is
/// `opencode.ai`; a capture through a localhost baseURL omits it and is not a
/// valid encoding parity basis.
pub fn encode_gate_body(body: &[u8]) -> (Bytes, Option<&'static str>) {
    let level = if body.len() > 2 * 1024 * 1024 {
        Compression::new(1)
    } else {
        Compression::default()
    };
    let mut encoder = GzEncoder::new(Vec::new(), level);
    if encoder.write_all(body).is_err() {
        return (Bytes::copy_from_slice(body), None);
    }
    match encoder.finish() {
        Ok(compressed) => (Bytes::from(compressed), Some("gzip")),
        Err(_) => (Bytes::copy_from_slice(body), None),
    }
}

/// Build the exact ordered header block the official CLI sends. Optional
/// request/session fields are omitted when absent (never invented here).
pub fn opencode_cli_headers(
    host: &str,
    user_agent: &str,
    request_id: Option<&str>,
    session: Option<&str>,
    content_length: usize,
    content_encoding: Option<&str>,
) -> Headers {
    let mut h = Headers::with_capacity(18);
    h.push("Authorization", "Bearer public");
    if let Some(encoding) = content_encoding {
        // Official 2.6.6 order: Authorization, Content-Encoding, Content-Type.
        h.push("Content-Encoding", encoding);
    }
    h.push("Content-Type", "application/json");
    h.push("User-Agent", user_agent);
    let (b3, traceparent) = trace_headers(session, request_id);
    h.push("b3", b3);
    h.push("traceparent", traceparent);
    h.push("x-opencode-client", "cli");
    let project =
        if user_agent.starts_with("opencode/latest/") || user_agent.starts_with("opencode/2.") {
            opencode_project_2x()
        } else {
            "global"
        };
    h.push("x-opencode-project", project);
    if let Some(session) = session {
        // 2.6.6 sends the same id in four headers; the gate checks that the
        // aliases agree.
        h.push("x-opencode-session", session);
        h.push("x-opencode-session-id", session);
        h.push("x-session-affinity", session);
        h.push("x-session-id", session);
    }
    h.push("Connection", "keep-alive");
    h.push("Accept", "*/*");
    h.push("Host", host);
    h.push("Accept-Encoding", "gzip, deflate, br, zstd");
    h.push("Content-Length", content_length.to_string());
    h
}

/// The complete request head for one chat-completions upload. The body is
/// written by the caller; it is never copied into this buffer.
pub fn opencode_request_head(
    host: &str,
    user_agent: &str,
    request_id: Option<&str>,
    session: Option<&str>,
    content_length: usize,
    content_encoding: Option<&str>,
) -> io::Result<Vec<u8>> {
    let headers = opencode_cli_headers(
        host,
        user_agent,
        request_id,
        session,
        content_length,
        content_encoding,
    );
    request_head_bytes("POST", CHAT_COMPLETIONS_PATH, &headers)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_head_has_exact_order_and_case() {
        let head = opencode_request_head(
            "opencode.ai",
            "opencode/latest/2.6.6/cli",
            Some("msg_07ae79ef2001TxdS46fhvjmi2V"),
            Some("ses_f8518614fffebuELtjHJdDG6X3"),
            2,
            Some("gzip"),
        )
        .unwrap();
        let text = String::from_utf8(head).unwrap();
        let mut lines = text.split("\r\n");
        assert_eq!(
            lines.next(),
            Some("POST /inference/openai/v1/chat/completions HTTP/1.1")
        );
        assert_eq!(lines.next(), Some("Authorization: Bearer public"));
        assert_eq!(lines.next(), Some("Content-Encoding: gzip"));
        assert_eq!(lines.next(), Some("Content-Type: application/json"));
        assert_eq!(lines.next(), Some("User-Agent: opencode/latest/2.6.6/cli"));
        let b3 = lines.next().expect("b3 header");
        let traceparent = lines.next().expect("traceparent header");
        assert_eq!(
            lines.next(),
            Some("x-opencode-client: cli")
        );
        assert_eq!(
            lines.next(),
            Some(
                format!("x-opencode-project: {}", opencode_project_2x()).as_str()
            )
        );
        for name in [
            "x-opencode-session",
            "x-opencode-session-id",
            "x-session-affinity",
            "x-session-id",
        ] {
            assert_eq!(
                lines.next(),
                Some(format!("{name}: ses_f8518614fffebuELtjHJdDG6X3").as_str())
            );
        }
        assert_eq!(lines.next(), Some("Connection: keep-alive"));
        assert_eq!(lines.next(), Some("Accept: */*"));
        assert_eq!(lines.next(), Some("Host: opencode.ai"));
        assert_eq!(
            lines.next(),
            Some("Accept-Encoding: gzip, deflate, br, zstd")
        );
        assert_eq!(lines.next(), Some("Content-Length: 2"));
        assert_eq!(lines.next(), Some(""));

        let b3 = b3.strip_prefix("b3: ").expect("b3 value");
        let traceparent = traceparent.strip_prefix("traceparent: ").expect("traceparent value");
        let b3_parts: Vec<&str> = b3.split('-').collect();
        assert_eq!(b3_parts.len(), 4);
        assert_eq!(b3_parts[0].len(), 32);
        assert_eq!(b3_parts[1].len(), 16);
        assert_eq!(b3_parts[2], "1");
        assert_eq!(b3_parts[3].len(), 16);
        let tp_parts: Vec<&str> = traceparent.split('-').collect();
        assert_eq!(tp_parts, vec!["00", b3_parts[0], b3_parts[1], "01"]);
    }

    #[test]
    fn optional_identity_headers_are_omitted_not_invented() {
        let h = opencode_cli_headers("opencode.ai", "ua", None, None, 2, None);
        assert!(h.get("x-opencode-request").is_none());
        assert!(h.get("x-opencode-session").is_none());
        assert!(h.get("x-opencode-session-id").is_none());
        // Order of the remaining fields is untouched.
        let names: Vec<&str> = h.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(
            names,
            vec![
                "Authorization",
                "Content-Type",
                "User-Agent",
                "b3",
                "traceparent",
                "x-opencode-client",
                "x-opencode-project",
                "Connection",
                "Accept",
                "Host",
                "Accept-Encoding",
                "Content-Length",
            ]
        );
    }

    #[test]
    fn gzip_body_is_decodable_and_sets_the_official_header_order() {
        let (body, encoding) = encode_gate_body(br#"{"model":"m","messages":[]}"#);
        assert_eq!(encoding, Some("gzip"));
        let mut decoder = flate2::read::GzDecoder::new(body.as_ref());
        let mut plain = Vec::new();
        std::io::Read::read_to_end(&mut decoder, &mut plain).unwrap();
        assert_eq!(plain, br#"{"model":"m","messages":[]}"#);
        let h = opencode_cli_headers("opencode.ai", "ua", None, None, body.len(), encoding);
        let names: Vec<&str> = h.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(names[..3], ["Authorization", "Content-Encoding", "Content-Type"]);
        let length = body.len().to_string();
        assert_eq!(h.get("Content-Length"), Some(length.as_str()));
    }

    #[test]
    fn capture_whitelists_and_maps_alias() {
        let mut inbound = Headers::new();
        inbound.push("X-Session-Affinity", "ses_alias");
        inbound.push("x-opencode-project", "global");
        inbound.push("Cookie", "secret");
        inbound.push("x-opencode-client", "   ");
        let kept = capture_client_headers(&inbound).unwrap();
        assert_eq!(kept.get("x-opencode-session"), Some("ses_alias"));
        assert_eq!(kept.get("x-opencode-project"), Some("global"));
        assert!(kept.get("Cookie").is_none());
        assert!(kept.get("x-opencode-client").is_none());
        assert_eq!(client_session(&kept), Some("ses_alias"));
    }
    #[test]
    fn project_hash_matches_sha1_of_the_canonical_directory() {
        assert_eq!(
            opencode_project_2x(),
            "bf309ff466f7bcd6b1ca4751d16d42627dbac2ee"
        );
    }

    #[test]
    fn two_x_project_hash_follows_the_ua_generation() {
        let h = opencode_cli_headers(
            "opencode.ai",
            "opencode/latest/2.6.6/cli",
            Some("msg_000000000000AAAAAAAAAAAAAA"),
            Some("ses_000000000000AAAAAAAAAAAAAA"),
            2,
            None,
        );
        assert_eq!(h.get("x-opencode-project"), Some(opencode_project_2x()));
        assert_eq!(h.get("x-session-affinity"), h.get("x-opencode-session"));
        assert_eq!(h.get("x-session-id"), h.get("x-opencode-session"));
        let old =
            opencode_cli_headers("opencode.ai", "opencode/1.19.6 ai-sdk", None, None, 2, None);
        assert_eq!(old.get("x-opencode-project"), Some("global"));
    }
}
