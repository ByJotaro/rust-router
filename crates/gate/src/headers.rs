//! OpenCode CLI header set: exact wire order and case.
//!
//! Ported from `internal/route/opencode_headers.go` and the live request head
//! in `transport_cli.go`. The gate compares the head as bytes; this module is
//! the only place allowed to decide its order.

use std::io;

use rr_net::{request_head_bytes, Headers};

/// Headers forwarded verbatim from an inbound client request.
pub const OPENCODE_HEADER_ALLOW: &[&str] = &[
    "x-opencode-session",
    "x-opencode-session-id",
    "x-session-affinity",
    "x-session-id",
    "x-opencode-client",
    "x-opencode-project",
    "x-opencode-request",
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
/// Measured 2026-12-18 21:5xZ on route64: `opencode/latest/2.5.1/cli` and
/// `opencode/2.5.1/cli` were refused with 429 on full OMP bodies while the
/// 1.19.x generation answered 200 5/5; the gate rotates its preferred
/// generation during the day, so the gateway also walks `CANDIDATES` on a
/// refusal instead of pinning one magic string forever.
pub const OPENCODE_UA_2X: &str = "opencode/1.19.7 ai-sdk/provider-utils/4.0.23 runtime/bun/1.4.4";

/// Fallback identities tried in order when the gate answers 429.
pub const OPENCODE_UA_CANDIDATES: &[&str] = &[
    OPENCODE_UA_2X,
    "opencode/2.4.3/cli",
    "opencode/1.19.4 ai-sdk/provider-utils/4.0.23 runtime/bun/1.4.4",
    "opencode/1.19.6 ai-sdk/provider-utils/4.0.23 runtime/bun/1.4.4",
    "opencode/1.19.5 ai-sdk/provider-utils/4.0.23 runtime/bun/1.4.4",
    "opencode/1.20.0 ai-sdk/provider-utils/4.0.23 runtime/bun/1.4.4",
    "opencode/2.5.1/cli",
    "opencode/latest/2.5.1/cli",
];

/// opencode 2.x sends the project as a content hash, not "global"
/// (MITM capture 2026-12-02, v2.4.3).
pub const OPENCODE_PROJECT_2X: &str = "5c789beb2425090c1470cc3dd32ab8812966b00f";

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

/// Build the exact ordered header block the official CLI sends. Optional
/// request/session fields are omitted when absent (never invented here).
pub fn opencode_cli_headers(
    host: &str,
    user_agent: &str,
    request_id: Option<&str>,
    session: Option<&str>,
    content_length: usize,
) -> Headers {
    let mut h = Headers::with_capacity(13);
    h.push("Host", host);
    h.push("Authorization", "Bearer public");
    h.push("Content-Type", "application/json");
    h.push("User-Agent", user_agent);
    h.push("x-opencode-client", "cli");
    let project =
        if user_agent.starts_with("opencode/latest/") || user_agent.starts_with("opencode/2.") {
            OPENCODE_PROJECT_2X
        } else {
            "global"
        };
    h.push("x-opencode-project", project);
    if let Some(request_id) = request_id {
        h.push("x-opencode-request", request_id);
    }
    if let Some(session) = session {
        h.push("x-opencode-session", session);
        // The server checks BOTH session headers and they must agree.
        h.push("x-opencode-session-id", session);
    }
    h.push("Connection", "keep-alive");
    h.push("Accept", "*/*");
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
) -> io::Result<Vec<u8>> {
    let headers = opencode_cli_headers(host, user_agent, request_id, session, content_length);
    request_head_bytes("POST", CHAT_COMPLETIONS_PATH, &headers)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_head_has_exact_order_and_case() {
        let head = opencode_request_head(
            "opencode.ai",
            "opencode/1.19.6 ai-sdk/provider-utils/4.0.23 runtime/bun/1.4.4",
            Some("msg_07ae79ef2001TxdS46fhvjmi2V"),
            Some("ses_f8518614fffebuELtjHJdDG6X3"),
            2,
        )
        .unwrap();
        assert_eq!(
            String::from_utf8(head).unwrap(),
            "POST /inference/openai/v1/chat/completions HTTP/1.1\r\n\
             Host: opencode.ai\r\n\
             Authorization: Bearer public\r\n\
             Content-Type: application/json\r\n\
             User-Agent: opencode/1.19.6 ai-sdk/provider-utils/4.0.23 runtime/bun/1.4.4\r\n\
             x-opencode-client: cli\r\n\
             x-opencode-project: global\r\n\
             x-opencode-request: msg_07ae79ef2001TxdS46fhvjmi2V\r\n\
             x-opencode-session: ses_f8518614fffebuELtjHJdDG6X3\r\n\
             x-opencode-session-id: ses_f8518614fffebuELtjHJdDG6X3\r\n\
             Connection: keep-alive\r\n\
             Accept: */*\r\n\
             Accept-Encoding: gzip, deflate, br, zstd\r\n\
             Content-Length: 2\r\n\r\n"
        );
    }

    #[test]
    fn optional_identity_headers_are_omitted_not_invented() {
        let h = opencode_cli_headers("opencode.ai", "ua", None, None, 2);
        assert!(h.get("x-opencode-request").is_none());
        assert!(h.get("x-opencode-session").is_none());
        assert!(h.get("x-opencode-session-id").is_none());
        // Order of the remaining fields is untouched.
        let names: Vec<&str> = h.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(
            names,
            vec![
                "Host",
                "Authorization",
                "Content-Type",
                "User-Agent",
                "x-opencode-client",
                "x-opencode-project",
                "Connection",
                "Accept",
                "Accept-Encoding",
                "Content-Length",
            ]
        );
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
    fn two_x_project_hash_follows_the_ua_generation() {
        let h = opencode_cli_headers(
            "opencode.ai",
            "opencode/2.5.1/cli",
            Some("msg_000000000000AAAAAAAAAAAAAA"),
            Some("ses_000000000000AAAAAAAAAAAAAA"),
            2,
        );
        assert_eq!(h.get("x-opencode-project"), Some(OPENCODE_PROJECT_2X));
        let old = opencode_cli_headers("opencode.ai", "opencode/1.19.6 ai-sdk", None, None, 2);
        assert_eq!(old.get("x-opencode-project"), Some("global"));
    }
}
