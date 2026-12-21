//! rr-gate: the request-shape and transport rules of the opencode free tier.
//!
//! Four concerns, kept independent so each can be tested without a network:
//! canonical body shaping, the `ses_*` identity formula, upstream refusal
//! classification, and the TLS transport boundary.

pub mod canon;
pub mod classify;
pub mod client;
pub mod headers;
pub mod probe;
pub mod session;
pub mod shape;
pub mod transport;

pub use canon::{
    break_canon_marker_in_text, break_canon_marker_outside_system, canon_env_block,
    canon_env_block_now, canonicalize_body, gate_probe_body, gate_probe_body_with,
    gate_probe_tools, gated_shape_complete, has_canonical_head, is_gated_free_model,
    is_title_prompt, is_title_turn, with_canonical_system, CANON_SYSTEM_MARKER,
    GATE_TOOL_NAMES, LEGACY_TITLE_SYSTEM_PREFIX, TITLE_SYSTEM_PREFIX,
};
pub use classify::{
    classify, classify_response, is_free_usage_limit, parse_retry_after_secs, Classified, Refusal,
    QUOTA_WALL_MIN_RA, SHORT_WINDOW_MAX_RA,
};
pub use client::{GateBody, GateClient, GateRequest, GateResponse, GateTimeouts, MAX_ERROR_PEEK};
pub use headers::{
    capture_client_headers, client_session, encode_gate_body, opencode_cli_headers,
    opencode_project_2x, opencode_request_head, CHAT_COMPLETIONS_PATH, CHAT_COMPLETIONS_PATH_2X,
    OPENCODE_HEADER_ALLOW, OPENCODE_PROJECT_DIRECTORY, OPENCODE_UA_2X, OPENCODE_UA_CANDIDATES,
    SESSION_HEADER_ALIASES,
};
pub use probe::{probe_lane, LaneProbe, PROBE_PEEK_BYTES};
pub use session::{identifier, identifier_hex12, mint_cli_id, mint_session};
pub use shape::{CliHelloCustomizer, HelloCapture};
pub use transport::{
    AsyncIo, BoxedStream, ConnectTarget, ShapedRustlsTransport, TlsInfo, TlsStream, TlsTransport,
    TransportStream,
};

pub const CRATE: &str = "rr-gate";
