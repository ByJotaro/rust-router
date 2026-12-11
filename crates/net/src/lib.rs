//! rr-net: ordered HTTP/1.1 wire control for the gate transport.
//!
//! The crate deliberately has no HTTP client abstraction: the gate must decide
//! every byte of the request head, keep the response streaming, and never let
//! a framework reorder headers or buffer a body.

pub mod body;
pub mod headers;
pub mod proxy;

pub use body::{body_kind, request_head_bytes, write_request_head, BodyKind, BodyReader};
pub use headers::{Header, Headers};
pub use proxy::{connect_via_proxy, read_response_head, ProxyTunnel, ResponseHead};

pub const CRATE: &str = "rr-net";
