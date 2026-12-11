//! rr-gateway: OpenAI-compatible gateway for the Rust rewrite.
//!
//! The crate owns the client-facing contract only: model routing, retries and
//! redirects, SSE framing, tool-call relay semantics, the four-level ledger
//! and the shared gate-error taxonomy. Provider egress shaping lives in the
//! gate transport and pool crates.

pub mod error;
pub mod ledger;
pub mod mock;
pub mod pool_client;
pub mod router;
pub mod store_ledger;
pub mod server;
pub mod stream;
pub mod tools;
pub mod ui_api;

pub use error::GatewayError;
pub use ledger::{JsonlLedger, Ledger, MemoryLedger, NoopLedger, TeeLedger};
pub use pool_client::{PoolClient, PoolLane};
pub use store_ledger::StoreLedger;
pub use router::{Config, ProviderConfig, Router, UpstreamResponse};
pub use server::Gateway;
pub use stream::{relay_non_sse, relay_sse, RelayOptions, RelayOutcome, SseSink, Usage};

pub const CRATE: &str = "rr-gateway";
