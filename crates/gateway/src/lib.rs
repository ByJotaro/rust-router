//! rr-gateway: OpenAI-compatible gateway for the Rust rewrite.
//!
//! The crate owns the client-facing contract only: model routing, retries and
//! redirects, SSE framing, tool-call relay semantics, the four-level ledger
//! and the shared gate-error taxonomy. Provider egress shaping lives in the
//! gate transport and pool crates.

pub mod bypass;
pub mod bypass_sweep;
pub mod combos;
pub mod config_edit;
pub mod deepai;
pub mod error;
pub mod ledger;
pub mod mock;
pub mod pool_client;
pub mod provider_input;
pub mod router;
pub mod server;
pub mod store_ledger;
pub mod stream;
pub mod tools;
pub mod ui_api;

pub use error::GatewayError;
pub use ledger::{JsonlLedger, Ledger, MemoryLedger, NoopLedger, Price, TeeLedger};
pub use pool_client::{PoolClient, PoolLane};
pub use router::{
    Config, ControlConfig, CostsConfig, PriceConfig, ProviderConfig, ResilienceConfig, Router,
    RoutingConfig, TelemetryConfig, UpstreamResponse, VirtualKeyConfig,
};
pub use server::Gateway;
pub use store_ledger::StoreLedger;
pub use stream::{relay_non_sse, relay_sse, RelayOptions, RelayOutcome, SseSink, Usage};

pub const CRATE: &str = "rr-gateway";
