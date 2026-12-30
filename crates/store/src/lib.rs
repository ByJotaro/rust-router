//! rr-store: configuration schemas, SQLite persistence, retention and the
//! read-only importer from the Go daemons.
//!
//! The crate is the single owner of:
//! - `config.yaml` shapes for `arouter` and `wrouter` (`config` module);
//! - the SQLite schema (`schema` module, applied by `Store::open`);
//! - 24 h detailed / 90 day aggregate retention (`Store::prune`);
//! - an idempotent one-shot import of Go `config.yaml` and `state.db`
//!   (`importer`, source opened read-only).

pub mod clock;
pub mod combo;
pub mod config;
pub mod control_store;
pub mod db;
pub mod importer;
pub mod schema;
pub mod secret;
pub mod wrouter;

pub use combo::{combo_steps_json, parse_combo_steps, ComboPreset, ComboStep};
pub use config::{ArouterConfig, ConfigError, WrouterConfig};
pub use control_store::SqliteControlStore;
pub use db::{
    lane_state_str, parse_lane_state, AccountRecord, EventRow, IdempotencyLookup,
    IdempotencyRecord, NewEvent, NewRequest, PruneReport, RequestQuery, RequestRow, Store,
    StoreError, UsageAggregate, UsageDayModelRow, UsageDayRow, UsageModelRow, UsageProviderRow,
    DETAILED_TTL_SECS, USAGE_TTL_DAYS,
};
pub use importer::{
    detect_go_config, import_go_config, import_go_state, GoConfig, GoConfigKind, ImportOptions,
    ImportReport,
};
pub use secret::{decrypt_secret, looks_encrypted};
pub use wrouter::{WrouterAccount, WrouterEndpoint, WrouterSettings, WrouterStore};
