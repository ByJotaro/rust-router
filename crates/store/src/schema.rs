//! SQLite DDL for `rr-store`.
//!
//! One database holds the gateway journal, the 90-day usage rollup, current
//! lane/account state, the event journal, and idempotency responses. Timestamps
//! are RFC3339 UTC (`YYYY-MM-DDTHH:MM:SSZ`); money is integer USD cents; token
//! counts are raw integers.

pub const SCHEMA_VERSION: i64 = 2;

/// Control-plane tables. Applied by both [`crate::Store::open`] and
/// [`crate::SqliteControlStore::open`] so a control-only process can create
/// its own schema.
pub const CONTROL_SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS control_keys (
    id          TEXT PRIMARY KEY,
    key_hash    TEXT NOT NULL DEFAULT '',
    record_json TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_control_keys_hash
    ON control_keys(key_hash) WHERE key_hash <> '';

CREATE TABLE IF NOT EXISTS control_quota (
    key_id          TEXT    NOT NULL,
    day             TEXT    NOT NULL,
    requests        INTEGER NOT NULL DEFAULT 0,
    tokens_used     INTEGER NOT NULL DEFAULT 0,
    tokens_reserved INTEGER NOT NULL DEFAULT 0,
    inflight        INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (key_id, day)
);

CREATE TABLE IF NOT EXISTS control_global (
    day             TEXT PRIMARY KEY,
    requests        INTEGER NOT NULL DEFAULT 0,
    tokens_used     INTEGER NOT NULL DEFAULT 0,
    tokens_reserved INTEGER NOT NULL DEFAULT 0,
    inflight        INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS control_reservations (
    grant_id        TEXT PRIMARY KEY,
    key_id          TEXT    NOT NULL,
    day             TEXT    NOT NULL,
    requests        INTEGER NOT NULL,
    tokens_reserved INTEGER NOT NULL,
    created_ms      INTEGER NOT NULL,
    expires_ms      INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_control_reservations_expires
    ON control_reservations(expires_ms);

CREATE TABLE IF NOT EXISTS control_seq (
    name  TEXT PRIMARY KEY,
    value INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS control_idempotency (
    scope        TEXT    NOT NULL,
    idem_key     TEXT    NOT NULL,
    request_hash TEXT    NOT NULL,
    status       INTEGER NOT NULL,
    content_type TEXT    NOT NULL,
    response     BLOB    NOT NULL,
    created_ms   INTEGER NOT NULL,
    expires_ms   INTEGER NOT NULL,
    PRIMARY KEY (scope, idem_key)
);
CREATE INDEX IF NOT EXISTS idx_control_idempotency_expires
    ON control_idempotency(expires_ms);

CREATE TABLE IF NOT EXISTS control_breakers (
    provider   TEXT PRIMARY KEY,
    state_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS control_lockouts (
    model      TEXT PRIMARY KEY,
    state_json TEXT NOT NULL
);
"#;

pub const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS requests (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    ts                TEXT    NOT NULL,
    rid               TEXT    NOT NULL DEFAULT '',
    model             TEXT    NOT NULL DEFAULT '',
    requested_model   TEXT    NOT NULL DEFAULT '',
    provider          TEXT    NOT NULL DEFAULT '',
    account           TEXT    NOT NULL DEFAULT '',
    connection_id     TEXT    NOT NULL DEFAULT '',
    lane_id           TEXT    NOT NULL DEFAULT '',
    group64           TEXT    NOT NULL DEFAULT '',
    public_ip         TEXT    NOT NULL DEFAULT '',
    status            TEXT    NOT NULL DEFAULT '',
    http_status       INTEGER NOT NULL DEFAULT 0,
    error             TEXT    NOT NULL DEFAULT '',
    proxy             TEXT    NOT NULL DEFAULT '',
    method            TEXT    NOT NULL DEFAULT '',
    path              TEXT    NOT NULL DEFAULT '',
    duration_ms       INTEGER NOT NULL DEFAULT 0,
    waited_ms         INTEGER NOT NULL DEFAULT 0,
    attempts          INTEGER NOT NULL DEFAULT 0,
    retry_ms          INTEGER NOT NULL DEFAULT 0,
    prompt_tokens     INTEGER NOT NULL DEFAULT 0,
    completion_tokens INTEGER NOT NULL DEFAULT 0,
    cache_read        INTEGER NOT NULL DEFAULT 0,
    cache_write       INTEGER NOT NULL DEFAULT 0,
    reasoning         INTEGER NOT NULL DEFAULT 0,
    compressed        INTEGER NOT NULL DEFAULT 0,
    cost_cents        INTEGER NOT NULL DEFAULT 0,
    combo_name        TEXT    NOT NULL DEFAULT '',
    combo_step_id     TEXT    NOT NULL DEFAULT '',
    combo_path        TEXT    NOT NULL DEFAULT '[]',
    external_id       TEXT
);
CREATE INDEX IF NOT EXISTS idx_requests_ts      ON requests(ts);
CREATE INDEX IF NOT EXISTS idx_requests_rid     ON requests(rid);
CREATE INDEX IF NOT EXISTS idx_requests_model   ON requests(model);
CREATE INDEX IF NOT EXISTS idx_requests_status  ON requests(status);
CREATE UNIQUE INDEX IF NOT EXISTS idx_requests_external
    ON requests(external_id) WHERE external_id IS NOT NULL;

-- 90-day aggregate. `source` is part of the key so a Go-import can replace
-- its own rows without ever touching live counters:
--   live      -- one row per (day, provider, model, account), incremented
--   go-import -- folded from Go request_log by the importer
--   go-daily  -- fallback from Go daily_usage for days request_log lacks
CREATE TABLE IF NOT EXISTS usage (
    day               TEXT    NOT NULL,
    source            TEXT    NOT NULL DEFAULT 'live',
    provider          TEXT    NOT NULL DEFAULT '',
    model             TEXT    NOT NULL DEFAULT '',
    account           TEXT    NOT NULL DEFAULT '',
    requests          INTEGER NOT NULL DEFAULT 0,
    errors            INTEGER NOT NULL DEFAULT 0,
    prompt_tokens     INTEGER NOT NULL DEFAULT 0,
    completion_tokens INTEGER NOT NULL DEFAULT 0,
    cache_read        INTEGER NOT NULL DEFAULT 0,
    cache_write       INTEGER NOT NULL DEFAULT 0,
    reasoning         INTEGER NOT NULL DEFAULT 0,
    compressed        INTEGER NOT NULL DEFAULT 0,
    cost_cents        INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (day, source, provider, model, account)
);
CREATE INDEX IF NOT EXISTS idx_usage_day ON usage(day);

CREATE TABLE IF NOT EXISTS lanes (
    id          TEXT PRIMARY KEY,
    proxy       TEXT    NOT NULL DEFAULT '',
    public_ip   TEXT,
    group64     TEXT,
    state       TEXT    NOT NULL DEFAULT 'starting',
    score       REAL    NOT NULL DEFAULT 0,
    last_ok_ms  INTEGER,
    last_error  TEXT,
    epoch       INTEGER NOT NULL DEFAULT 0,
    updated_at  TEXT    NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS accounts (
    id          TEXT PRIMARY KEY,
    kind        TEXT    NOT NULL DEFAULT '',
    provider    TEXT    NOT NULL DEFAULT '',
    label       TEXT    NOT NULL DEFAULT '',
    key_hash    TEXT    NOT NULL DEFAULT '',
    secret_enc  TEXT    NOT NULL DEFAULT '',
    virtual_ip  TEXT    NOT NULL DEFAULT '',
    state       TEXT    NOT NULL DEFAULT 'active',
    meta_json   TEXT    NOT NULL DEFAULT '{}',
    external_id TEXT,
    created_at  TEXT    NOT NULL DEFAULT '',
    updated_at  TEXT    NOT NULL DEFAULT ''
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_accounts_external
    ON accounts(external_id) WHERE external_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS idx_accounts_key
    ON accounts(provider, key_hash) WHERE key_hash <> '';

CREATE TABLE IF NOT EXISTS events (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    ts          TEXT    NOT NULL,
    source      TEXT    NOT NULL DEFAULT '',
    kind        TEXT    NOT NULL DEFAULT '',
    seq         INTEGER NOT NULL DEFAULT 0,
    epoch       INTEGER NOT NULL DEFAULT 0,
    lane_id     TEXT    NOT NULL DEFAULT '',
    account_id  TEXT    NOT NULL DEFAULT '',
    data_json   TEXT    NOT NULL DEFAULT '{}',
    external_id TEXT
);
CREATE INDEX IF NOT EXISTS idx_events_ts   ON events(ts);
CREATE INDEX IF NOT EXISTS idx_events_kind ON events(kind);
CREATE UNIQUE INDEX IF NOT EXISTS idx_events_external
    ON events(external_id) WHERE external_id IS NOT NULL;

-- Panel combo editor: one row per named chain; `steps_json` stores the graph.
CREATE TABLE IF NOT EXISTS combo_presets (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    name        TEXT    NOT NULL UNIQUE,
    model       TEXT    NOT NULL DEFAULT '',
    steps_json  TEXT    NOT NULL DEFAULT '[]',
    created_at  TEXT    NOT NULL DEFAULT '',
    updated_at  TEXT    NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS idempotency (
    idem_key     TEXT PRIMARY KEY,
    request_hash TEXT    NOT NULL,
    status       INTEGER NOT NULL DEFAULT 200,
    content_type TEXT    NOT NULL DEFAULT 'application/json',
    response     BLOB    NOT NULL,
    created_at   INTEGER NOT NULL,
    expires_at   INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_idempotency_expires ON idempotency(expires_at);
"#;
