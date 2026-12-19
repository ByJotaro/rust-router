//! SQLite store: journal, usage rollup, lane/account state, events,
//! idempotency, and retention.

use std::path::{Path, PathBuf};
use std::time::Duration;

use rr_common::{Lane, LaneState};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::clock::{
    day_from_ts, day_from_unix_s, normalize_z, now_ms, now_rfc3339, now_s, rfc3339_from_unix_s,
    unix_ms_from_ts, DAY_SECS,
};
use crate::schema::{SCHEMA, SCHEMA_VERSION};

/// Detailed rows (requests + events) live this long.
pub const DETAILED_TTL_SECS: i64 = DAY_SECS;
/// Daily usage aggregates live this long.
pub const USAGE_TTL_DAYS: i64 = 90;

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("sqlite: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("json: {0}")]
    Json(#[from] serde_json::Error),
    #[error("invalid timestamp (want YYYY-MM-DDTHH:MM:SSZ): {0}")]
    Timestamp(String),
    #[error("idempotency key already used with a different request body")]
    IdempotencyConflict,
    #[error("database schema version {found} is newer than supported {supported}")]
    SchemaVersion { found: i64, supported: i64 },
    #[error("config: {0}")]
    Config(#[from] crate::config::ConfigError),
}

pub type Result<T, E = StoreError> = std::result::Result<T, E>;

#[derive(Debug, Clone, Default)]
pub struct NewRequest {
    pub ts: Option<String>,
    pub rid: String,
    pub model: String,
    pub requested_model: String,
    pub provider: String,
    pub account: String,
    pub connection_id: String,
    pub lane_id: String,
    pub group64: String,
    pub public_ip: String,
    pub status: String,
    pub http_status: i64,
    pub error: String,
    pub proxy: String,
    pub method: String,
    pub path: String,
    pub duration_ms: i64,
    pub waited_ms: i64,
    pub attempts: i64,
    pub retry_ms: i64,
    pub ttfb_ms: i64,
    pub prompt_tokens: i64,
    pub completion_tokens: i64,
    pub cache_read: i64,
    pub cache_write: i64,
    pub reasoning: i64,
    pub compressed: i64,
    pub cost_cents: i64,
    pub combo_name: String,
    pub combo_step_id: String,
    pub combo_path: Vec<String>,
    pub external_id: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RequestRow {
    pub id: i64,
    pub ts: String,
    pub rid: String,
    pub model: String,
    pub requested_model: String,
    pub provider: String,
    pub account: String,
    pub connection_id: String,
    pub lane_id: String,
    pub group64: String,
    pub public_ip: String,
    pub status: String,
    pub http_status: i64,
    pub error: String,
    pub proxy: String,
    pub method: String,
    pub path: String,
    pub duration_ms: i64,
    pub waited_ms: i64,
    pub attempts: i64,
    pub retry_ms: i64,
    pub ttfb_ms: i64,
    pub prompt_tokens: i64,
    pub completion_tokens: i64,
    pub cache_read: i64,
    pub cache_write: i64,
    pub reasoning: i64,
    pub compressed: i64,
    pub cost_cents: i64,
    pub combo_name: String,
    pub combo_step_id: String,
    pub combo_path: Vec<String>,
    pub external_id: Option<String>,
}

/// One aggregate row for the 90-day `usage` table (source is supplied by the
/// caller: `live`, `go-import`, `go-daily`).
#[derive(Debug, Clone, Default)]
pub struct UsageAggregate {
    pub day: String,
    pub provider: String,
    pub model: String,
    pub account: String,
    pub requests: i64,
    pub errors: i64,
    pub prompt_tokens: i64,
    pub completion_tokens: i64,
    pub cache_read: i64,
    pub cache_write: i64,
    pub reasoning: i64,
    pub compressed: i64,
    pub cost_cents: i64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UsageDayRow {
    pub day: String,
    pub requests: i64,
    pub errors: i64,
    pub prompt_tokens: i64,
    pub completion_tokens: i64,
    pub cache_read: i64,
    pub cache_write: i64,
    pub reasoning: i64,
    pub compressed: i64,
    pub cost_cents: i64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UsageModelRow {
    pub model: String,
    pub provider: String,
    pub requests: i64,
    pub errors: i64,
    pub prompt_tokens: i64,
    pub completion_tokens: i64,
    pub cache_read: i64,
    pub cache_write: i64,
    pub reasoning: i64,
    pub total_tokens: i64,
    /// Newest day this model saw traffic in the window (`YYYY-MM-DD`).
    pub last_used: String,
    pub cost_cents: i64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UsageProviderRow {
    pub provider: String,
    pub requests: i64,
    pub errors: i64,
    pub prompt_tokens: i64,
    pub completion_tokens: i64,
    pub cache_read: i64,
    pub cache_write: i64,
    pub reasoning: i64,
    pub total_tokens: i64,
    /// Newest day this provider saw traffic in the window (`YYYY-MM-DD`).
    pub last_used: String,
    pub cost_cents: i64,
}

/// One day of usage for one (provider, model) pair: the per-model/day series
/// behind the analytics screen. `usage` stores only the aggregate slice, so
/// this is a grouped read, not a request-log scan.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UsageDayModelRow {
    pub day: String,
    pub provider: String,
    pub model: String,
    pub requests: i64,
    pub errors: i64,
    pub prompt_tokens: i64,
    pub completion_tokens: i64,
    pub cache_read: i64,
    pub cache_write: i64,
    pub reasoning: i64,
    pub cost_cents: i64,
}

/// Filter/pagination contract for the request journal screen.
#[derive(Debug, Clone, Default)]
pub struct RequestQuery {
    pub limit: u32,
    pub offset: u32,
    /// Exact downstream model id when non-empty.
    pub model: String,
    /// Exact status word (`ok`/`error`) when non-empty.
    pub status: String,
    /// Lower time bound: RFC3339, `YYYY-MM-DD`, or unix ms/seconds.
    pub since: Option<String>,
    /// Free-text LIKE over model/requested_model/provider/rid/status/error.
    pub q: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AccountRecord {
    pub id: String,
    pub kind: String,
    pub provider: String,
    pub label: String,
    pub key_hash: String,
    /// Ciphertext (`enc:v1:`) only; never a plaintext secret.
    pub secret_enc: String,
    pub virtual_ip: String,
    pub state: String,
    pub meta_json: String,
    pub external_id: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, Default)]
pub struct NewEvent {
    pub ts: Option<String>,
    pub source: String,
    pub kind: String,
    pub seq: u64,
    pub epoch: u64,
    pub lane_id: String,
    pub account_id: String,
    pub data: serde_json::Value,
    pub external_id: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct EventRow {
    pub id: i64,
    pub ts: String,
    pub source: String,
    pub kind: String,
    pub seq: u64,
    pub epoch: u64,
    pub lane_id: String,
    pub account_id: String,
    pub data: serde_json::Value,
}

#[derive(Debug, Clone)]
pub struct IdempotencyRecord {
    pub key: String,
    pub request_hash: String,
    pub status: u16,
    pub content_type: String,
    pub response: Vec<u8>,
    pub created_at: i64,
    pub expires_at: i64,
}

#[derive(Debug, Clone)]
pub enum IdempotencyLookup {
    Miss,
    Hit(IdempotencyRecord),
    Conflict(IdempotencyRecord),
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PruneReport {
    pub requests_deleted: i64,
    pub events_deleted: i64,
    pub usage_days_deleted: i64,
    pub idempotency_deleted: i64,
}

/// SQLite handle for one process. `Connection` is `!Sync`; wrap the store in
/// a mutex/actor at the process boundary (single-writer gateway policy).
pub struct Store {
    conn: Connection,
    path: Option<PathBuf>,
    readonly: bool,
}

impl Store {
    /// Open (creating if needed) a file database with WAL and a single short
    /// busy timeout. Schema migration is idempotent.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        let conn = Connection::open(&path)?;
        conn.busy_timeout(Duration::from_secs(5))?;
        let _: String = conn.query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        conn.pragma_update(None, "foreign_keys", true)?;
        conn.pragma_update(None, "temp_store", "MEMORY")?;
        let s = Self {
            conn,
            path: Some(path),
            readonly: false,
        };
        s.migrate()?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if let Some(p) = &s.path {
                let _ = std::fs::set_permissions(p, std::fs::Permissions::from_mode(0o600));
            }
        }
        Ok(s)
    }

    /// In-memory database for tests and ephemeral tooling.
    pub fn open_in_memory() -> Result<Self> {
        let conn = Connection::open_in_memory()?;
        conn.busy_timeout(Duration::from_secs(5))?;
        conn.pragma_update(None, "foreign_keys", true)?;
        let s = Self {
            conn,
            path: None,
            readonly: false,
        };
        s.migrate()?;
        Ok(s)
    }

    /// Read-only view of a Go `state.db` copy. Never migrates. The connection
    /// cannot write even if a query accidentally tries.
    pub fn open_readonly(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        let conn = Connection::open_with_flags(
            &path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        conn.busy_timeout(Duration::from_secs(5))?;
        Ok(Self {
            conn,
            path: Some(path),
            readonly: true,
        })
    }

    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    pub fn is_readonly(&self) -> bool {
        self.readonly
    }

    pub fn conn(&self) -> &Connection {
        &self.conn
    }

    fn migrate(&self) -> Result<()> {
        let version: i64 = self
            .conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))?;
        if version > SCHEMA_VERSION {
            return Err(StoreError::SchemaVersion {
                found: version,
                supported: SCHEMA_VERSION,
            });
        }
        self.conn.execute_batch(SCHEMA)?;
        self.conn.execute_batch(crate::schema::CONTROL_SCHEMA)?;
        let has_ttfb: bool = self
            .conn
            .prepare("PRAGMA table_info(requests)")?
            .query_map([], |row| row.get::<_, String>(1))?
            .filter_map(|name| name.ok())
            .any(|name| name == "ttfb_ms");
        if !has_ttfb {
            self.conn.execute_batch(
                "ALTER TABLE requests ADD COLUMN ttfb_ms INTEGER NOT NULL DEFAULT 0",
            )?;
        }
        if version < SCHEMA_VERSION {
            self.conn
                .pragma_update(None, "user_version", SCHEMA_VERSION)?;
        }
        Ok(())
    }

    pub fn schema_version(&self) -> Result<i64> {
        Ok(self
            .conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))?)
    }

    /// Append one completed request and fold it into the live usage rollup in
    /// one transaction. Returns the new `requests.id`.
    pub fn record_request(&self, r: &NewRequest) -> Result<i64> {
        let ts = self.canonical_ts(r.ts.as_deref())?;
        let day = day_from_ts(&ts).ok_or_else(|| StoreError::Timestamp(ts.clone()))?;
        let combo = serde_json::to_string(&r.combo_path)?;
        let tx = self.conn.unchecked_transaction()?;
        tx.execute(
            r#"INSERT INTO requests(ts, rid, model, requested_model, provider, account,
                    connection_id, lane_id, group64, public_ip, status, http_status, error, proxy, method, path,
                    duration_ms, waited_ms, attempts, retry_ms, ttfb_ms, prompt_tokens, completion_tokens,
                    cache_read, cache_write, reasoning, compressed, cost_cents, combo_name,
                    combo_step_id, combo_path, external_id)
               VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)"#,
            params![
                ts,
                r.rid,
                r.model,
                r.requested_model,
                r.provider,
                r.account,
                r.connection_id,
                r.lane_id,
                r.group64,
                r.public_ip,
                r.status,
                r.http_status,
                r.error,
                r.proxy,
                r.method,
                r.path,
                r.duration_ms,
                r.waited_ms,
                r.attempts,
                r.retry_ms,
                r.ttfb_ms,
                r.prompt_tokens,
                r.completion_tokens,
                r.cache_read,
                r.cache_write,
                r.reasoning,
                r.compressed,
                r.cost_cents,
                r.combo_name,
                r.combo_step_id,
                combo,
                r.external_id,
            ],
        )?;
        let id = tx.last_insert_rowid();
        upsert_usage_live(&tx, &day, r)?;
        tx.commit()?;
        Ok(id)
    }

    /// Insert a detailed request if its `external_id` has not been imported
    /// before. Returns `true` when a row was inserted. Used by the importer.
    pub fn insert_imported_request(&self, r: &NewRequest) -> Result<bool> {
        let ts = self.canonical_ts(r.ts.as_deref())?;
        let combo = serde_json::to_string(&r.combo_path)?;
        let changed = self.conn.execute(
            r#"INSERT OR IGNORE INTO requests(ts, rid, model, requested_model, provider, account,
                    connection_id, lane_id, group64, public_ip, status, http_status, error, proxy, method, path,
                    duration_ms, waited_ms, attempts, retry_ms, ttfb_ms, prompt_tokens, completion_tokens,
                    cache_read, cache_write, reasoning, compressed, cost_cents, combo_name,
                    combo_step_id, combo_path, external_id)
               VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)"#,
            params![
                ts,
                r.rid,
                r.model,
                r.requested_model,
                r.provider,
                r.account,
                r.connection_id,
                r.lane_id,
                r.group64,
                r.public_ip,
                r.status,
                r.http_status,
                r.error,
                r.proxy,
                r.method,
                r.path,
                r.duration_ms,
                r.waited_ms,
                r.attempts,
                r.retry_ms,
                r.ttfb_ms,
                r.prompt_tokens,
                r.completion_tokens,
                r.cache_read,
                r.cache_write,
                r.reasoning,
                r.compressed,
                r.cost_cents,
                r.combo_name,
                r.combo_step_id,
                combo,
                r.external_id,
            ],
        )?;
        Ok(changed == 1)
    }

    /// Replace all rows of one aggregate source (`go-import`, `go-daily`).
    /// Live rows are never touched. Rerunning an import is therefore
    /// idempotent.
    pub fn replace_usage_source(&self, source: &str, rows: &[UsageAggregate]) -> Result<usize> {
        let tx = self.conn.unchecked_transaction()?;
        tx.execute("DELETE FROM usage WHERE source=?", params![source])?;
        let mut n = 0usize;
        {
            let mut stmt = tx.prepare(
                r#"INSERT INTO usage(day, source, provider, model, account, requests, errors,
                        prompt_tokens, completion_tokens, cache_read, cache_write, reasoning,
                        compressed, cost_cents)
                   VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                   ON CONFLICT(day, source, provider, model, account) DO UPDATE SET
                     requests=excluded.requests, errors=excluded.errors,
                     prompt_tokens=excluded.prompt_tokens,
                     completion_tokens=excluded.completion_tokens,
                     cache_read=excluded.cache_read, cache_write=excluded.cache_write,
                     reasoning=excluded.reasoning, compressed=excluded.compressed,
                     cost_cents=excluded.cost_cents"#,
            )?;
            for r in rows {
                n += stmt.execute(params![
                    r.day,
                    source,
                    r.provider,
                    r.model,
                    r.account,
                    r.requests,
                    r.errors,
                    r.prompt_tokens,
                    r.completion_tokens,
                    r.cache_read,
                    r.cache_write,
                    r.reasoning,
                    r.compressed,
                    r.cost_cents,
                ])?;
            }
        }
        tx.commit()?;
        Ok(n)
    }

    pub fn request_logs(&self, limit: u32) -> Result<Vec<RequestRow>> {
        let limit = clamp_limit(limit);
        let mut stmt = self.conn.prepare(&format!(
            "SELECT {REQUEST_COLS} FROM requests ORDER BY id DESC LIMIT ?"
        ))?;
        let rows = stmt.query_map(params![limit], map_request)?;
        rows.collect::<std::result::Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    pub fn request_by_id(&self, id: i64) -> Result<Option<RequestRow>> {
        let mut stmt = self
            .conn
            .prepare(&format!("SELECT {REQUEST_COLS} FROM requests WHERE id=?"))?;
        Ok(stmt.query_row(params![id], map_request).optional()?)
    }

    /// Search model / requested_model / provider / rid / status / error /
    /// http_status, newest first, with an optional keyset cursor.
    pub fn search_requests(
        &self,
        query: &str,
        limit: u32,
        before_id: Option<i64>,
    ) -> Result<Vec<RequestRow>> {
        let limit = clamp_limit(limit);
        let pat = format!("%{}%", escape_like(query));
        let base = format!(
            "SELECT {REQUEST_COLS} FROM requests WHERE (
                 model LIKE ?1 ESCAPE '\\' COLLATE NOCASE
              OR requested_model LIKE ?1 ESCAPE '\\' COLLATE NOCASE
              OR provider LIKE ?1 ESCAPE '\\' COLLATE NOCASE
              OR rid LIKE ?1 ESCAPE '\\' COLLATE NOCASE
              OR status LIKE ?1 ESCAPE '\\' COLLATE NOCASE
              OR error LIKE ?1 ESCAPE '\\' COLLATE NOCASE
              OR CAST(http_status AS TEXT) LIKE ?1 ESCAPE '\\')"
        );
        let mut stmt;
        let rows;
        if let Some(before) = before_id {
            stmt = self
                .conn
                .prepare(&format!("{base} AND id < ?2 ORDER BY id DESC LIMIT ?3"))?;
            rows = stmt.query_map(params![pat, before, limit], map_request)?;
        } else {
            stmt = self
                .conn
                .prepare(&format!("{base} ORDER BY id DESC LIMIT ?2"))?;
            rows = stmt.query_map(params![pat, limit], map_request)?;
        }
        rows.collect::<std::result::Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    /// `(total, errors)` over the newest `limit` rows.
    pub fn request_stats(&self, limit: u32) -> Result<(i64, i64)> {
        let limit = clamp_limit(limit);
        Ok(self.conn.query_row(
            "SELECT COUNT(*), COALESCE(SUM(CASE WHEN status='error' THEN 1 ELSE 0 END),0)
             FROM (SELECT status FROM requests ORDER BY id DESC LIMIT ?)",
            params![limit],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?)
    }

    /// Filtered, paginated journal read for the operator screen. Empty
    /// filters mean "all rows"; `q` is a case-insensitive LIKE over the
    /// identity columns, matching the Go `LogsByQuery` contract.
    pub fn query_requests(&self, query: &RequestQuery) -> Result<Vec<RequestRow>> {
        use rusqlite::types::Value;
        let limit = query.limit.clamp(1, 5000) as i64;
        let offset = i64::from(query.offset.min(10_000_000));
        let mut sql = format!("SELECT {REQUEST_COLS} FROM requests WHERE 1=1");
        let mut args: Vec<Value> = Vec::new();
        let model = query.model.trim();
        if !model.is_empty() {
            // A client may filter by the exact id it sent (`provider/model`)
            // while the row stores the resolved upstream id in `model`.
            sql.push_str(" AND (model = ? OR requested_model = ?)");
            args.push(Value::Text(model.to_string()));
            args.push(Value::Text(model.to_string()));
        }
        let status = query.status.trim();
        if !status.is_empty() {
            sql.push_str(" AND status = ?");
            args.push(Value::Text(status.to_string()));
        }
        if let Some(since) = query
            .since
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            sql.push_str(" AND ts >= ?");
            args.push(Value::Text(normalize_since(since)?));
        }
        let q = query.q.trim();
        if !q.is_empty() {
            let pat = format!("%{}%", escape_like(q));
            sql.push_str(
                " AND (model LIKE ? ESCAPE '\\' COLLATE NOCASE
                   OR requested_model LIKE ? ESCAPE '\\' COLLATE NOCASE
                   OR provider LIKE ? ESCAPE '\\' COLLATE NOCASE
                   OR rid LIKE ? ESCAPE '\\' COLLATE NOCASE
                   OR status LIKE ? ESCAPE '\\' COLLATE NOCASE
                   OR error LIKE ? ESCAPE '\\' COLLATE NOCASE)",
            );
            for _ in 0..6 {
                args.push(Value::Text(pat.clone()));
            }
        }
        sql.push_str(" ORDER BY id DESC LIMIT ? OFFSET ?");
        args.push(Value::Integer(limit));
        args.push(Value::Integer(offset));
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(rusqlite::params_from_iter(args.iter()), map_request)?;
        rows.collect::<std::result::Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    /// Newest `limit` journal rows, oldest first: the export order Go uses so
    /// a spreadsheet/diff sees chronological rows.
    pub fn export_requests(&self, limit: u32) -> Result<Vec<RequestRow>> {
        let limit = clamp_limit(limit);
        let mut stmt = self.conn.prepare(&format!(
            "SELECT {REQUEST_COLS} FROM (
                 SELECT {REQUEST_COLS} FROM requests ORDER BY id DESC LIMIT ?
             ) ORDER BY id ASC"
        ))?;
        let rows = stmt.query_map(params![limit], map_request)?;
        rows.collect::<std::result::Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    /// Egress/proxy event rows (newest first). The Rust store keeps pool and
    /// gateway events in one `events` table; `source='proxy'`/`egress` and
    /// `proxy*`/`egress*` kinds are the normalized egress stream.
    pub fn egress_events(&self, limit: u32, since: Option<&str>) -> Result<Vec<EventRow>> {
        let limit = clamp_limit(limit);
        let mut sql = String::from(
            "SELECT id, ts, source, kind, seq, epoch, lane_id, account_id, data_json
             FROM events WHERE (source IN ('proxy', 'egress')
                OR kind LIKE 'proxy%' OR kind LIKE 'egress%')",
        );
        let since = since
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(normalize_since)
            .transpose()?;
        if since.is_some() {
            sql.push_str(" AND ts >= ?");
        }
        sql.push_str(" ORDER BY id DESC LIMIT ?");
        let mut stmt = self.conn.prepare(&sql)?;
        let rows: Vec<Result<EventRow, rusqlite::Error>> = match since {
            Some(since) => stmt.query_map(params![since, limit], map_event)?.collect(),
            None => stmt.query_map(params![limit], map_event)?.collect(),
        };
        let mut rows: Vec<EventRow> = rows.into_iter().collect::<Result<_, _>>()?;
        rows.reverse();
        Ok(rows)
    }

    /// Clear the egress event stream; never touches gateway log events.
    pub fn clear_egress_events(&self) -> Result<i64> {
        Ok(self.conn.execute(
            "DELETE FROM events WHERE source IN ('proxy', 'egress')
                OR kind LIKE 'proxy%' OR kind LIKE 'egress%'",
            [],
        )? as i64)
    }

    pub fn clear_requests(&self) -> Result<i64> {
        Ok(self.conn.execute("DELETE FROM requests", [])? as i64)
    }

    /// Daily usage series (all sources), oldest first.
    pub fn usage_days(&self, days: u32) -> Result<Vec<UsageDayRow>> {
        let start = usage_start_day(days);
        let mut stmt = self.conn.prepare(
            "SELECT day, SUM(requests), SUM(errors), SUM(prompt_tokens),
                    SUM(completion_tokens), SUM(cache_read), SUM(cache_write),
                    SUM(reasoning), SUM(compressed), SUM(cost_cents)
             FROM usage WHERE day >= ? GROUP BY day ORDER BY day",
        )?;
        let rows = stmt.query_map(params![start], |r| {
            Ok(UsageDayRow {
                day: r.get(0)?,
                requests: r.get(1)?,
                errors: r.get(2)?,
                prompt_tokens: r.get(3)?,
                completion_tokens: r.get(4)?,
                cache_read: r.get(5)?,
                cache_write: r.get(6)?,
                reasoning: r.get(7)?,
                compressed: r.get(8)?,
                cost_cents: r.get(9)?,
            })
        })?;
        rows.collect::<std::result::Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    pub fn usage_totals(&self, days: u32) -> Result<UsageDayRow> {
        let start = usage_start_day(days);
        Ok(self.conn.query_row(
            "SELECT COALESCE(SUM(requests),0), COALESCE(SUM(errors),0),
                    COALESCE(SUM(prompt_tokens),0), COALESCE(SUM(completion_tokens),0),
                    COALESCE(SUM(cache_read),0), COALESCE(SUM(cache_write),0),
                    COALESCE(SUM(reasoning),0), COALESCE(SUM(compressed),0),
                    COALESCE(SUM(cost_cents),0)
             FROM usage WHERE day >= ?",
            params![start],
            |r| {
                Ok(UsageDayRow {
                    day: String::new(),
                    requests: r.get(0)?,
                    errors: r.get(1)?,
                    prompt_tokens: r.get(2)?,
                    completion_tokens: r.get(3)?,
                    cache_read: r.get(4)?,
                    cache_write: r.get(5)?,
                    reasoning: r.get(6)?,
                    compressed: r.get(7)?,
                    cost_cents: r.get(8)?,
                })
            },
        )?)
    }

    pub fn usage_by_model(&self, days: u32) -> Result<Vec<UsageModelRow>> {
        let start = usage_start_day(days);
        let mut stmt = self.conn.prepare(
            "SELECT model, provider, SUM(requests), SUM(errors), SUM(prompt_tokens),
                    SUM(completion_tokens), SUM(cache_read), SUM(cache_write),
                    SUM(reasoning), SUM(prompt_tokens) + SUM(completion_tokens),
                    MAX(day), SUM(cost_cents)
             FROM usage WHERE day >= ?
             GROUP BY model, provider ORDER BY SUM(requests) DESC, model",
        )?;
        let rows = stmt.query_map(params![start], |r| {
            Ok(UsageModelRow {
                model: r.get(0)?,
                provider: r.get(1)?,
                requests: r.get(2)?,
                errors: r.get(3)?,
                prompt_tokens: r.get(4)?,
                completion_tokens: r.get(5)?,
                cache_read: r.get(6)?,
                cache_write: r.get(7)?,
                reasoning: r.get(8)?,
                total_tokens: r.get(9)?,
                last_used: r.get(10)?,
                cost_cents: r.get(11)?,
            })
        })?;
        rows.collect::<std::result::Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    pub fn usage_by_provider(&self, days: u32) -> Result<Vec<UsageProviderRow>> {
        let start = usage_start_day(days);
        let mut stmt = self.conn.prepare(
            "SELECT provider, SUM(requests), SUM(errors), SUM(prompt_tokens),
                    SUM(completion_tokens), SUM(cache_read), SUM(cache_write),
                    SUM(reasoning), SUM(prompt_tokens) + SUM(completion_tokens),
                    MAX(day), SUM(cost_cents)
             FROM usage WHERE day >= ?
             GROUP BY provider ORDER BY SUM(requests) DESC, provider",
        )?;
        let rows = stmt.query_map(params![start], |r| {
            Ok(UsageProviderRow {
                provider: r.get(0)?,
                requests: r.get(1)?,
                errors: r.get(2)?,
                prompt_tokens: r.get(3)?,
                completion_tokens: r.get(4)?,
                cache_read: r.get(5)?,
                cache_write: r.get(6)?,
                reasoning: r.get(7)?,
                total_tokens: r.get(8)?,
                last_used: r.get(9)?,
                cost_cents: r.get(10)?,
            })
        })?;
        rows.collect::<std::result::Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    /// Per-day rows grouped by (provider, model) for the analytics chart.
    /// Newest window bounded by `days`; capped so one wide universe cannot
    /// turn a panel action into an unbounded read.
    pub fn usage_day_models(&self, days: u32) -> Result<Vec<UsageDayModelRow>> {
        let start = usage_start_day(days);
        let mut stmt = self.conn.prepare(
            "SELECT day, provider, model, SUM(requests), SUM(errors), SUM(prompt_tokens),
                    SUM(completion_tokens), SUM(cache_read), SUM(cache_write),
                    SUM(reasoning), SUM(cost_cents)
             FROM usage WHERE day >= ?
             GROUP BY day, provider, model ORDER BY day, provider, model LIMIT 5000",
        )?;
        let rows = stmt.query_map(params![start], |r| {
            Ok(UsageDayModelRow {
                day: r.get(0)?,
                provider: r.get(1)?,
                model: r.get(2)?,
                requests: r.get(3)?,
                errors: r.get(4)?,
                prompt_tokens: r.get(5)?,
                completion_tokens: r.get(6)?,
                cache_read: r.get(7)?,
                cache_write: r.get(8)?,
                reasoning: r.get(9)?,
                cost_cents: r.get(10)?,
            })
        })?;
        rows.collect::<std::result::Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    pub fn upsert_lane(&self, lane: &Lane, epoch: u64) -> Result<()> {
        self.conn.execute(
            "INSERT INTO lanes(id, proxy, public_ip, group64, state, score, last_ok_ms,
                               last_error, epoch, updated_at)
             VALUES(?,?,?,?,?,?,?,?,?,?)
             ON CONFLICT(id) DO UPDATE SET
               proxy=excluded.proxy, public_ip=excluded.public_ip, group64=excluded.group64,
               state=excluded.state, score=excluded.score, last_ok_ms=excluded.last_ok_ms,
               last_error=excluded.last_error, epoch=excluded.epoch, updated_at=excluded.updated_at",
            params![
                lane.id,
                lane.proxy,
                lane.public_ip,
                lane.group64,
                lane_state_str(lane.state),
                lane.score,
                lane.last_ok_ms,
                lane.last_error,
                epoch as i64,
                now_rfc3339(),
            ],
        )?;
        Ok(())
    }

    pub fn replace_lanes(&self, lanes: &[Lane], epoch: u64) -> Result<()> {
        let tx = self.conn.unchecked_transaction()?;
        tx.execute("DELETE FROM lanes", [])?;
        {
            let mut stmt = tx.prepare(
                "INSERT INTO lanes(id, proxy, public_ip, group64, state, score, last_ok_ms,
                                   last_error, epoch, updated_at)
                 VALUES(?,?,?,?,?,?,?,?,?,?)",
            )?;
            let now = now_rfc3339();
            for lane in lanes {
                stmt.execute(params![
                    lane.id,
                    lane.proxy,
                    lane.public_ip,
                    lane.group64,
                    lane_state_str(lane.state),
                    lane.score,
                    lane.last_ok_ms,
                    lane.last_error,
                    epoch as i64,
                    now,
                ])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    pub fn list_lanes(&self) -> Result<Vec<Lane>> {
        let mut stmt = self.conn.prepare(
            "SELECT id, proxy, public_ip, group64, state, score, last_ok_ms, last_error
             FROM lanes ORDER BY id",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok(Lane {
                id: r.get(0)?,
                proxy: r.get(1)?,
                public_ip: r.get(2)?,
                group64: r.get(3)?,
                state: parse_lane_state(&r.get::<_, String>(4)?),
                score: r.get(5)?,
                last_ok_ms: r.get(6)?,
                last_error: r.get(7)?,
                gate_status: 0,
            })
        })?;
        rows.collect::<std::result::Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    pub fn clear_lanes(&self) -> Result<i64> {
        Ok(self.conn.execute("DELETE FROM lanes", [])? as i64)
    }

    /// Insert or update an account by its stable id. `external_id` is the
    /// importer's dedup key and must be unique when present.
    pub fn upsert_account(&self, a: &AccountRecord) -> Result<()> {
        let now = now_rfc3339();
        let created = if a.created_at.is_empty() {
            now.clone()
        } else {
            a.created_at.clone()
        };
        let updated = if a.updated_at.is_empty() {
            now
        } else {
            a.updated_at.clone()
        };
        let meta = if a.meta_json.is_empty() {
            "{}"
        } else {
            &a.meta_json
        };
        self.conn.execute(
            "INSERT INTO accounts(id, kind, provider, label, key_hash, secret_enc, virtual_ip,
                                  state, meta_json, external_id, created_at, updated_at)
             VALUES(?,?,?,?,?,?,?,?,?,?,?,?)
             ON CONFLICT(id) DO UPDATE SET
               kind=excluded.kind, provider=excluded.provider, label=excluded.label,
               key_hash=excluded.key_hash, secret_enc=excluded.secret_enc,
               virtual_ip=excluded.virtual_ip, state=excluded.state,
               meta_json=excluded.meta_json, external_id=excluded.external_id,
               updated_at=excluded.updated_at",
            params![
                a.id,
                a.kind,
                a.provider,
                a.label,
                a.key_hash,
                a.secret_enc,
                a.virtual_ip,
                a.state,
                meta,
                a.external_id,
                created,
                updated,
            ],
        )?;
        Ok(())
    }

    pub fn list_accounts(&self, kind: Option<&str>) -> Result<Vec<AccountRecord>> {
        let mut out = Vec::new();
        if let Some(kind) = kind {
            let mut stmt = self.conn.prepare(
                "SELECT id, kind, provider, label, key_hash, secret_enc, virtual_ip, state,
                        meta_json, external_id, created_at, updated_at
                 FROM accounts WHERE kind=? ORDER BY id",
            )?;
            let rows = stmt.query_map(params![kind], map_account)?;
            for r in rows {
                out.push(r?);
            }
        } else {
            let mut stmt = self.conn.prepare(
                "SELECT id, kind, provider, label, key_hash, secret_enc, virtual_ip, state,
                        meta_json, external_id, created_at, updated_at
                 FROM accounts ORDER BY id",
            )?;
            let rows = stmt.query_map([], map_account)?;
            for r in rows {
                out.push(r?);
            }
        }
        Ok(out)
    }

    pub fn delete_account(&self, id: &str) -> Result<bool> {
        Ok(self
            .conn
            .execute("DELETE FROM accounts WHERE id=?", params![id])?
            == 1)
    }

    pub fn insert_event(&self, e: &NewEvent) -> Result<i64> {
        let ts = self.canonical_ts(e.ts.as_deref())?;
        let data = serde_json::to_string(&e.data)?;
        let changed = self.conn.execute(
            "INSERT OR IGNORE INTO events(ts, source, kind, seq, epoch, lane_id, account_id,
                                          data_json, external_id)
             VALUES(?,?,?,?,?,?,?,?,?)",
            params![
                ts,
                e.source,
                e.kind,
                e.seq as i64,
                e.epoch as i64,
                e.lane_id,
                e.account_id,
                data,
                e.external_id,
            ],
        )?;
        Ok(if changed == 1 {
            self.conn.last_insert_rowid()
        } else {
            0
        })
    }

    /// Events with `id > cursor`, oldest first. `id` is the durable SSE
    /// cursor; `seq` is the upstream pool event sequence when one exists.
    pub fn events_after(&self, cursor: i64, limit: u32) -> Result<Vec<EventRow>> {
        let limit = clamp_limit(limit);
        let mut stmt = self.conn.prepare(
            "SELECT id, ts, source, kind, seq, epoch, lane_id, account_id, data_json
             FROM events WHERE id > ? ORDER BY id ASC LIMIT ?",
        )?;
        let rows = stmt.query_map(params![cursor, limit], map_event)?;
        rows.collect::<std::result::Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    pub fn recent_events(&self, limit: u32) -> Result<Vec<EventRow>> {
        let limit = clamp_limit(limit);
        let mut stmt = self.conn.prepare(
            "SELECT id, ts, source, kind, seq, epoch, lane_id, account_id, data_json
             FROM events ORDER BY id DESC LIMIT ?",
        )?;
        let mut rows = stmt
            .query_map(params![limit], map_event)?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        rows.reverse();
        Ok(rows)
    }

    pub fn idempotency_get(&self, key: &str) -> Result<IdempotencyLookup> {
        let rec = self
            .conn
            .query_row(
                "SELECT idem_key, request_hash, status, content_type, response,
                        created_at, expires_at
                 FROM idempotency WHERE idem_key=? AND expires_at > ?",
                params![key, now_ms()],
                |r| {
                    Ok(IdempotencyRecord {
                        key: r.get(0)?,
                        request_hash: r.get(1)?,
                        status: r.get::<_, i64>(2)? as u16,
                        content_type: r.get(3)?,
                        response: r.get(4)?,
                        created_at: r.get(5)?,
                        expires_at: r.get(6)?,
                    })
                },
            )
            .optional()?;
        Ok(match rec {
            None => IdempotencyLookup::Miss,
            Some(r) => IdempotencyLookup::Hit(r),
        })
    }

    pub fn idempotency_check(&self, key: &str, request_hash: &str) -> Result<IdempotencyLookup> {
        match self.idempotency_get(key)? {
            IdempotencyLookup::Hit(r) if r.request_hash != request_hash => {
                Ok(IdempotencyLookup::Conflict(r))
            }
            other => Ok(other),
        }
    }

    /// Store a completed response. A key reused with a different request hash
    /// is a conflict; the same hash refreshes the response.
    pub fn idempotency_put(
        &self,
        key: &str,
        request_hash: &str,
        status: u16,
        content_type: &str,
        response: &[u8],
        ttl_ms: i64,
    ) -> Result<()> {
        let now = now_ms();
        let expires = now.saturating_add(ttl_ms.max(0));
        let changed = self.conn.execute(
            "INSERT INTO idempotency(idem_key, request_hash, status, content_type, response,
                                     created_at, expires_at)
             VALUES(?,?,?,?,?,?,?)
             ON CONFLICT(idem_key) DO UPDATE SET
               status=excluded.status, content_type=excluded.content_type,
               response=excluded.response, created_at=excluded.created_at,
               expires_at=excluded.expires_at
             WHERE idempotency.request_hash=excluded.request_hash",
            params![
                key,
                request_hash,
                status as i64,
                content_type,
                response,
                now,
                expires
            ],
        )?;
        if changed == 0 {
            return Err(StoreError::IdempotencyConflict);
        }
        Ok(())
    }

    /// Retention: drop detailed rows older than 24 h, aggregate days older
    /// than 90 days, expired idempotency records. Returns deleted counts.
    pub fn prune(&self, now_ms_value: i64) -> Result<PruneReport> {
        let now_s = now_ms_value / 1000;
        let detailed_cutoff = rfc3339_from_unix_s(now_s - DETAILED_TTL_SECS);
        let usage_cutoff = day_from_unix_s(now_s - USAGE_TTL_DAYS * DAY_SECS);
        let tx = self.conn.unchecked_transaction()?;
        let requests_deleted = tx.execute(
            "DELETE FROM requests WHERE ts < ?",
            params![detailed_cutoff],
        )? as i64;
        let events_deleted =
            tx.execute("DELETE FROM events WHERE ts < ?", params![detailed_cutoff])? as i64;
        let usage_days_deleted =
            tx.execute("DELETE FROM usage WHERE day < ?", params![usage_cutoff])? as i64;
        let idempotency_deleted = tx.execute(
            "DELETE FROM idempotency WHERE expires_at <= ?",
            params![now_ms_value],
        )? as i64;
        tx.commit()?;
        Ok(PruneReport {
            requests_deleted,
            events_deleted,
            usage_days_deleted,
            idempotency_deleted,
        })
    }

    /// `VACUUM` outside a transaction. Never run on every startup: it
    /// rewrites the file and needs free disk equal to the DB size.
    pub fn vacuum(&self) -> Result<()> {
        self.conn.execute_batch("VACUUM;")?;
        Ok(())
    }

    pub fn wal_checkpoint(&self) -> Result<()> {
        let _: (i64, i64, i64) =
            self.conn
                .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?))
                })?;
        Ok(())
    }

    fn canonical_ts(&self, ts: Option<&str>) -> Result<String> {
        match ts {
            None | Some("") => Ok(now_rfc3339()),
            Some(t) => {
                let t = normalize_z(t);
                if t.len() < 20 || t.as_bytes().get(10) != Some(&b'T') || !t.ends_with('Z') {
                    return Err(StoreError::Timestamp(t));
                }
                if day_from_ts(&t).is_none() {
                    return Err(StoreError::Timestamp(t));
                }
                Ok(t)
            }
        }
    }
}

const REQUEST_COLS: &str =
    "id, ts, rid, model, requested_model, provider, account, connection_id, lane_id,
    group64, public_ip, status, http_status, error, proxy, method, path, duration_ms, waited_ms,
    attempts, retry_ms, prompt_tokens, completion_tokens, cache_read, cache_write, reasoning,
    compressed, cost_cents, combo_name, combo_step_id, combo_path, external_id, ttfb_ms";

fn map_request(row: &rusqlite::Row<'_>) -> rusqlite::Result<RequestRow> {
    let combo: String = row.get(30)?;
    Ok(RequestRow {
        id: row.get(0)?,
        ts: row.get(1)?,
        rid: row.get(2)?,
        model: row.get(3)?,
        requested_model: row.get(4)?,
        provider: row.get(5)?,
        account: row.get(6)?,
        connection_id: row.get(7)?,
        lane_id: row.get(8)?,
        group64: row.get(9)?,
        public_ip: row.get(10)?,
        status: row.get(11)?,
        http_status: row.get(12)?,
        error: row.get(13)?,
        proxy: row.get(14)?,
        method: row.get(15)?,
        path: row.get(16)?,
        duration_ms: row.get(17)?,
        waited_ms: row.get(18)?,
        attempts: row.get(19)?,
        retry_ms: row.get(20)?,
        ttfb_ms: row.get(32)?,
        prompt_tokens: row.get(21)?,
        completion_tokens: row.get(22)?,
        cache_read: row.get(23)?,
        cache_write: row.get(24)?,
        reasoning: row.get(25)?,
        compressed: row.get(26)?,
        cost_cents: row.get(27)?,
        combo_name: row.get(28)?,
        combo_step_id: row.get(29)?,
        combo_path: serde_json::from_str(&combo).unwrap_or_default(),
        external_id: row.get(31)?,
    })
}

fn map_account(row: &rusqlite::Row<'_>) -> rusqlite::Result<AccountRecord> {
    Ok(AccountRecord {
        id: row.get(0)?,
        kind: row.get(1)?,
        provider: row.get(2)?,
        label: row.get(3)?,
        key_hash: row.get(4)?,
        secret_enc: row.get(5)?,
        virtual_ip: row.get(6)?,
        state: row.get(7)?,
        meta_json: row.get(8)?,
        external_id: row.get(9)?,
        created_at: row.get(10)?,
        updated_at: row.get(11)?,
    })
}

fn map_event(row: &rusqlite::Row<'_>) -> rusqlite::Result<EventRow> {
    let data: String = row.get(8)?;
    Ok(EventRow {
        id: row.get(0)?,
        ts: row.get(1)?,
        source: row.get(2)?,
        kind: row.get(3)?,
        seq: row.get::<_, i64>(4)? as u64,
        epoch: row.get::<_, i64>(5)? as u64,
        lane_id: row.get(6)?,
        account_id: row.get(7)?,
        data: serde_json::from_str(&data).unwrap_or(serde_json::Value::Null),
    })
}

fn upsert_usage_live(tx: &rusqlite::Transaction<'_>, day: &str, r: &NewRequest) -> Result<()> {
    let errors = i64::from(r.status == "error");
    tx.execute(
        "INSERT INTO usage(day, source, provider, model, account, requests, errors,
                           prompt_tokens, completion_tokens, cache_read, cache_write,
                           reasoning, compressed, cost_cents)
         VALUES(?, 'live', ?, ?, ?, 1, ?, ?, ?, ?, ?, ?, ?, ?)
         ON CONFLICT(day, source, provider, model, account) DO UPDATE SET
           requests=requests+1,
           errors=errors+excluded.errors,
           prompt_tokens=prompt_tokens+excluded.prompt_tokens,
           completion_tokens=completion_tokens+excluded.completion_tokens,
           cache_read=cache_read+excluded.cache_read,
           cache_write=cache_write+excluded.cache_write,
           reasoning=reasoning+excluded.reasoning,
           compressed=compressed+excluded.compressed,
           cost_cents=cost_cents+excluded.cost_cents",
        params![
            day,
            r.provider,
            r.model,
            r.account,
            errors,
            r.prompt_tokens,
            r.completion_tokens,
            r.cache_read,
            r.cache_write,
            r.reasoning,
            r.compressed,
            r.cost_cents,
        ],
    )?;
    Ok(())
}

fn usage_start_day(days: u32) -> String {
    let days = days.max(1) as i64;
    day_from_unix_s(now_s() - (days - 1) * DAY_SECS)
}

fn clamp_limit(limit: u32) -> u32 {
    limit.clamp(1, 5000)
}

fn escape_like(q: &str) -> String {
    let mut out = String::with_capacity(q.len());
    for c in q.chars() {
        match c {
            '\\' | '%' | '_' => {
                out.push('\\');
                out.push(c);
            }
            _ => out.push(c),
        }
    }
    out
}

/// Accept the three filter spellings the panel may send: a canonical
/// RFC3339 timestamp, a bare `YYYY-MM-DD` day, or unix milliseconds/seconds.
/// The returned string is directly comparable with the `ts` column.
fn normalize_since(raw: &str) -> Result<String> {
    let raw = raw.trim();
    if raw.len() == 10 && day_from_ts(raw).as_deref() == Some(raw) {
        return Ok(raw.to_string());
    }
    if let Ok(n) = raw.parse::<i64>() {
        if n <= 0 {
            return Err(StoreError::Timestamp(raw.to_string()));
        }
        let secs = if n >= 100_000_000_000 { n / 1000 } else { n };
        return Ok(rfc3339_from_unix_s(secs));
    }
    let normalized = normalize_z(raw);
    if unix_ms_from_ts(&normalized).is_none() {
        return Err(StoreError::Timestamp(raw.to_string()));
    }
    Ok(normalized)
}

pub fn lane_state_str(state: LaneState) -> &'static str {
    match state {
        LaneState::Starting => "starting",
        LaneState::Up => "up",
        LaneState::Cooldown => "cooldown",
        LaneState::Dead => "dead",
    }
}

pub fn parse_lane_state(state: &str) -> LaneState {
    match state {
        "up" => LaneState::Up,
        "cooldown" => LaneState::Cooldown,
        "dead" => LaneState::Dead,
        _ => LaneState::Starting,
    }
}
