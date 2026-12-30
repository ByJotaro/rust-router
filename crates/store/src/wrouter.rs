//! Durable wrouter control state.
//!
//! The Go daemon keeps its runtime state in three places:
//!
//! * `data/state.json` — active account, rotation mode/interval, armed mode,
//!   pool enabled/size/countries (`internal/service/service.go:114-122`,
//!   written at `:2529-2554`, read at `:2556-2580`);
//! * `data/accounts/<id>/{reg,conf,meta}.json` — the WARP device registry and
//!   the `meta.json` fields shown by the panel (`internal/accounts/accounts.go`);
//! * `data/endpoints.json` plus `server.selected_endpoint` — the scan cache and
//!   the selected server (`internal/scanner/scanner.go`, config
//!   `internal/config/config.go:51,183`).
//!
//! This module adds the SQLite side of that contract: one row for the runtime
//! state, one row per registered account, one row per measured endpoint. The
//! JSON files stay the Go-compatible on-disk shape; `bins/wrouter` imports
//! them when the database is empty and restores them when they are missing.
//!
//! Pool epoch and pool events are deliberately not persisted: in Go they are
//! in-memory (`internal/pool/leases.go:382-385`) and the epoch resets on every
//! daemon start, which is exactly how clients detect that their leases are
//! stale. Persisting either would hide a restart from v2 clients.
//!
//! Same durability contract as [`crate::SqliteControlStore`]: WAL, a 5 s busy
//! timeout, `BEGIN IMMEDIATE` for every write transaction (a deferred
//! read-then-write transaction fails with `SQLITE_BUSY_SNAPSHOT` as soon as a
//! second process commits), and no partial update of the singleton state row.

use std::path::Path;
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};

use crate::clock::now_rfc3339;
use crate::db::Result;
use crate::schema::WROUTER_SCHEMA;

/// Operator-visible runtime state; field names follow Go `state.json`
/// (`persistedState` in `internal/service/service.go:114-122`) plus the
/// Rust-only pool rotation preference.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(default)]
pub struct WrouterSettings {
    pub active_account_id: String,
    pub rotate_mode: String,
    pub rotate_interval_s: i64,
    /// Go `mode` (`proxy`/`vpn`). The Rust daemon has no TUN mode; the value
    /// is carried so a Go daemon can take the same state back over.
    pub mode: String,
    pub pool_enabled: bool,
    pub pool_size: usize,
    pub pool_rotation: String,
    pub pool_countries: Vec<String>,
    /// Selected WARP endpoint. Go keeps it in `server.selected_endpoint`; the
    /// scanner API selection is persisted here for the same restart contract.
    pub selected_endpoint: String,
}

impl Default for WrouterSettings {
    fn default() -> Self {
        Self {
            active_account_id: String::new(),
            rotate_mode: "manual".to_string(),
            rotate_interval_s: 0,
            mode: String::new(),
            pool_enabled: false,
            pool_size: 0,
            pool_rotation: String::new(),
            pool_countries: Vec::new(),
            selected_endpoint: String::new(),
        }
    }
}

/// One registered WARP account (`accounts/<id>/`). The identity files remain
/// on disk and are the authority for existence; this row mirrors the metadata
/// the control API lists and records which account the registry activated.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WrouterAccount {
    pub id: String,
    pub created_at: String,
    pub virtual_ip: String,
    /// `active` for the selected account, `idle` otherwise. Input rows to
    /// [`WrouterStore::sync_accounts`] may leave this empty: the store derives
    /// it from the persisted selection.
    pub state: String,
}

/// One measured endpoint from `endpoints.json` / the live scanner cache.
#[derive(Clone, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(default)]
pub struct WrouterEndpoint {
    pub addr: String,
    pub rtt_ms: i64,
    pub scanned_at: String,
    pub colo: Option<String>,
    pub country: Option<String>,
    pub lat: Option<f64>,
    pub lon: Option<f64>,
    pub dead: bool,
    pub fail_count: i64,
    pub last_probe: Option<String>,
    pub last_ok: Option<String>,
}

/// SQLite-backed wrouter control state.
pub struct WrouterStore {
    conn: Mutex<Connection>,
}

impl WrouterStore {
    /// Open (creating if needed) the wrouter database in `path`.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        let store = Self::from_conn(Connection::open(path)?)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
        }
        Ok(store)
    }

    /// In-memory database for tests.
    pub fn open_in_memory() -> Result<Self> {
        Self::from_conn(Connection::open_in_memory()?)
    }

    fn from_conn(conn: Connection) -> Result<Self> {
        conn.busy_timeout(Duration::from_secs(5))?;
        // `journal_mode` returns the resulting mode; an in-memory database
        // answers `memory`, which is the correct result for that case.
        let _: String = conn.query_row("PRAGMA journal_mode=WAL", [], |row| row.get(0))?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        conn.pragma_update(None, "foreign_keys", true)?;
        conn.execute_batch(WROUTER_SCHEMA)?;
        Ok(Self {
            conn: Mutex::new(conn),
        })
    }

    fn lock(&self) -> MutexGuard<'_, Connection> {
        self.conn
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Current runtime state; `None` before anything was persisted.
    pub fn settings(&self) -> Result<Option<WrouterSettings>> {
        let conn = self.lock();
        let row = conn
            .query_row(
                "SELECT active_account_id, rotate_mode, rotate_interval_s, mode,
                        pool_enabled, pool_size, pool_rotation, pool_countries_json,
                        selected_endpoint
                 FROM wrouter_state WHERE id = 1",
                [],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, i64>(2)?,
                        row.get::<_, String>(3)?,
                        row.get::<_, bool>(4)?,
                        row.get::<_, i64>(5)?,
                        row.get::<_, String>(6)?,
                        row.get::<_, String>(7)?,
                        row.get::<_, String>(8)?,
                    ))
                },
            )
            .optional()?;
        Ok(row.map(
            |(
                active_account_id,
                rotate_mode,
                rotate_interval_s,
                mode,
                pool_enabled,
                pool_size,
                pool_rotation,
                countries,
                selected_endpoint,
            )| WrouterSettings {
                active_account_id,
                rotate_mode,
                rotate_interval_s: rotate_interval_s.max(0),
                mode,
                pool_enabled,
                pool_size: pool_size.max(0) as usize,
                pool_rotation,
                pool_countries: serde_json::from_str(&countries).unwrap_or_default(),
                selected_endpoint,
            },
        ))
    }

    /// Replace the whole runtime state row (import/restore path).
    pub fn save_settings(&self, settings: &WrouterSettings) -> Result<()> {
        let countries = serde_json::to_string(&settings.pool_countries)?;
        let conn = self.lock();
        conn.execute(
            "INSERT INTO wrouter_state(
                 id, active_account_id, rotate_mode, rotate_interval_s, mode,
                 pool_enabled, pool_size, pool_rotation, pool_countries_json,
                 selected_endpoint, updated_at)
             VALUES(1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
             ON CONFLICT(id) DO UPDATE SET
                 active_account_id = excluded.active_account_id,
                 rotate_mode = excluded.rotate_mode,
                 rotate_interval_s = excluded.rotate_interval_s,
                 mode = excluded.mode,
                 pool_enabled = excluded.pool_enabled,
                 pool_size = excluded.pool_size,
                 pool_rotation = excluded.pool_rotation,
                 pool_countries_json = excluded.pool_countries_json,
                 selected_endpoint = excluded.selected_endpoint,
                 updated_at = excluded.updated_at",
            params![
                settings.active_account_id,
                settings.rotate_mode,
                settings.rotate_interval_s.max(0),
                settings.mode,
                settings.pool_enabled,
                settings.pool_size as i64,
                settings.pool_rotation,
                countries,
                settings.selected_endpoint,
                now_rfc3339(),
            ],
        )?;
        Ok(())
    }

    /// Persist account activation and rotation without touching pool fields
    /// (the pool mirror and the account registry write concurrently).
    pub fn set_account_selection(
        &self,
        active_account_id: &str,
        rotate_mode: &str,
        rotate_interval_s: i64,
    ) -> Result<()> {
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "INSERT INTO wrouter_state(id) VALUES(1) ON CONFLICT(id) DO NOTHING",
            [],
        )?;
        tx.execute(
            "UPDATE wrouter_state SET active_account_id = ?1, rotate_mode = ?2,
                    rotate_interval_s = ?3, updated_at = ?4 WHERE id = 1",
            params![
                active_account_id,
                rotate_mode,
                rotate_interval_s.max(0),
                now_rfc3339()
            ],
        )?;
        tx.execute(
            "UPDATE wrouter_accounts
             SET state = CASE WHEN id = ?1 THEN 'active' ELSE 'idle' END",
            params![active_account_id],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Persist pool settings without touching account fields.
    pub fn set_pool_settings(
        &self,
        enabled: bool,
        size: usize,
        rotation: &str,
        countries: &[String],
    ) -> Result<()> {
        let countries = serde_json::to_string(countries)?;
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "INSERT INTO wrouter_state(id) VALUES(1) ON CONFLICT(id) DO NOTHING",
            [],
        )?;
        tx.execute(
            "UPDATE wrouter_state SET pool_enabled = ?1, pool_size = ?2,
                    pool_rotation = ?3, pool_countries_json = ?4, updated_at = ?5
             WHERE id = 1",
            params![enabled, size as i64, rotation, countries, now_rfc3339()],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Persist the selected endpoint without touching other state.
    pub fn set_selected_endpoint(&self, addr: &str) -> Result<()> {
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "INSERT INTO wrouter_state(id) VALUES(1) ON CONFLICT(id) DO NOTHING",
            [],
        )?;
        tx.execute(
            "UPDATE wrouter_state SET selected_endpoint = ?1, updated_at = ?2 WHERE id = 1",
            params![addr, now_rfc3339()],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Replace the account mirror with the current on-disk registry. The
    /// `state` column is derived from the persisted active account, so a
    /// reconciliation can never make the selected account look idle.
    pub fn sync_accounts(&self, accounts: &[WrouterAccount]) -> Result<()> {
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "INSERT INTO wrouter_state(id) VALUES(1) ON CONFLICT(id) DO NOTHING",
            [],
        )?;
        let active: String = tx
            .query_row(
                "SELECT active_account_id FROM wrouter_state WHERE id = 1",
                [],
                |row| row.get(0),
            )
            .optional()?
            .unwrap_or_default();
        let now = now_rfc3339();
        tx.execute("DELETE FROM wrouter_accounts", [])?;
        for account in accounts {
            let state = if account.id == active {
                "active"
            } else {
                "idle"
            };
            tx.execute(
                "INSERT INTO wrouter_accounts(id, created_at, virtual_ip, state, updated_at)
                 VALUES(?, ?, ?, ?, ?)",
                params![
                    account.id,
                    account.created_at,
                    account.virtual_ip,
                    state,
                    now
                ],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn list_accounts(&self) -> Result<Vec<WrouterAccount>> {
        let conn = self.lock();
        let mut stmt = conn.prepare(
            "SELECT id, created_at, virtual_ip, state
             FROM wrouter_accounts ORDER BY id ASC",
        )?;
        let rows = stmt
            .query_map([], |row| {
                Ok(WrouterAccount {
                    id: row.get(0)?,
                    created_at: row.get(1)?,
                    virtual_ip: row.get(2)?,
                    state: row.get(3)?,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// Remove one account (delete API). The selection row is updated by the
    /// caller through [`Self::set_account_selection`].
    pub fn delete_account(&self, id: &str) -> Result<()> {
        let conn = self.lock();
        conn.execute("DELETE FROM wrouter_accounts WHERE id = ?1", params![id])?;
        Ok(())
    }

    /// Replace the endpoint cache. Callers pass the full merged scanner list,
    /// exactly like the Go scanner writes the whole `endpoints.json` array.
    pub fn replace_endpoints(&self, endpoints: &[WrouterEndpoint]) -> Result<()> {
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute("DELETE FROM wrouter_endpoints", [])?;
        let now = now_rfc3339();
        for endpoint in endpoints {
            tx.execute(
                "INSERT INTO wrouter_endpoints(
                     addr, rtt_ms, scanned_at, colo, country, lat, lon, dead,
                     fail_count, last_probe, last_ok, updated_at)
                 VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                params![
                    endpoint.addr,
                    endpoint.rtt_ms,
                    endpoint.scanned_at,
                    endpoint.colo,
                    endpoint.country,
                    endpoint.lat,
                    endpoint.lon,
                    endpoint.dead,
                    endpoint.fail_count,
                    endpoint.last_probe,
                    endpoint.last_ok,
                    now,
                ],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn list_endpoints(&self) -> Result<Vec<WrouterEndpoint>> {
        let conn = self.lock();
        let mut stmt = conn.prepare(
            "SELECT addr, rtt_ms, scanned_at, colo, country, lat, lon, dead,
                    fail_count, last_probe, last_ok
             FROM wrouter_endpoints
             ORDER BY dead ASC, rtt_ms ASC, addr ASC",
        )?;
        let rows = stmt
            .query_map([], |row| {
                Ok(WrouterEndpoint {
                    addr: row.get(0)?,
                    rtt_ms: row.get(1)?,
                    scanned_at: row.get(2)?,
                    colo: row.get(3)?,
                    country: row.get(4)?,
                    lat: row.get(5)?,
                    lon: row.get(6)?,
                    dead: row.get(7)?,
                    fail_count: row.get(8)?,
                    last_probe: row.get(9)?,
                    last_ok: row.get(10)?,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }
}
