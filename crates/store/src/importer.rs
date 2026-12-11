//! Read-only import from the Go daemons.
//!
//! `import_go_state` opens a Go `state.db` **read-only** and copies what the
//! new store keeps: the last 24 h of detailed requests, 90 days of usage
//! aggregates, keys/accounts, audit and proxy events. The source connection
//! never gets a write flag; callers should still point it at a copied sample
//! (`.run/…`) rather than the live database.
//!
//! Config import only parses YAML; it never writes the source file.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::Path;

use rusqlite::{Connection, OpenFlags, OptionalExtension};
use serde::Serialize;

use crate::clock::{
    day_from_ts, day_from_unix_s, normalize_z, now_ms, now_s, rfc3339_from_unix_s, DAY_SECS,
};
use crate::config::{ArouterConfig, ConfigError, WrouterConfig};
use crate::db::{
    AccountRecord, NewEvent, NewRequest, Result, Store, StoreError, UsageAggregate,
    DETAILED_TTL_SECS, USAGE_TTL_DAYS,
};

#[derive(Debug, Clone, Default, Serialize)]
pub struct ImportReport {
    pub source: String,
    pub request_log_rows: i64,
    pub detailed_requests_inserted: i64,
    pub skipped_rows: i64,
    pub usage_aggregate_rows: i64,
    pub daily_usage_rows: i64,
    pub keys: i64,
    pub pool_keys: i64,
    pub audit_events: i64,
    pub proxy_events: i64,
}

#[derive(Debug, Clone, Copy)]
pub struct ImportOptions {
    pub now_ms: i64,
    pub detailed_secs: i64,
    pub usage_days: i64,
}

impl Default for ImportOptions {
    fn default() -> Self {
        Self {
            now_ms: now_ms(),
            detailed_secs: DETAILED_TTL_SECS,
            usage_days: USAGE_TTL_DAYS,
        }
    }
}

/// Copy a Go `state.db` into `dest`. Idempotent: detailed rows and events use
/// deterministic external ids, imported usage rows are replaced per source.
pub fn import_go_state(
    source: impl AsRef<Path>,
    dest: &Store,
    opts: ImportOptions,
) -> Result<ImportReport> {
    let source = source.as_ref();
    let conn = Connection::open_with_flags(
        source,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    // A read-only connection still resolves pragmas from the file; keep a
    // short timeout so a live writer cannot wedge migration.
    let _ = conn.busy_timeout(std::time::Duration::from_secs(2));

    let now_s = opts.now_ms / 1000;
    let detailed_cutoff = rfc3339_from_unix_s(now_s - opts.detailed_secs);
    let usage_cutoff = day_from_unix_s(now_s - opts.usage_days * DAY_SECS);

    let mut report = ImportReport {
        source: source.display().to_string(),
        ..Default::default()
    };

    let request_days =
        import_request_log(&conn, dest, &detailed_cutoff, &usage_cutoff, &mut report)?;
    report.daily_usage_rows = import_daily_usage(&conn, dest, &usage_cutoff, &request_days)?;
    report.keys = import_keys(&conn, dest)?;
    report.pool_keys = import_pool_keys(&conn, dest)?;
    report.audit_events = import_audit(&conn, dest)?;
    report.proxy_events = import_proxies(&conn, dest)?;
    Ok(report)
}

fn import_request_log(
    conn: &Connection,
    dest: &Store,
    detailed_cutoff: &str,
    usage_cutoff: &str,
    report: &mut ImportReport,
) -> Result<BTreeSet<String>> {
    let mut days = BTreeSet::new();
    if !has_table(conn, "request_log")? {
        return Ok(days);
    }
    let cols = columns(conn, "request_log")?;
    if !cols.contains("ts") {
        return Ok(days);
    }
    let ts_expr = "COALESCE(NULLIF(strftime('%Y-%m-%dT%H:%M:%SZ', ts), ''), ts)";
    let fields: Vec<(String, bool)> = vec![
        (text(&cols, "rid"), false),
        (text(&cols, "model"), false),
        (text(&cols, "requested_model"), false),
        (text(&cols, "provider"), false),
        (text(&cols, "account"), false),
        (text(&cols, "connection_id"), false),
        (num(&cols, "duration_ms"), true),
        (num(&cols, "prompt_tokens"), true),
        (num(&cols, "completion_tokens"), true),
        (num(&cols, "cache_read"), true),
        (num(&cols, "cache_write"), true),
        (num(&cols, "reasoning"), true),
        (num(&cols, "compressed"), true),
        (text(&cols, "combo_name"), false),
        (text(&cols, "combo_step_id"), false),
        (text(&cols, "combo_path"), false),
        (text(&cols, "status"), false),
        (num(&cols, "http_status"), true),
        (text(&cols, "error"), false),
        (text(&cols, "proxy"), false),
        (num(&cols, "waited_ms"), true),
        (num(&cols, "attempts"), true),
        (num(&cols, "retry_ms"), true),
        (text(&cols, "method"), false),
        (text(&cols, "path"), false),
        (num(&cols, "cost_usd"), true),
        ("COALESCE(id, rowid)".to_string(), true),
    ];
    let mut select = vec![ts_expr.to_string()];
    select.extend(fields.iter().map(|(expr, _)| expr.clone()));
    let sql = format!(
        "SELECT {} FROM request_log ORDER BY COALESCE(id, rowid)",
        select.join(", ")
    );
    let mut agg: BTreeMap<(String, String, String, String), UsageAggregate> = BTreeMap::new();
    let mut stmt = conn.prepare(&sql)?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        report.request_log_rows += 1;
        let ts = normalize_z(&row.get::<_, String>(0).unwrap_or_default());
        let Some(day) = day_from_ts(&ts) else {
            report.skipped_rows += 1;
            continue;
        };
        let get_text = |idx: usize| -> String {
            row.get::<_, Option<String>>(idx)
                .ok()
                .flatten()
                .unwrap_or_default()
        };
        let get_num =
            |idx: usize| -> i64 { row.get::<_, Option<i64>>(idx).ok().flatten().unwrap_or(0) };
        let source_id = get_num(27);
        let req = NewRequest {
            ts: Some(ts.clone()),
            rid: get_text(1),
            model: get_text(2),
            requested_model: get_text(3),
            provider: get_text(4),
            account: get_text(5),
            connection_id: get_text(6),
            duration_ms: get_num(7),
            prompt_tokens: get_num(8),
            completion_tokens: get_num(9),
            cache_read: get_num(10),
            cache_write: get_num(11),
            reasoning: get_num(12),
            compressed: get_num(13),
            combo_name: get_text(14),
            combo_step_id: get_text(15),
            combo_path: serde_json::from_str::<Vec<String>>(&get_text(16)).unwrap_or_default(),
            status: get_text(17),
            http_status: get_num(18),
            error: get_text(19),
            proxy: get_text(20),
            waited_ms: get_num(21),
            attempts: get_num(22),
            retry_ms: get_num(23),
            method: get_text(24),
            path: get_text(25),
            cost_cents: get_num(26),
            external_id: Some(format!("arouter:request:{source_id}")),
            ..Default::default()
        };
        if ts.as_str() >= detailed_cutoff && dest.insert_imported_request(&req)? {
            report.detailed_requests_inserted += 1;
        }
        if day.as_str() >= usage_cutoff {
            days.insert(day.clone());
            let key = (
                day,
                req.provider.clone(),
                req.model.clone(),
                req.account.clone(),
            );
            let a = agg.entry(key).or_insert_with(|| UsageAggregate {
                day: req_ts_day(&req),
                provider: req.provider.clone(),
                model: req.model.clone(),
                account: req.account.clone(),
                ..Default::default()
            });
            a.requests += 1;
            a.errors += i64::from(req.status == "error");
            a.prompt_tokens += req.prompt_tokens;
            a.completion_tokens += req.completion_tokens;
            a.cache_read += req.cache_read;
            a.cache_write += req.cache_write;
            a.reasoning += req.reasoning;
            a.compressed += req.compressed;
            a.cost_cents += req.cost_cents;
        }
    }
    drop(rows);
    drop(stmt);
    let rows: Vec<UsageAggregate> = agg.into_values().collect();
    report.usage_aggregate_rows = dest.replace_usage_source("go-import", &rows)? as i64;
    Ok(days)
}

fn req_ts_day(req: &NewRequest) -> String {
    req.ts
        .as_deref()
        .and_then(day_from_ts)
        .unwrap_or_else(|| day_from_unix_s(now_s()))
}

fn import_daily_usage(
    conn: &Connection,
    dest: &Store,
    usage_cutoff: &str,
    request_days: &BTreeSet<String>,
) -> Result<i64> {
    if !has_table(conn, "daily_usage")? {
        return Ok(0);
    }
    let cols = columns(conn, "daily_usage")?;
    if !cols.contains("day") {
        return Ok(0);
    }
    let sql = format!(
        "SELECT COALESCE(day,''),
                {},
                {},
                {},
                {},
                {},
                {},
                {},
                {}
         FROM daily_usage ORDER BY day",
        num(&cols, "requests"),
        num(&cols, "prompt_tokens"),
        num(&cols, "completion_tokens"),
        num(&cols, "cache_read"),
        num(&cols, "cache_write"),
        num(&cols, "reasoning"),
        num(&cols, "compressed"),
        num(&cols, "cost_usd"),
    );
    let mut stmt = conn.prepare(&sql)?;
    let mut rows = stmt.query([])?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        let day = row
            .get::<_, String>(0)
            .unwrap_or_default()
            .chars()
            .take(10)
            .collect::<String>();
        if day.len() != 10 || day.as_str() < usage_cutoff || request_days.contains(&day) {
            continue;
        }
        out.push(UsageAggregate {
            day,
            provider: String::new(),
            model: String::new(),
            account: String::new(),
            requests: row.get(1).unwrap_or(0),
            errors: 0,
            prompt_tokens: row.get(2).unwrap_or(0),
            completion_tokens: row.get(3).unwrap_or(0),
            cache_read: row.get(4).unwrap_or(0),
            cache_write: row.get(5).unwrap_or(0),
            reasoning: row.get(6).unwrap_or(0),
            compressed: row.get(7).unwrap_or(0),
            cost_cents: row.get(8).unwrap_or(0),
        });
    }
    drop(rows);
    drop(stmt);
    let n = dest.replace_usage_source("go-daily", &out)?;
    Ok(n as i64)
}

fn import_keys(conn: &Connection, dest: &Store) -> Result<i64> {
    if !has_table(conn, "keys")? {
        return Ok(0);
    }
    let cols = columns(conn, "keys")?;
    if !cols.contains("name") {
        return Ok(0);
    }
    let sql = format!(
        "SELECT COALESCE(name,''), {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}
         FROM keys ORDER BY name",
        text(&cols, "key_hash"),
        text(&cols, "value_enc"),
        num(&cols, "quota_tokens"),
        num(&cols, "quota_reqs"),
        num(&cols, "budget_usd"),
        num(&cols, "no_log"),
        text(&cols, "models"),
        num(&cols, "revoked"),
        num(&cols, "usage_tokens"),
        num(&cols, "usage_reqs"),
        num(&cols, "usage_usd"),
    );
    let mut stmt = conn.prepare(&sql)?;
    let mut rows = stmt.query([])?;
    let mut n = 0;
    while let Some(row) = rows.next()? {
        let name: String = row.get(0)?;
        if name.is_empty() {
            continue;
        }
        let key_hash: String = row.get(1).unwrap_or_default();
        let secret_enc: String = row.get(2).unwrap_or_default();
        let revoked: i64 = row.get(8).unwrap_or(0);
        let meta = serde_json::json!({
            "quota_tokens": row.get::<_, i64>(3).unwrap_or(0),
            "quota_reqs": row.get::<_, i64>(4).unwrap_or(0),
            "budget_usd": row.get::<_, i64>(5).unwrap_or(0),
            "no_log": row.get::<_, i64>(6).unwrap_or(0) != 0,
            "models": row.get::<_, String>(7).unwrap_or_else(|_| "[]".into()),
            "usage_tokens": row.get::<_, i64>(9).unwrap_or(0),
            "usage_reqs": row.get::<_, i64>(10).unwrap_or(0),
            "usage_usd": row.get::<_, i64>(11).unwrap_or(0),
        });
        let id = format!("arouter:key:{name}");
        dest.upsert_account(&AccountRecord {
            id: id.clone(),
            kind: "virtual_key".into(),
            provider: String::new(),
            label: name,
            key_hash,
            secret_enc,
            virtual_ip: String::new(),
            state: if revoked != 0 {
                "revoked".into()
            } else {
                "active".into()
            },
            meta_json: meta.to_string(),
            external_id: Some(id),
            created_at: String::new(),
            updated_at: String::new(),
        })?;
        n += 1;
    }
    Ok(n)
}

fn import_pool_keys(conn: &Connection, dest: &Store) -> Result<i64> {
    if !has_table(conn, "pool_keys")? {
        return Ok(0);
    }
    let cols = columns(conn, "pool_keys")?;
    if !cols.contains("provider") || !cols.contains("key_hash") {
        return Ok(0);
    }
    let sql = format!(
        "SELECT COALESCE(provider,''), COALESCE(key_hash,''), {}, {}, {}, {}, {}, {}, {}
         FROM pool_keys ORDER BY provider, key_hash",
        text(&cols, "value_enc"),
        num(&cols, "failures"),
        num(&cols, "disabled"),
        text(&cols, "disabled_until"),
        num(&cols, "backoff_level"),
        text(&cols, "rate_limited_until"),
        text(&cols, "last_err"),
    );
    let mut stmt = conn.prepare(&sql)?;
    let mut rows = stmt.query([])?;
    let mut n = 0;
    while let Some(row) = rows.next()? {
        let provider: String = row.get(0)?;
        let key_hash: String = row.get(1)?;
        if key_hash.is_empty() {
            continue;
        }
        let disabled: i64 = row.get(4).unwrap_or(0);
        let meta = serde_json::json!({
            "failures": row.get::<_, i64>(3).unwrap_or(0),
            "disabled_until": row.get::<_, String>(5).unwrap_or_default(),
            "backoff_level": row.get::<_, i64>(6).unwrap_or(0),
            "rate_limited_until": row.get::<_, String>(7).unwrap_or_default(),
            "last_err": row.get::<_, String>(8).unwrap_or_default(),
        });
        let id = format!("arouter:pool:{provider}:{key_hash}");
        dest.upsert_account(&AccountRecord {
            id: id.clone(),
            kind: "provider_key".into(),
            provider: provider.clone(),
            label: key_hash.chars().take(12).collect(),
            key_hash,
            secret_enc: row.get(2).unwrap_or_default(),
            virtual_ip: String::new(),
            state: if disabled != 0 {
                "disabled".into()
            } else {
                "active".into()
            },
            meta_json: meta.to_string(),
            external_id: Some(id),
            created_at: String::new(),
            updated_at: String::new(),
        })?;
        n += 1;
    }
    Ok(n)
}

fn import_audit(conn: &Connection, dest: &Store) -> Result<i64> {
    if !has_table(conn, "audit")? {
        return Ok(0);
    }
    let cols = columns(conn, "audit")?;
    let sql = format!(
        "SELECT COALESCE(id, rowid), {}, {}, {}, {}
         FROM audit ORDER BY COALESCE(id, rowid)",
        text(&cols, "ts"),
        text(&cols, "actor"),
        text(&cols, "action"),
        text(&cols, "detail"),
    );
    let mut stmt = conn.prepare(&sql)?;
    let mut rows = stmt.query([])?;
    let mut n = 0;
    while let Some(row) = rows.next()? {
        let id: i64 = row.get(0).unwrap_or(0);
        let ts = normalize_z(&row.get::<_, String>(1).unwrap_or_default());
        let data = serde_json::json!({
            "actor": row.get::<_, String>(2).unwrap_or_default(),
            "action": row.get::<_, String>(3).unwrap_or_default(),
            "detail": row.get::<_, String>(4).unwrap_or_default(),
        });
        let inserted = dest.insert_event(&NewEvent {
            ts: Some(ts),
            source: "arouter".into(),
            kind: "audit".into(),
            seq: id.max(0) as u64,
            epoch: 0,
            lane_id: String::new(),
            account_id: String::new(),
            data,
            external_id: Some(format!("arouter:audit:{id}")),
        })?;
        if inserted > 0 {
            n += 1;
        }
    }
    Ok(n)
}

fn import_proxies(conn: &Connection, dest: &Store) -> Result<i64> {
    if !has_table(conn, "proxies_log")? {
        return Ok(0);
    }
    let cols = columns(conn, "proxies_log")?;
    let sql = format!(
        "SELECT COALESCE(id, rowid), {}, {}, {}, {}, {}, {}
         FROM proxies_log ORDER BY COALESCE(id, rowid)",
        text(&cols, "ts"),
        text(&cols, "proxy"),
        text(&cols, "action"),
        num(&cols, "ok"),
        num(&cols, "latency_ms"),
        text(&cols, "error"),
    );
    let mut stmt = conn.prepare(&sql)?;
    let mut rows = stmt.query([])?;
    let mut n = 0;
    while let Some(row) = rows.next()? {
        let id: i64 = row.get(0).unwrap_or(0);
        let ts = normalize_z(&row.get::<_, String>(1).unwrap_or_default());
        let data = serde_json::json!({
            "proxy": row.get::<_, String>(2).unwrap_or_default(),
            "action": row.get::<_, String>(3).unwrap_or_default(),
            "ok": row.get::<_, i64>(4).unwrap_or(0) != 0,
            "latency_ms": row.get::<_, i64>(5).unwrap_or(0),
            "error": row.get::<_, String>(6).unwrap_or_default(),
        });
        let inserted = dest.insert_event(&NewEvent {
            ts: Some(ts),
            source: "arouter".into(),
            kind: "proxy".into(),
            seq: id.max(0) as u64,
            epoch: 0,
            lane_id: String::new(),
            account_id: String::new(),
            data,
            external_id: Some(format!("arouter:proxy:{id}")),
        })?;
        if inserted > 0 {
            n += 1;
        }
    }
    Ok(n)
}

fn has_table(conn: &Connection, name: &str) -> Result<bool> {
    Ok(conn
        .query_row(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
            [name],
            |_| Ok(true),
        )
        .optional()?
        .unwrap_or(false))
}

fn columns(conn: &Connection, table: &str) -> Result<HashSet<String>> {
    let mut stmt = conn.prepare("SELECT name FROM pragma_table_info(?)")?;
    let rows = stmt.query_map([table], |r| r.get::<_, String>(0))?;
    let mut out = HashSet::new();
    for r in rows {
        out.insert(r?);
    }
    Ok(out)
}

fn text(cols: &HashSet<String>, name: &str) -> String {
    if cols.contains(name) {
        format!("COALESCE({name}, '')")
    } else {
        "''".to_string()
    }
}

fn num(cols: &HashSet<String>, name: &str) -> String {
    if cols.contains(name) {
        format!("COALESCE({name}, 0)")
    } else {
        "0".to_string()
    }
}

/// The Go YAML we can import.
#[derive(Debug, Clone)]
pub enum GoConfig {
    Arouter(Box<ArouterConfig>),
    Wrouter(Box<WrouterConfig>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GoConfigKind {
    Arouter,
    Wrouter,
}

/// Detect by the Go top-level shape: ai-router has `providers`/`admin_token`,
/// warp-router has `api`/`proxy`/`pool`.
pub fn detect_go_config(path: impl AsRef<Path>) -> Result<GoConfigKind> {
    let data = std::fs::read_to_string(path.as_ref())?;
    let value: serde_yaml::Value =
        serde_yaml::from_str(&data).map_err(|e| StoreError::Config(ConfigError::Yaml(e)))?;
    let map = value.as_mapping().ok_or_else(|| {
        StoreError::Config(ConfigError::Invalid(
            "top-level YAML is not a mapping".into(),
        ))
    })?;
    let has = |key: &str| map.contains_key(serde_yaml::Value::String(key.into()));
    if has("providers") || has("admin_token") || has("provider_defaults") {
        return Ok(GoConfigKind::Arouter);
    }
    if has("api") || has("proxy") || has("pool") || has("data_dir") {
        return Ok(GoConfigKind::Wrouter);
    }
    Err(StoreError::Config(ConfigError::Invalid(
        "cannot detect Go config kind (want ai-router or warp-router)".into(),
    )))
}

pub fn import_go_config(path: impl AsRef<Path>) -> Result<GoConfig> {
    match detect_go_config(path.as_ref())? {
        GoConfigKind::Arouter => Ok(GoConfig::Arouter(Box::new(ArouterConfig::load(
            path.as_ref(),
        )?))),
        GoConfigKind::Wrouter => Ok(GoConfig::Wrouter(Box::new(WrouterConfig::load(
            path.as_ref(),
        )?))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_both_config_shapes() {
        let dir = tempfile::tempdir().unwrap();
        let a = dir.path().join("arouter.yaml");
        std::fs::write(
            &a,
            "server:\n  host: 127.0.0.1\n  port: 9001\nproviders:\n  x:\n    type: openai-compatible\n    base_url: http://x/v1\n    api_keys: [k]\n    models: [m]\n",
        )
        .unwrap();
        assert_eq!(detect_go_config(&a).unwrap(), GoConfigKind::Arouter);
        match import_go_config(&a).unwrap() {
            GoConfig::Arouter(c) => {
                assert_eq!(c.server.port, 9001);
                assert!(c.providers.contains_key("x"));
            }
            _ => panic!("wrong kind"),
        }

        let w = dir.path().join("wrouter.yaml");
        std::fs::write(
            &w,
            "api:\n  host: 127.0.0.1\n  port: 8787\n  auth_token: 0123456789abcdef0123456789abcdef\nproxy:\n  socks_addr: 127.0.0.1:1080\n  http_addr: 127.0.0.1:8118\n  auth_mode: loopback\npool:\n  enabled: false\n  size: 5\n",
        )
        .unwrap();
        assert_eq!(detect_go_config(&w).unwrap(), GoConfigKind::Wrouter);
        match import_go_config(&w).unwrap() {
            GoConfig::Wrouter(c) => {
                assert_eq!(c.api.port, 8787);
                assert_eq!(c.pool.size, 5);
                c.validate().unwrap();
            }
            _ => panic!("wrong kind"),
        }
    }
}
