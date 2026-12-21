use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

use rr_store::clock::{day_from_unix_s, now_ms, now_s, rfc3339_from_unix_s};
use rr_store::config::{ArouterConfig, WrouterConfig};
use rr_store::db::{AccountRecord, NewEvent, NewRequest, Store, UsageAggregate};
use rr_store::{import_go_state, IdempotencyLookup, ImportOptions};
use rusqlite::{params, Connection};

fn temp_store() -> (tempfile::TempDir, Store) {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path().join("rr.db")).unwrap();
    (dir, store)
}

fn req(ts: i64, status: &str) -> NewRequest {
    NewRequest {
        ts: Some(rfc3339_from_unix_s(ts)),
        model: "m".into(),
        requested_model: "m".into(),
        provider: "p".into(),
        account: "a".into(),
        status: status.into(),
        http_status: if status == "error" { 500 } else { 200 },
        duration_ms: 12,
        prompt_tokens: 10,
        completion_tokens: 5,
        cache_read: 2,
        cache_write: 1,
        reasoning: 3,
        cost_cents: 7,
        ..Default::default()
    }
}

#[test]
fn config_yaml_round_trip_and_redaction() {
    let a = r#"
server:
  port: 19001
admin_token: secret-admin
providers:
  zeta:
    type: openai-compatible
    base_url: http://127.0.0.1:19100/v1
    api_keys: [sk-one]
    models: [m1]
    transport:
      mode: pool
      token: pool-secret
  alpha:
    type: openai-compatible
    base_url: http://127.0.0.1:19101/v1
    api_keys: [sk-two]
    models: [m2]
keys:
  - name: home
    key: sk-virtual
    quota_tokens: 10
unknown_future_key: 42
"#;
    let cfg = ArouterConfig::from_yaml(a).unwrap();
    assert_eq!(cfg.server.port, 19001);
    assert_eq!(cfg.server.host, "127.0.0.1");
    assert_eq!(cfg.providers_order, vec!["zeta", "alpha"]);
    assert_eq!(
        cfg.resilience.breaker.max_failures, -1,
        "missing nested fields use Go defaults"
    );
    assert_eq!(
        cfg.extra["unknown_future_key"],
        serde_yaml::Value::Number(42.into())
    );

    let red = cfg.redacted();
    assert!(red.get("admin_token").is_none());
    assert!(red["providers"]["zeta"].get("api_keys").is_none());
    assert!(red["providers"]["zeta"]["transport"].get("token").is_none());
    assert!(red["keys"][0].get("key").is_none());

    let merged = cfg.merge_redacted(red).unwrap();
    assert_eq!(merged.admin_token, "secret-admin");
    assert_eq!(
        merged.providers_order,
        vec!["zeta", "alpha"],
        "redacted JSON must preserve provider priority order"
    );
    assert_eq!(merged.providers["zeta"].api_keys, vec!["sk-one"]);
    assert_eq!(merged.keys[0].key, "sk-virtual");

    let yaml = cfg.to_yaml().unwrap();
    let again = ArouterConfig::from_yaml(&yaml).unwrap();
    assert_eq!(again.providers_order, cfg.providers_order);
    assert_eq!(again.server.port, 19001);

    // A present-but-partial section must keep Go's true-by-default booleans,
    // while an explicit false still disables the switch.
    let partial = ArouterConfig::from_yaml(
        "hub:\n  url: http://hub\ntelemetry:\n  metrics: false\nmodules:\n  egress:\n    bin: x\n",
    )
    .unwrap();
    assert!(partial.hub.register, "Hub.Register defaults true");
    assert!(partial.telemetry.headers, "Telemetry.Headers defaults true");
    assert!(!partial.telemetry.metrics, "explicit false is preserved");
    assert!(partial.sanitize.errors, "Sanitize.Errors defaults true");
    assert!(
        partial.resilience.cooldown.respect_retry_after,
        "Cooldown.RespectRetryAfter defaults true"
    );
    assert!(partial.modules.egress.auto, "Module.Auto defaults true");
}

#[test]
fn wrouter_config_defaults_and_validation() {
    let w = r#"
api:
  host: 127.0.0.1
  port: 18787
  auth_token: 0123456789abcdef0123456789abcdef
proxy:
  socks_addr: 127.0.0.1:28000
  http_addr: 127.0.0.1:28500
  auth_mode: token
  auth_token: fedcba9876543210fedcba9876543210
pool:
  enabled: true
  size: 3
  static:
    - "static-1|127.0.0.1:29001|127.0.0.1:29501|US"
  rotation: per_connection
  rotation_ttl_s: 60
"#;
    let cfg = WrouterConfig::from_yaml(w).unwrap();
    assert_eq!(cfg.api.port, 18787);
    assert_eq!(cfg.proxy.max_conns, 256);
    assert_eq!(cfg.server.scan_timeout_ms, 60_000);
    assert_eq!(cfg.pool.r#static.len(), 1);
    cfg.validate().unwrap();

    let mut bad = cfg.clone();
    bad.proxy.allow_lan = true;
    bad.proxy.auth_mode = "loopback".into();
    assert!(bad.validate().is_err());

    let mut weak = cfg.clone();
    weak.proxy.auth_token = "short".into();
    assert!(weak.validate().is_err());

    let mut negative = cfg.clone();
    negative.proxy.max_conns = -1;
    assert!(negative.validate().is_err());
    negative.proxy.max_conns = 256;
    negative.pool.rotation_ttl_s = -1;
    assert!(negative.validate().is_err());

    let mut bad_host = cfg;
    bad_host.api.allow_lan = true;
    bad_host.api.host = "not-an-ip".into();
    assert!(
        bad_host.validate().is_err(),
        "Go validates api.host as an IP even with allow_lan"
    );
}

#[test]
fn rejects_a_newer_schema_instead_of_ignoring_it() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("newer.db");
    {
        let conn = Connection::open(&path).unwrap();
        conn.pragma_update(None, "user_version", 99).unwrap();
    }
    assert!(matches!(
        Store::open(&path),
        Err(rr_store::StoreError::SchemaVersion {
            found: 99,
            supported: rr_store::schema::SCHEMA_VERSION
        })
    ));
}

#[test]
fn record_usage_retention_and_idempotency() {
    let (_dir, store) = temp_store();
    let now = now_s();
    let old = store
        .record_request(&req(now - 25 * 3600, "error"))
        .unwrap();
    let fresh = store.record_request(&req(now - 3600, "ok")).unwrap();
    assert!(old > 0 && fresh > old);

    let totals = store.usage_totals(90).unwrap();
    assert_eq!(totals.requests, 2);
    assert_eq!(totals.errors, 1);
    assert_eq!(totals.prompt_tokens, 20);
    assert_eq!(totals.cost_cents, 14);
    assert_eq!(store.usage_days(90).unwrap().len(), 2);

    let logs = store.request_logs(10).unwrap();
    assert_eq!(logs.len(), 2);
    assert_eq!(logs[0].id, fresh);
    assert_eq!(logs[0].combo_path, Vec::<String>::new());
    assert_eq!(store.search_requests("m", 10, None).unwrap().len(), 2);
    assert_eq!(store.request_stats(10).unwrap(), (2, 1));

    // An import-source aggregate older than 90 days must be pruned.
    store
        .replace_usage_source(
            "go-daily",
            &[UsageAggregate {
                day: day_from_unix_s(now - 100 * 86_400),
                requests: 5,
                ..Default::default()
            }],
        )
        .unwrap();
    let old_event = store
        .insert_event(&NewEvent {
            ts: Some(rfc3339_from_unix_s(now - 25 * 3600)),
            kind: "pool.lane.up".into(),
            ..Default::default()
        })
        .unwrap();
    assert!(old_event > 0);
    store
        .insert_event(&NewEvent {
            ts: Some(rfc3339_from_unix_s(now - 60)),
            kind: "pool.lane.up".into(),
            ..Default::default()
        })
        .unwrap();

    store
        .idempotency_put("k1", "hash-a", 200, "application/json", b"{}", 60_000)
        .unwrap();
    match store.idempotency_check("k1", "hash-a").unwrap() {
        IdempotencyLookup::Hit(r) => assert_eq!(r.response, b"{}"),
        other => panic!("expected hit, got {other:?}"),
    }
    assert!(matches!(
        store.idempotency_check("k1", "hash-b").unwrap(),
        IdempotencyLookup::Conflict(_)
    ));
    assert!(matches!(
        store
            .idempotency_put("k1", "hash-b", 200, "application/json", b"{}", 60_000)
            .unwrap_err(),
        rr_store::StoreError::IdempotencyConflict
    ));

    let report = store.prune(now_ms()).unwrap();
    assert_eq!(report.requests_deleted, 1);
    assert_eq!(report.events_deleted, 1);
    assert_eq!(report.usage_days_deleted, 1);
    assert_eq!(store.request_logs(10).unwrap().len(), 1);
    assert_eq!(store.usage_totals(90).unwrap().requests, 2);
    assert_eq!(store.usage_totals(90).unwrap().errors, 1);

    // Expired idempotency is a miss and is pruned.
    store
        .idempotency_put("k2", "h", 200, "text/plain", b"x", 0)
        .unwrap();
    assert!(matches!(
        store.idempotency_get("k2").unwrap(),
        IdempotencyLookup::Miss
    ));
    let report = store.prune(now_ms()).unwrap();
    assert!(report.idempotency_deleted >= 1);
}

#[test]
fn lanes_and_accounts_crud() {
    use rr_common::{Lane, LaneState};
    let (_dir, store) = temp_store();
    let lanes = vec![
        Lane {
            id: "l1".into(),
            proxy: "http://127.0.0.1:28000".into(),
            public_ip: Some("1.2.3.4".into()),
            group64: Some("2001:db8::/64".into()),
            state: LaneState::Up,
            score: 0.9,
            last_ok_ms: Some(123),
            last_error: None,
            gate_status: 0,
        },
        Lane {
            id: "l2".into(),
            proxy: "http://127.0.0.1:28001".into(),
            public_ip: None,
            group64: None,
            state: LaneState::Cooldown,
            score: 0.0,
            last_ok_ms: None,
            last_error: Some("429".into()),
            gate_status: 0,
        },
    ];
    store.replace_lanes(&lanes, 7).unwrap();
    let got = store.list_lanes().unwrap();
    assert_eq!(got.len(), 2);
    assert_eq!(got[0].state, LaneState::Up);
    assert_eq!(got[1].last_error.as_deref(), Some("429"));

    store
        .upsert_lane(
            &Lane {
                state: LaneState::Dead,
                ..lanes[0].clone()
            },
            8,
        )
        .unwrap();
    assert_eq!(store.list_lanes().unwrap()[0].state, LaneState::Dead);
    store.clear_lanes().unwrap();
    assert!(store.list_lanes().unwrap().is_empty());

    store
        .upsert_account(&AccountRecord {
            id: "arouter:key:home".into(),
            kind: "virtual_key".into(),
            label: "home".into(),
            key_hash: "h1".into(),
            secret_enc: "enc:v1:x".into(),
            external_id: Some("arouter:key:home".into()),
            ..Default::default()
        })
        .unwrap();
    store
        .upsert_account(&AccountRecord {
            id: "arouter:pool:p:h2".into(),
            kind: "provider_key".into(),
            provider: "p".into(),
            key_hash: "h2".into(),
            external_id: Some("arouter:pool:p:h2".into()),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(store.list_accounts(None).unwrap().len(), 2);
    assert_eq!(store.list_accounts(Some("virtual_key")).unwrap().len(), 1);
    assert!(store.delete_account("arouter:pool:p:h2").unwrap());
    assert_eq!(store.list_accounts(None).unwrap().len(), 1);
}

fn hash_file(path: &std::path::Path) -> u64 {
    let bytes = std::fs::read(path).unwrap();
    let mut h = DefaultHasher::new();
    bytes.hash(&mut h);
    h.finish()
}

fn go_fixture(path: &std::path::Path, now: i64) {
    let conn = Connection::open(path).unwrap();
    conn.execute_batch(
        r#"
CREATE TABLE request_log (
  id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT NOT NULL DEFAULT '', rid TEXT NOT NULL DEFAULT '',
  model TEXT NOT NULL DEFAULT '', requested_model TEXT NOT NULL DEFAULT '',
  provider TEXT NOT NULL DEFAULT '', account TEXT NOT NULL DEFAULT '',
  connection_id TEXT NOT NULL DEFAULT '', duration_ms INTEGER NOT NULL DEFAULT 0,
  prompt_tokens INTEGER NOT NULL DEFAULT 0, completion_tokens INTEGER NOT NULL DEFAULT 0,
  cache_read INTEGER NOT NULL DEFAULT 0, cache_write INTEGER NOT NULL DEFAULT 0,
  reasoning INTEGER NOT NULL DEFAULT 0, compressed INTEGER NOT NULL DEFAULT 0,
  combo_name TEXT NOT NULL DEFAULT '', combo_step_id TEXT NOT NULL DEFAULT '',
  combo_path TEXT NOT NULL DEFAULT '', status TEXT NOT NULL DEFAULT '',
  http_status INTEGER NOT NULL DEFAULT 0, error TEXT NOT NULL DEFAULT '',
  proxy TEXT NOT NULL DEFAULT '', waited_ms INTEGER NOT NULL DEFAULT 0,
  attempts INTEGER NOT NULL DEFAULT 0, retry_ms INTEGER NOT NULL DEFAULT 0,
  method TEXT NOT NULL DEFAULT '', path TEXT NOT NULL DEFAULT '',
  cost_usd INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE daily_usage (
  day TEXT PRIMARY KEY, requests INTEGER NOT NULL DEFAULT 0,
  prompt_tokens INTEGER NOT NULL DEFAULT 0, completion_tokens INTEGER NOT NULL DEFAULT 0,
  cache_read INTEGER NOT NULL DEFAULT 0, cache_write INTEGER NOT NULL DEFAULT 0,
  reasoning INTEGER NOT NULL DEFAULT 0, compressed INTEGER NOT NULL DEFAULT 0,
  cost_usd INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE keys (
  name TEXT PRIMARY KEY, key_hash TEXT NOT NULL UNIQUE, value_enc TEXT NOT NULL,
  quota_tokens INTEGER NOT NULL DEFAULT 0, quota_reqs INTEGER NOT NULL DEFAULT 0,
  budget_usd INTEGER NOT NULL DEFAULT 0, no_log INTEGER NOT NULL DEFAULT 0,
  models TEXT NOT NULL DEFAULT '[]', revoked INTEGER NOT NULL DEFAULT 0,
  usage_tokens INTEGER NOT NULL DEFAULT 0, usage_reqs INTEGER NOT NULL DEFAULT 0,
  usage_usd INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL DEFAULT ''
);
CREATE TABLE pool_keys (
  provider TEXT NOT NULL, key_hash TEXT NOT NULL, value_enc TEXT NOT NULL DEFAULT '',
  failures INTEGER NOT NULL DEFAULT 0, disabled INTEGER NOT NULL DEFAULT 0,
  disabled_until TEXT, backoff_level INTEGER NOT NULL DEFAULT 0,
  rate_limited_until TEXT, last_err TEXT NOT NULL DEFAULT '',
  PRIMARY KEY (provider, key_hash)
);
CREATE TABLE audit (
  id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT NOT NULL DEFAULT '',
  actor TEXT NOT NULL, action TEXT NOT NULL, detail TEXT NOT NULL DEFAULT ''
);
CREATE TABLE proxies_log (
  id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT NOT NULL DEFAULT '',
  proxy TEXT NOT NULL DEFAULT '', action TEXT NOT NULL DEFAULT '',
  ok INTEGER NOT NULL DEFAULT 0, latency_ms INTEGER NOT NULL DEFAULT 0,
  error TEXT NOT NULL DEFAULT ''
);
"#,
    )
    .unwrap();
    let old = rfc3339_from_unix_s(now - 48 * 3600);
    let fresh = rfc3339_from_unix_s(now - 3600);
    for (id, ts, status, model) in [
        (1_i64, old.clone(), "ok", "old-model"),
        (2, fresh.clone(), "error", "fresh-model"),
    ] {
        conn.execute(
            "INSERT INTO request_log(id, ts, rid, model, requested_model, provider, account,
                 connection_id, duration_ms, prompt_tokens, completion_tokens, cache_read,
                 cache_write, reasoning, compressed, combo_name, combo_step_id, combo_path,
                 status, http_status, error, proxy, waited_ms, attempts, retry_ms, method, path,
                 cost_usd)
             VALUES(?,?,?,?,?,'p','a','c',10,10,5,1,2,3,0,'','','[]',?,?,?,'http://proxy',0,0,0,'POST','/v1/chat/completions',7)",
            params![id, ts, format!("r{id}"), model, model, status, if status == "error" { 500 } else { 200 }, if status == "error" { "boom" } else { "" }],
        )
        .unwrap();
    }
    let old_day = day_from_unix_s(now - 48 * 3600);
    let fresh_day = day_from_unix_s(now - 3600);
    let extra_day = day_from_unix_s(now - 4 * 86_400);
    for (day, reqs) in [(old_day, 1_i64), (fresh_day, 1), (extra_day, 7)] {
        conn.execute(
            "INSERT INTO daily_usage(day, requests, prompt_tokens, completion_tokens, cache_read,
                 cache_write, reasoning, compressed, cost_usd)
             VALUES(?,?,1,1,0,0,0,0,2)",
            params![day, reqs],
        )
        .unwrap();
    }
    conn.execute(
        "INSERT INTO keys(name, key_hash, value_enc, quota_tokens, models, revoked, usage_tokens)
         VALUES('home','h1','enc:v1:abc',1000,'[\"m\"]',0,55)",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO pool_keys(provider, key_hash, value_enc, failures, disabled, last_err)
         VALUES('p','h2','enc:v1:def',2,1,'429')",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO audit(ts, actor, action, detail) VALUES(?,'admin','config.save','ok')",
        params![fresh],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO proxies_log(ts, proxy, action, ok, latency_ms, error)
         VALUES(?,'http://127.0.0.1:28000','acquire',1,4,'')",
        params![fresh],
    )
    .unwrap();
}

#[test]
fn imports_go_state_idempotently_and_read_only() {
    let dir = tempfile::tempdir().unwrap();
    let go_path = dir.path().join("state.db");
    let now = now_s();
    go_fixture(&go_path, now);
    let before = hash_file(&go_path);

    let store = Store::open(dir.path().join("rr.db")).unwrap();
    let report = import_go_state(&go_path, &store, ImportOptions::default()).unwrap();
    assert_eq!(report.request_log_rows, 2);
    assert_eq!(report.detailed_requests_inserted, 1);
    assert_eq!(report.usage_aggregate_rows, 2);
    assert_eq!(
        report.daily_usage_rows, 1,
        "only the day absent from request_log"
    );
    assert_eq!(report.keys, 1);
    assert_eq!(report.pool_keys, 1);
    assert_eq!(report.audit_events, 1);
    assert_eq!(report.proxy_events, 1);

    assert_eq!(hash_file(&go_path), before, "source DB must not change");
    assert_eq!(store.request_logs(10).unwrap().len(), 1);
    let totals = store.usage_totals(90).unwrap();
    assert_eq!(totals.requests, 9, "2 request_log rows + 7 daily fallback");
    assert_eq!(totals.errors, 1);
    let accounts = store.list_accounts(None).unwrap();
    assert_eq!(accounts.len(), 2);
    assert!(accounts
        .iter()
        .any(|a| a.kind == "virtual_key" && a.label == "home"));
    assert!(accounts
        .iter()
        .any(|a| a.kind == "provider_key" && a.provider == "p"));
    assert_eq!(store.recent_events(10).unwrap().len(), 2);

    // Second import: detailed rows dedup, aggregates replaced not doubled.
    let report = import_go_state(&go_path, &store, ImportOptions::default()).unwrap();
    assert_eq!(report.detailed_requests_inserted, 0);
    assert_eq!(store.request_logs(10).unwrap().len(), 1);
    assert_eq!(store.usage_totals(90).unwrap().requests, 9);
    assert_eq!(store.recent_events(10).unwrap().len(), 2);
}

#[test]
fn importer_handles_partial_go_schemas() {
    let dir = tempfile::tempdir().unwrap();
    let go_path = dir.path().join("old-state.db");
    let now = now_s();
    let conn = Connection::open(&go_path).unwrap();
    conn.execute_batch(
        "CREATE TABLE request_log (id INTEGER PRIMARY KEY, ts TEXT, model TEXT, status TEXT);
         INSERT INTO request_log(id, ts, model, status)
         VALUES(1, '2026-12-11T10:00:00Z', 'm', 'ok');",
    )
    .unwrap();
    drop(conn);
    let store = Store::open(dir.path().join("rr.db")).unwrap();
    let report = import_go_state(&go_path, &store, ImportOptions::default()).unwrap();
    assert_eq!(report.request_log_rows, 1);
    // 2026-12-11 may be outside the 24 h detail window; the aggregate still
    // imports if it is inside 90 days. The row must parse either way.
    let logs = store.request_logs(10).unwrap();
    if report.detailed_requests_inserted == 1 {
        assert_eq!(logs[0].model, "m");
        assert_eq!(logs[0].status, "ok");
    }
    let _ = now;
}
