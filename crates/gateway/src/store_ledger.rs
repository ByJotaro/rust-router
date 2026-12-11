//! SQLite-backed four-level ledger.
//!
//! The ledger keeps one `requests` row per turn plus the daily `usage`
//! aggregate. A turn arrives as four calls (request, upstream, response,
//! usage); the adapter accumulates them and writes once the turn is complete.
//! Error turns complete at the response level, successful turns at usage.
//!
//! Credentials never reach the store: the router redacts upstream records,
//! and the adapter redacts again before retaining anything.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use rr_common::Lane;
use rr_store::{
    EventRow, NewEvent, NewRequest, RequestRow, Store, StoreError, UsageDayRow, UsageProviderRow,
};

use crate::ledger::{
    redact_upstream, Ledger, Price, RequestRecord, ResponseRecord, UpstreamRecord,
};
use crate::stream::Usage;

/// A pending turn older than this is dropped; it cannot be completed by a
/// late callback forever.
const PENDING_TTL: Duration = Duration::from_secs(15 * 60);
const MAX_PENDING: usize = 4096;
const ERROR_BODY_LIMIT: usize = 4096;

struct Pending {
    request: RequestRecord,
    /// Highest attempt index observed (+1 at write time), 0 when no upstream
    /// attempt was ever recorded for the turn.
    attempts: i64,
    provider: String,
    upstream_model: String,
    proxy: String,
    lane_id: String,
    public_ip: String,
    group64: String,
    account: String,
    combo_name: String,
    combo_path: Vec<String>,
    /// Acquire wait of the served (last) attempt.
    wait_ms: i64,
    /// Retry cost reported by the router for the served attempt.
    retry_ms: i64,
    /// Start of the last upstream attempt, so `retry_ms` can be derived as
    /// "wall time before the served attempt" when the router left it at 0.
    last_attempt_at: Option<Instant>,
    started: Instant,
    response: Option<ResponseRecord>,
    usage: Option<Usage>,
}

/// SQLite ledger adapter. Cheap synchronous writes; `Connection` is wrapped
/// in a mutex because SQLite is single-writer.
pub struct StoreLedger {
    store: Mutex<Store>,
    pending: Mutex<HashMap<String, Pending>>,
    prices: Mutex<HashMap<String, Price>>,
    path: PathBuf,
}

impl StoreLedger {
    pub fn open(path: impl Into<PathBuf>) -> Result<Self, StoreError> {
        let path = path.into();
        let store = Store::open(&path)?;
        Ok(Self {
            store: Mutex::new(store),
            pending: Mutex::new(HashMap::new()),
            prices: Mutex::new(HashMap::new()),
            path,
        })
    }

    pub fn open_in_memory() -> Result<Self, StoreError> {
        Ok(Self {
            store: Mutex::new(Store::open_in_memory()?),
            pending: Mutex::new(HashMap::new()),
            prices: Mutex::new(HashMap::new()),
            path: PathBuf::new(),
        })
    }

    pub fn path(&self) -> &PathBuf {
        &self.path
    }

    fn store(&self) -> std::sync::MutexGuard<'_, Store> {
        self.store
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn pending(&self) -> std::sync::MutexGuard<'_, HashMap<String, Pending>> {
        self.pending
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Persist a log/event row. Best effort: a ledger failure must never take
    /// the response path down.
    pub fn event(&self, event: NewEvent) {
        let _ = self.store().insert_event(&event);
    }

    pub fn replace_lanes(&self, lanes: &[Lane], epoch: u64) {
        let _ = self.store().replace_lanes(lanes, epoch);
    }

    pub fn usage_totals(&self, days: u32) -> Option<UsageDayRow> {
        self.store().usage_totals(days).ok()
    }

    pub fn usage_by_provider(&self, days: u32) -> Vec<UsageProviderRow> {
        self.store().usage_by_provider(days).unwrap_or_default()
    }

    pub fn usage_by_model(&self, days: u32) -> Result<Vec<rr_store::UsageModelRow>, StoreError> {
        self.store().usage_by_model(days)
    }

    pub fn usage_days(&self, days: u32) -> Vec<UsageDayRow> {
        self.store().usage_days(days).unwrap_or_default()
    }

    pub fn usage_day_models(
        &self,
        days: u32,
    ) -> Result<Vec<rr_store::UsageDayModelRow>, StoreError> {
        self.store().usage_day_models(days)
    }

    pub fn list_lanes(&self) -> Vec<Lane> {
        self.store().list_lanes().unwrap_or_default()
    }

    pub fn recent_events(&self, limit: u32) -> Vec<EventRow> {
        self.store().recent_events(limit).unwrap_or_default()
    }

    /// Request journal, newest first. The UI treats this as process history:
    /// an empty ledger is honest, a query failure is surfaced by the caller.
    pub fn request_logs(&self, limit: u32) -> Result<Vec<RequestRow>, StoreError> {
        self.store().request_logs(limit)
    }

    pub fn query_requests(
        &self,
        query: &rr_store::RequestQuery,
    ) -> Result<Vec<RequestRow>, StoreError> {
        self.store().query_requests(query)
    }

    pub fn request_by_id(&self, id: i64) -> Result<Option<RequestRow>, StoreError> {
        self.store().request_by_id(id)
    }

    pub fn export_requests(&self, limit: u32) -> Result<Vec<RequestRow>, StoreError> {
        self.store().export_requests(limit)
    }

    pub fn clear_requests(&self) -> Result<i64, StoreError> {
        self.store().clear_requests()
    }

    pub fn egress_events(
        &self,
        limit: u32,
        since: Option<&str>,
    ) -> Result<Vec<EventRow>, StoreError> {
        self.store().egress_events(limit, since)
    }

    pub fn clear_egress_events(&self) -> Result<i64, StoreError> {
        self.store().clear_egress_events()
    }

    fn flush(&self, id: &str) -> Option<NewRequest> {
        let pending = {
            let mut map = self.pending();
            map.remove(id)
        }?;
        let response = pending.response?;
        let status = response.status;
        let ok = (200..300).contains(&status);
        let error = if ok {
            String::new()
        } else {
            truncate_utf8(&response.body, ERROR_BODY_LIMIT)
        };
        let usage = pending.usage.unwrap_or_default();
        let elapsed_ms = pending.started.elapsed().as_millis() as i64;
        // Retry cost excludes the served attempt's own time: use the router's
        // number when it reported one, otherwise measure up to the last
        // attempt start. A first-try request is honestly 0.
        let retry_ms = if pending.retry_ms > 0 {
            pending.retry_ms
        } else if pending.attempts > 1 {
            pending
                .last_attempt_at
                .map(|at| at.saturating_duration_since(pending.started).as_millis() as i64)
                .unwrap_or(0)
                .min(elapsed_ms)
        } else {
            0
        };
        let model = if pending.upstream_model.is_empty() {
            pending.request.model.clone()
        } else {
            pending.upstream_model.clone()
        };
        let provider = if pending.provider.is_empty() {
            pending
                .request
                .model
                .split('/')
                .next()
                .unwrap_or("")
                .to_string()
        } else {
            pending.provider
        };
        // Go resolves a price by the actual model id first and falls back to
        // the provider row; keep that order so a provider serving several
        // priced models records the right cost.
        let cost_cents = {
            let prices = self
                .prices
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            prices
                .get(&model)
                .or_else(|| prices.get(&provider))
                .map(|price| price.cents(usage.prompt_tokens, usage.completion_tokens))
                .unwrap_or(0)
        };
        Some(NewRequest {
            ts: None,
            rid: pending
                .request
                .rid
                .unwrap_or_else(|| pending.request.id.clone()),
            model,
            requested_model: pending.request.model,
            provider,
            account: pending.account,
            connection_id: String::new(),
            lane_id: pending.lane_id,
            group64: pending.group64,
            public_ip: pending.public_ip,
            status: if ok { "ok".into() } else { "error".into() },
            http_status: i64::from(status),
            error,
            proxy: pending.proxy,
            method: pending.request.method,
            path: pending.request.path,
            duration_ms: elapsed_ms,
            waited_ms: pending.wait_ms.max(0),
            attempts: pending.attempts.max(0),
            retry_ms,
            prompt_tokens: usage.prompt_tokens,
            completion_tokens: usage.completion_tokens,
            cache_read: usage.cache_read,
            cache_write: usage.cache_write,
            reasoning: usage.reasoning,
            compressed: usage.compressed,
            cost_cents,
            combo_name: pending.combo_name,
            combo_step_id: String::new(),
            combo_path: pending.combo_path,
            external_id: Some(pending.request.id),
        })
    }

    fn write(&self, id: &str) {
        let Some(record) = self.flush(id) else {
            return;
        };
        let _ = self.store().record_request(&record);
    }
}

impl Ledger for StoreLedger {
    fn set_prices(&self, prices: HashMap<String, Price>) {
        *self
            .prices
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = prices;
    }
    fn request(&self, rec: RequestRecord) {
        let id = rec.id.clone();
        {
            let mut map = self.pending();
            // Bound memory if an upstream callback never completes a turn.
            let now = Instant::now();
            map.retain(|_, p| now.duration_since(p.started) < PENDING_TTL);
            if map.len() >= MAX_PENDING {
                map.clear();
            }
            map.insert(
                id,
                Pending {
                    request: rec,
                    attempts: 0,
                    provider: String::new(),
                    upstream_model: String::new(),
                    proxy: String::new(),
                    lane_id: String::new(),
                    public_ip: String::new(),
                    group64: String::new(),
                    account: String::new(),
                    combo_name: String::new(),
                    combo_path: Vec::new(),
                    wait_ms: 0,
                    retry_ms: 0,
                    last_attempt_at: None,
                    started: Instant::now(),
                    response: None,
                    usage: None,
                },
            );
        }
    }

    fn upstream(&self, id: &str, mut rec: UpstreamRecord) {
        redact_upstream(&mut rec);
        let mut map = self.pending();
        if let Some(pending) = map.get_mut(id) {
            // `attempt` is the router's 0-based loop index; the journal stores
            // the number of tries, so the first try is 1 (Go parity).
            pending.attempts = pending
                .attempts
                .max(i64::from(rec.attempt).saturating_add(1));
            pending.last_attempt_at = Some(Instant::now());
            apply_attempt_telemetry(pending, &rec);
            pending.provider = rec.provider;
            pending.upstream_model = rec.model;
            if let Some(proxy) = rec.proxy {
                pending.proxy = proxy;
            }
        }
    }

    fn response(&self, id: &str, rec: ResponseRecord) {
        let flush_now = {
            let mut map = self.pending();
            let Some(pending) = map.get_mut(id) else {
                return;
            };
            let done = !(200..300).contains(&rec.status);
            pending.response = Some(rec);
            done
        };
        if flush_now {
            self.write(id);
        }
    }

    fn usage(&self, id: &str, usage: &Usage) {
        {
            let mut map = self.pending();
            if let Some(pending) = map.get_mut(id) {
                pending.usage = Some(*usage);
            }
        }
        self.write(id);
    }
}

/// Merge one attempt's lane/account/combo telemetry into the pending turn.
/// The last attempt before the response is the served attempt (or the one
/// that produced the terminal error), so its identity wins; `retry_ms` only
/// moves forward when the router reported a non-zero value.
fn apply_attempt_telemetry(pending: &mut Pending, rec: &UpstreamRecord) {
    if let Some(lane_id) = &rec.lane_id {
        pending.lane_id = lane_id.clone();
    }
    if let Some(public_ip) = &rec.public_ip {
        pending.public_ip = public_ip.clone();
    }
    if let Some(group64) = &rec.group64 {
        pending.group64 = group64.clone();
    }
    if let Some(account) = &rec.account {
        pending.account = account.clone();
    }
    if let Some(combo_name) = &rec.combo_name {
        pending.combo_name = combo_name.clone();
    }
    if let Some(combo_path) = &rec.combo_path {
        pending.combo_path = parse_combo_path(combo_path);
    }
    pending.wait_ms = rec.wait_ms.max(0);
    if rec.retry_ms > 0 {
        pending.retry_ms = rec.retry_ms;
    }
}

/// The combo trace is a JSON array in the Go journal. A non-JSON value is
/// still useful as a single opaque step, so it is kept whole instead of
/// silently dropped.
fn parse_combo_path(raw: &str) -> Vec<String> {
    let raw = raw.trim();
    if raw.is_empty() {
        return Vec::new();
    }
    match serde_json::from_str::<Vec<String>>(raw) {
        Ok(path) => path,
        Err(_) => vec![raw.to_string()],
    }
}

fn truncate_utf8(bytes: &Bytes, limit: usize) -> String {
    if bytes.len() <= limit {
        return String::from_utf8_lossy(bytes).into_owned();
    }
    let mut cut = limit;
    while cut > 0 && !is_utf8_boundary(bytes, cut) {
        cut -= 1;
    }
    String::from_utf8_lossy(&bytes[..cut]).into_owned()
}

fn is_utf8_boundary(bytes: &[u8], index: usize) -> bool {
    index == 0 || (bytes[index] & 0b1100_0000) != 0b1000_0000
}

/// Pair of the store handle and the ledger trait object, so a process can use
/// the same SQLite file for writes and panel reads.
pub fn shared(path: impl Into<PathBuf>) -> Result<Arc<StoreLedger>, StoreError> {
    Ok(Arc::new(StoreLedger::open(path)?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temp_dir(label: &str) -> PathBuf {
        let root = std::env::temp_dir().join("rust-router-tests");
        let _ = std::fs::create_dir_all(&root);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let dir = root.join(format!("{label}-{}-{nanos}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn record(ledger: &StoreLedger, id: &str, status: u16) {
        ledger.request(RequestRecord {
            id: id.into(),
            rid: None,
            method: "POST".into(),
            path: "/v1/chat/completions".into(),
            model: "mock".into(),
            stream: false,
            body: Bytes::from_static(br#"{"model":"mock"}"#),
        });
        ledger.upstream(
            id,
            UpstreamRecord {
                provider: "mock".into(),
                url: "http://127.0.0.1:19100/v1/chat/completions".into(),
                model: "mock".into(),
                attempt: 0,
                headers: vec![("authorization".into(), "Bearer sk-secret".into())],
                body: Bytes::from_static(br#"{"model":"mock"}"#),
                proxy: None,
                ..Default::default()
            },
        );
        ledger.response(
            id,
            ResponseRecord {
                status,
                headers: vec![],
                streamed: false,
                body: Bytes::from_static(br#"{"usage":{"prompt_tokens":7,"completion_tokens":3}}"#),
            },
        );
        if (200..300).contains(&status) {
            ledger.usage(
                id,
                &Usage {
                    prompt_tokens: 7,
                    completion_tokens: 3,
                    total_tokens: 10,
                    ..Usage::default()
                },
            );
        }
    }

    #[test]
    fn usage_survives_reopen_and_credentials_are_not_stored() {
        let dir = temp_dir("store-ledger");
        let path = dir.join("arouter.db");
        {
            let ledger = StoreLedger::open(&path).unwrap();
            record(&ledger, "r1", 200);
        }
        let reopened = StoreLedger::open(&path).unwrap();
        let totals = reopened.usage_totals(90).unwrap();
        assert_eq!(totals.requests, 1, "one aggregate row");
        assert_eq!(totals.prompt_tokens, 7);
        assert_eq!(totals.completion_tokens, 3);
        let raw = std::fs::read(&path).unwrap();
        let hay = String::from_utf8_lossy(&raw);
        assert!(!hay.contains("sk-secret"), "credential leaked into sqlite");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn error_turn_flushes_at_response_level() {
        let dir = temp_dir("store-ledger-error");
        let ledger = StoreLedger::open(dir.join("arouter.db")).unwrap();
        record(&ledger, "r2", 503);
        let totals = ledger.usage_totals(90).unwrap();
        assert_eq!(totals.requests, 1);
        assert_eq!(totals.errors, 1);
        assert!(ledger.pending().is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn cost_is_computed_from_the_price_table() {
        let dir = temp_dir("store-ledger-cost");
        let ledger = StoreLedger::open(dir.join("arouter.db")).unwrap();
        ledger.set_prices(HashMap::from([(
            "mock".to_string(),
            Price {
                input_per_1m: 1_000_000.0,
                output_per_1m: 1_000_000.0,
            },
        )]));
        record(&ledger, "r3", 200);
        let totals = ledger.usage_totals(90).unwrap();
        // (7 + 3) tokens at $1 per token = $10 = 1000 cents.
        assert_eq!(totals.cost_cents, 1000);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn telemetry_maps_lane_account_and_retry_fields_into_the_row() {
        let dir = temp_dir("store-ledger-telemetry");
        let ledger = StoreLedger::open(dir.join("arouter.db")).unwrap();
        ledger.request(RequestRecord {
            id: "r-telemetry".into(),
            rid: Some("rid-1".into()),
            method: "POST".into(),
            path: "/v1/chat/completions".into(),
            model: "requested".into(),
            stream: false,
            body: Bytes::new(),
        });
        ledger.upstream(
            "r-telemetry",
            UpstreamRecord {
                provider: "prov".into(),
                url: "http://127.0.0.1:19100/v1/chat/completions".into(),
                model: "served-model".into(),
                attempt: 1,
                headers: Vec::new(),
                body: Bytes::new(),
                proxy: Some("http://127.0.0.1:8118".into()),
                lane_id: Some("lane-7".into()),
                public_ip: Some("2a00:1450:4001::1".into()),
                group64: Some("2a00:1450:4001::/64".into()),
                wait_ms: 37,
                retry_ms: 12,
                account: Some("acct-1".into()),
                combo_name: Some("combo-a".into()),
                combo_path: Some(r#"["step-1","step-2"]"#.into()),
            },
        );
        ledger.response(
            "r-telemetry",
            ResponseRecord {
                status: 200,
                headers: Vec::new(),
                streamed: false,
                body: Bytes::new(),
            },
        );
        ledger.usage(
            "r-telemetry",
            &Usage {
                prompt_tokens: 11,
                completion_tokens: 4,
                total_tokens: 15,
                ..Usage::default()
            },
        );
        let rows = ledger.request_logs(10).unwrap();
        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        assert_eq!(row.account, "acct-1");
        assert_eq!(row.lane_id, "lane-7");
        assert_eq!(row.public_ip, "2a00:1450:4001::1");
        assert_eq!(row.group64, "2a00:1450:4001::/64");
        assert_eq!(row.proxy, "http://127.0.0.1:8118");
        assert_eq!(row.waited_ms, 37);
        assert_eq!(row.retry_ms, 12);
        assert_eq!(
            row.attempts, 2,
            "attempt index 1 is the second try; the journal counts tries"
        );
        assert_eq!(row.combo_name, "combo-a");
        assert_eq!(row.combo_path, vec!["step-1", "step-2"]);
        assert_eq!(row.model, "served-model");
        assert_eq!(row.requested_model, "requested");
        assert_eq!(row.prompt_tokens, 11);
        assert_eq!(row.completion_tokens, 4);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn telemetry_defaults_stay_empty_and_attempt_count_is_one_on_first_try() {
        let dir = temp_dir("store-ledger-telemetry-empty");
        let ledger = StoreLedger::open(dir.join("arouter.db")).unwrap();
        record(&ledger, "r-plain", 200);
        let row = ledger.request_logs(10).unwrap().remove(0);
        assert_eq!(row.attempts, 1, "the first (and only) try");
        assert_eq!(row.waited_ms, 0);
        assert_eq!(row.retry_ms, 0);
        assert!(row.lane_id.is_empty());
        assert!(row.public_ip.is_empty());
        assert!(row.group64.is_empty());
        assert!(row.account.is_empty());
        assert!(row.combo_path.is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
