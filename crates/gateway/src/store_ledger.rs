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
    attempts: u32,
    provider: String,
    upstream_model: String,
    proxy: String,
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

    pub fn usage_days(&self, days: u32) -> Vec<UsageDayRow> {
        self.store().usage_days(days).unwrap_or_default()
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
            account: String::new(),
            connection_id: String::new(),
            lane_id: String::new(),
            group64: String::new(),
            public_ip: String::new(),
            status: if ok { "ok".into() } else { "error".into() },
            http_status: i64::from(status),
            error,
            proxy: pending.proxy,
            method: pending.request.method,
            path: pending.request.path,
            duration_ms: pending.started.elapsed().as_millis() as i64,
            waited_ms: 0,
            attempts: i64::from(pending.attempts),
            retry_ms: pending.started.elapsed().as_millis() as i64,
            prompt_tokens: usage.prompt_tokens,
            completion_tokens: usage.completion_tokens,
            cache_read: usage.cache_read,
            cache_write: usage.cache_write,
            reasoning: usage.reasoning,
            compressed: usage.compressed,
            cost_cents,
            combo_name: String::new(),
            combo_step_id: String::new(),
            combo_path: Vec::new(),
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
            pending.attempts = pending.attempts.saturating_add(1);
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
}
