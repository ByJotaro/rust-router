//! Four-level request ledger.
//!
//! Every gateway turn crosses four observability levels:
//!   1. the client request body as received,
//!   2. the exact upstream request (url, headers, body) per attempt,
//!   3. the upstream response head and, for non-stream turns, its body,
//!   4. the token usage the upstream reported.
//!
//! Implementations must never block the response path: the no-op ledger is
//! the default, the memory ledger is for tests, and the JSONL ledger appends
//! one record per line under `--data-root`.

use std::collections::HashMap;
use std::fs::OpenOptions;
use std::io::Write;
use std::path::PathBuf;
use std::sync::Mutex;

use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::stream::Usage;

/// Level 1: the client's request.
#[derive(Clone, Debug, Serialize)]
pub struct RequestRecord {
    /// The JSONL envelope already carries the request id; skip the duplicate
    /// key while keeping the field for in-memory consumers.
    #[serde(skip_serializing)]
    pub id: String,
    pub rid: Option<String>,
    pub method: String,
    pub path: String,
    pub model: String,
    pub stream: bool,
    pub body: Bytes,
}

/// Level 2: one upstream attempt.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct UpstreamRecord {
    pub provider: String,
    pub url: String,
    pub model: String,
    /// Zero-based attempt index inside the router loop. The journal derives
    /// `attempts = max(attempt) + 1`, so the first try is still 1 there.
    pub attempt: u32,
    pub headers: Vec<(String, String)>,
    pub body: Bytes,
    /// The egress proxy used for this attempt, when one was selected.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub proxy: Option<String>,
    /// Pool lane identity leased for this attempt. Empty for direct lanes and
    /// for gated attempts that ran without a pool.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lane_id: Option<String>,
    /// Public egress address the pool reported for the leased lane.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub public_ip: Option<String>,
    /// IPv6 /64 group of the egress, from the pool lease or derived from the
    /// lease's own IPv6 address. Never guessed for an IPv4 anycast address.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group64: Option<String>,
    /// Wall time the pool spent handing out the lane before the attempt.
    #[serde(default)]
    pub wait_ms: i64,
    /// Wall time already spent in this turn before the attempt started.
    #[serde(default)]
    pub retry_ms: i64,
    /// Account label when the serving layer knows one (pool account or
    /// virtual key). None when it is not available at this level.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account: Option<String>,
    /// Combo graph identity; None for ordinary (non-combo) calls.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub combo_name: Option<String>,
    /// Combo graph walk trace; None for ordinary calls.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub combo_path: Option<String>,
}

/// Header names whose values are credentials, never diagnostics.
pub fn is_sensitive_header(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "authorization"
            | "proxy-authorization"
            | "x-api-key"
            | "api-key"
            | "x-goog-api-key"
            | "cookie"
            | "set-cookie"
            | "x-admin-token"
            | "x-ui-token"
            | "x-auth-token"
    )
}

/// Redact credential headers while preserving names and order.
pub fn redact_headers(headers: &mut [(String, String)]) {
    for (name, value) in headers.iter_mut() {
        if is_sensitive_header(name) {
            *value = "[redacted]".to_string();
        }
    }
}

/// Redact credentials embedded in a URL: query values with a credential-like
/// key, and userinfo in the authority.
pub fn redact_url(url: &str) -> String {
    let mut out = url.to_string();
    if let Some((scheme, rest)) = out.split_once("://") {
        let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
        let (authority, tail) = rest.split_at(authority_end);
        if let Some((userinfo, host)) = authority.rsplit_once('@') {
            if !userinfo.is_empty() {
                out = format!("{scheme}://[redacted]@{host}{tail}");
            }
        }
    }
    let Some((base, query)) = out.split_once('?') else {
        return out;
    };
    let redacted = query
        .split('&')
        .map(|part| {
            let (key, _) = part.split_once('=').unwrap_or((part, ""));
            let lower = key.to_ascii_lowercase();
            if matches!(
                lower.as_str(),
                "key"
                    | "api_key"
                    | "apikey"
                    | "token"
                    | "access_token"
                    | "auth"
                    | "secret"
                    | "password"
            ) {
                format!("{key}=[redacted]")
            } else {
                part.to_string()
            }
        })
        .collect::<Vec<_>>()
        .join("&");
    format!("{base}?{redacted}")
}

/// Apply credential redaction to an upstream record before any sink sees it.
pub fn redact_upstream(rec: &mut UpstreamRecord) {
    rec.url = redact_url(&rec.url);
    if let Some(proxy) = rec.proxy.as_mut() {
        *proxy = redact_url(proxy);
    }
    redact_headers(&mut rec.headers);
}

/// Level 3: the upstream response.
#[derive(Clone, Debug, Serialize)]
pub struct ResponseRecord {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub streamed: bool,
    pub body: Bytes,
}

pub trait Ledger: Send + Sync {
    fn request(&self, rec: RequestRecord);
    fn upstream(&self, id: &str, rec: UpstreamRecord);
    fn response(&self, id: &str, rec: ResponseRecord);
    fn usage(&self, id: &str, usage: &Usage);
    /// First useful token/answer frame reached the client for this turn.
    /// Measured from request start by the store-backed ledger. Default no-op.
    fn first_token(&self, _id: &str) {}
    /// Replace the cost table used for subsequent turns. The default keeps
    /// sinks that do not account money unchanged.
    fn set_prices(&self, _prices: HashMap<String, Price>) {}
}

/// USD prices per one million tokens for one provider.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Price {
    pub input_per_1m: f64,
    pub output_per_1m: f64,
}

impl Price {
    /// Whole cents for one turn, rounded to the nearest cent.
    pub fn cents(&self, prompt_tokens: i64, completion_tokens: i64) -> i64 {
        let prompt = prompt_tokens.max(0) as f64;
        let completion = completion_tokens.max(0) as f64;
        let usd = (prompt * self.input_per_1m + completion * self.output_per_1m) / 1_000_000.0;
        (usd * 100.0).round() as i64
    }
}

/// Default ledger: records nothing and never allocates.
#[derive(Debug, Default)]
pub struct NoopLedger;

impl Ledger for NoopLedger {
    fn request(&self, _rec: RequestRecord) {}
    fn upstream(&self, _id: &str, _rec: UpstreamRecord) {}
    fn response(&self, _id: &str, _rec: ResponseRecord) {}
    fn usage(&self, _id: &str, _usage: &Usage) {}
}

/// Fan one turn out to several ledgers (SQLite plus the optional JSONL tail).
#[derive(Default)]
pub struct TeeLedger {
    sinks: Vec<std::sync::Arc<dyn Ledger>>,
}

impl TeeLedger {
    pub fn new(sinks: Vec<std::sync::Arc<dyn Ledger>>) -> Self {
        Self { sinks }
    }

    pub fn push(&mut self, sink: std::sync::Arc<dyn Ledger>) {
        self.sinks.push(sink);
    }

    pub fn is_empty(&self) -> bool {
        self.sinks.is_empty()
    }
}

impl Ledger for TeeLedger {
    fn request(&self, rec: RequestRecord) {
        for sink in &self.sinks {
            sink.request(rec.clone());
        }
    }
    fn upstream(&self, id: &str, rec: UpstreamRecord) {
        for sink in &self.sinks {
            sink.upstream(id, rec.clone());
        }
    }
    fn response(&self, id: &str, rec: ResponseRecord) {
        for sink in &self.sinks {
            sink.response(id, rec.clone());
        }
    }
    fn usage(&self, id: &str, usage: &Usage) {
        for sink in &self.sinks {
            sink.usage(id, usage);
        }
    }
    fn first_token(&self, id: &str) {
        for sink in &self.sinks {
            sink.first_token(id);
        }
    }
    fn set_prices(&self, prices: HashMap<String, Price>) {
        for sink in &self.sinks {
            sink.set_prices(prices.clone());
        }
    }
}

/// Test ledger: keeps the last capture per level in memory.
#[derive(Debug, Default)]
pub struct MemoryLedger {
    requests: Mutex<Vec<RequestRecord>>,
    upstream: Mutex<HashMap<String, Vec<UpstreamRecord>>>,
    responses: Mutex<HashMap<String, Vec<ResponseRecord>>>,
    usages: Mutex<HashMap<String, Vec<Usage>>>,
}

impl MemoryLedger {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn requests(&self) -> Vec<RequestRecord> {
        self.requests.lock().unwrap().clone()
    }

    pub fn upstream_records(&self, id: &str) -> Vec<UpstreamRecord> {
        self.upstream
            .lock()
            .unwrap()
            .get(id)
            .cloned()
            .unwrap_or_default()
    }

    pub fn responses(&self, id: &str) -> Vec<ResponseRecord> {
        self.responses
            .lock()
            .unwrap()
            .get(id)
            .cloned()
            .unwrap_or_default()
    }

    pub fn usages(&self, id: &str) -> Vec<Usage> {
        self.usages
            .lock()
            .unwrap()
            .get(id)
            .cloned()
            .unwrap_or_default()
    }
}

impl Ledger for MemoryLedger {
    fn request(&self, rec: RequestRecord) {
        self.requests.lock().unwrap().push(rec);
    }
    fn upstream(&self, id: &str, rec: UpstreamRecord) {
        self.upstream
            .lock()
            .unwrap()
            .entry(id.to_string())
            .or_default()
            .push(rec);
    }
    fn response(&self, id: &str, rec: ResponseRecord) {
        self.responses
            .lock()
            .unwrap()
            .entry(id.to_string())
            .or_default()
            .push(rec);
    }
    fn usage(&self, id: &str, usage: &Usage) {
        self.usages
            .lock()
            .unwrap()
            .entry(id.to_string())
            .or_default()
            .push(*usage);
    }
}

/// Append-only JSONL ledger. Serialization happens in the caller thread; the
/// file lock only spans one line so a slow disk cannot serialize turns.
#[derive(Debug)]
pub struct JsonlLedger {
    path: PathBuf,
    lock: Mutex<()>,
}

impl JsonlLedger {
    pub fn new(path: PathBuf) -> std::io::Result<Self> {
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        Ok(Self {
            path,
            lock: Mutex::new(()),
        })
    }

    fn append<T: Serialize>(&self, level: &str, id: &str, value: &T) {
        #[derive(Serialize)]
        struct Line<'a, T> {
            level: &'a str,
            id: &'a str,
            #[serde(flatten)]
            value: &'a T,
        }
        let Ok(json) = serde_json::to_vec(&Line { level, id, value }) else {
            return;
        };
        let _guard = self.lock.lock().unwrap();
        if let Ok(mut f) = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)
        {
            // Bytes are recorded as UTF-8-lossy arrays? serde serializes Bytes
            // as a byte array natively; write the line and a newline.
            let _ = f.write_all(&json);
            let _ = f.write_all(b"\n");
        }
    }
}

impl Ledger for JsonlLedger {
    fn request(&self, rec: RequestRecord) {
        let id = rec.id.clone();
        self.append("request", &id, &rec);
    }
    fn upstream(&self, id: &str, mut rec: UpstreamRecord) {
        redact_upstream(&mut rec);
        self.append("upstream", id, &rec);
    }
    fn response(&self, id: &str, rec: ResponseRecord) {
        self.append("response", id, &rec);
    }
    fn usage(&self, id: &str, usage: &Usage) {
        self.append("usage", id, usage);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memory_ledger_captures_all_four_levels() {
        let l = MemoryLedger::new();
        l.request(RequestRecord {
            id: "r1".into(),
            rid: None,
            method: "POST".into(),
            path: "/v1/chat/completions".into(),
            model: "m".into(),
            stream: false,
            body: Bytes::from_static(b"{}"),
        });
        l.upstream(
            "r1",
            UpstreamRecord {
                provider: "p".into(),
                url: "http://up/v1/chat/completions".into(),
                model: "m".into(),
                attempt: 0,
                headers: vec![],
                body: Bytes::from_static(b"{\"model\":\"m\"}"),
                proxy: None,
                ..UpstreamRecord::default()
            },
        );
        l.response(
            "r1",
            ResponseRecord {
                status: 200,
                headers: vec![],
                streamed: false,
                body: Bytes::from_static(b"{\"choices\":[]}"),
            },
        );
        l.usage("r1", &Usage::default());
        assert_eq!(l.requests().len(), 1);
        assert_eq!(l.upstream_records("r1").len(), 1);
        assert_eq!(l.responses("r1").len(), 1);
        assert_eq!(l.usages("r1").len(), 1);
    }

    #[test]
    fn redaction_strips_credentials_from_headers_and_url() {
        let mut rec = UpstreamRecord {
            provider: "p".into(),
            url: "https://user:pass@up.example/v1/chat?api_key=SECRET&model=m".into(),
            model: "m".into(),
            attempt: 0,
            headers: vec![
                ("authorization".into(), "Bearer sk-secret".into()),
                ("x-api-key".into(), "sk-other".into()),
                ("content-type".into(), "application/json".into()),
            ],
            body: Bytes::from_static(b"{}"),
            proxy: Some("http://127.0.0.1:1".into()),
            ..UpstreamRecord::default()
        };
        redact_upstream(&mut rec);
        let json = serde_json::to_string(&rec).unwrap();
        assert!(!json.contains("sk-secret"), "{json}");
        assert!(!json.contains("sk-other"), "{json}");
        assert!(!json.contains("user:pass"), "{json}");
        assert!(!json.contains("SECRET"), "{json}");
        assert!(json.contains("[redacted]"), "{json}");
        assert!(json.contains("\"content-type\""), "{json}");
    }

    #[test]
    fn lane_telemetry_serializes_and_old_records_still_deserialize() {
        let rec = UpstreamRecord {
            provider: "p".into(),
            lane_id: Some("lane-1".into()),
            public_ip: Some("2a00:1::1".into()),
            group64: Some("2a00:1:2:3".into()),
            wait_ms: 42,
            retry_ms: 7,
            attempt: 2,
            account: Some("acct".into()),
            combo_name: Some("combo".into()),
            combo_path: Some("1:p:win".into()),
            ..UpstreamRecord::default()
        };
        let json = serde_json::to_string(&rec).unwrap();
        assert!(json.contains("\"lane_id\":\"lane-1\""));
        assert!(json.contains("\"wait_ms\":42"));
        // A record written before the extension has none of the new keys and
        // must still deserialize with neutral defaults.
        let old: UpstreamRecord = serde_json::from_str(
            r#"{"provider":"p","url":"u","model":"m","attempt":0,"headers":[],"body":[]}"#,
        )
        .unwrap();
        assert_eq!(old.attempt, 0);
        assert!(old.lane_id.is_none());
        assert_eq!(old.wait_ms, 0);
    }

    #[test]
    fn price_cents_use_per_million_units() {
        let price = Price {
            input_per_1m: 10.0,
            output_per_1m: 30.0,
        };
        assert_eq!(price.cents(1_000_000, 1_000_000), 4000);
        assert_eq!(price.cents(0, 0), 0);
        assert_eq!(price.cents(1, 0), 0);
    }
}
