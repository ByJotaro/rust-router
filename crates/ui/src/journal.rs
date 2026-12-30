//! Request-journal state: filters, pagination, row detail and egress rows.
//!
//! The daemon owns the journal (`query_requests`/`request_detail`/`query_egress`);
//! this module only keeps the last page and renders it honestly. A missing
//! payload stays an error, never an empty journal.

use serde::Deserialize;

use crate::model::{EgressEvent, RequestRow, UiAction};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LogsBranch {
    Daemon,
    #[default]
    Request,
    Egress,
}

impl LogsBranch {
    pub fn next(self) -> Self {
        match self {
            Self::Request => Self::Egress,
            Self::Egress => Self::Daemon,
            Self::Daemon => Self::Request,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct JournalFilters {
    pub model: String,
    pub status: String,
    pub since: String,
    pub q: String,
}

impl JournalFilters {
    pub fn trimmed(&self) -> JournalFilters {
        JournalFilters {
            model: self.model.trim().to_owned(),
            status: self.status.trim().to_owned(),
            since: self.since.trim().to_owned(),
            q: self.q.trim().to_owned(),
        }
    }

    pub fn is_empty(&self) -> bool {
        let f = self.trimmed();
        f.model.is_empty() && f.status.is_empty() && f.since.is_empty() && f.q.is_empty()
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum JournalSource {
    /// Rows came with the snapshot (recent tail, no server filter).
    #[default]
    Snapshot,
    /// Rows came from a `query_requests` answer.
    Query,
}

#[derive(Clone, Debug, Default)]
pub struct JournalState {
    pub branch: LogsBranch,
    pub filters: JournalFilters,
    /// Local, page-scoped search. Kept separate from the server filters so
    /// typing never fires a `query_requests`; the Query button does that.
    pub local_q: String,
    pub hide_ok: bool,
    pub hide_retry: bool,
    pub hide_warn: bool,
    pub hide_err: bool,
    pub limit: u32,
    pub offset: u32,
    pub rows: Vec<RequestRow>,
    pub total: u64,
    pub source: JournalSource,
    pub loading: bool,
    pub error: Option<String>,
    pub notice: Option<String>,
    pub detail: Option<RequestDetail>,
    pub detail_error: Option<String>,
    /// Next page offset reported by `query_requests`; None means last page.
    pub next_offset: Option<u32>,
    pub confirm_clear: bool,
    pub export_format: String,
    pub export_notice: Option<String>,
    pub egress: Vec<EgressEvent>,
    pub egress_loaded: bool,
    pub egress_error: Option<String>,
}

impl JournalState {
    pub fn new() -> Self {
        Self {
            limit: 100,
            export_format: "csv".to_owned(),
            ..Self::default()
        }
    }

    /// Adopt the snapshot tail when no server-filtered page is loaded.
    pub fn sync_snapshot(&mut self, snap_requests: &[RequestRow], snap_total: u64) {
        if self.source == JournalSource::Query {
            return;
        }
        self.rows = snap_requests.to_vec();
        self.total = snap_total;
        self.offset = 0;
        self.next_offset = None;
        self.error = None;
    }

    pub fn query_action(&self) -> UiAction {
        let f = self.filters.trimmed();
        UiAction::QueryRequests {
            limit: self.limit.max(1),
            offset: self.offset,
            model: f.model,
            status: f.status,
            since: f.since,
            q: f.q,
        }
    }

    pub fn egress_query_action(&self) -> UiAction {
        UiAction::QueryEgress {
            limit: self.limit.max(1),
            since: self.filters.since.trim().to_owned(),
        }
    }

    pub fn export_action(&self) -> UiAction {
        let f = self.filters.trimmed();
        UiAction::ExportLogs {
            kind: match self.branch {
                LogsBranch::Egress => "egress".to_owned(),
                _ => "request".to_owned(),
            },
            format: self.export_format.clone(),
            limit: self.limit.saturating_mul(50).max(1_000),
            model: f.model,
            status: f.status,
            since: f.since,
            q: f.q,
        }
    }

    pub fn clear_action(&self) -> UiAction {
        UiAction::ClearLogs {
            kind: match self.branch {
                LogsBranch::Egress => "egress".to_owned(),
                _ => "request".to_owned(),
            },
        }
    }

    pub fn apply_page(&mut self, data: &serde_json::Value) {
        match parse_page_full(data) {
            Ok(page) => {
                self.offset = page.offset;
                // A query page may omit `total`. Never keep a stale snapshot
                // total (e.g. 412884) next to a 100-row answer: derive the
                // best known total from the page and its next offset.
                let fallback_total = u64::from(page.offset) + page.rows.len() as u64;
                self.total = if page.total > 0 {
                    page.total
                } else if let Some(next) = page.next_offset {
                    fallback_total.max(u64::from(next) + page.rows.len() as u64)
                } else {
                    fallback_total
                };
                self.next_offset = page.next_offset;
                self.rows = page.rows;
                self.error = None;
                self.source = JournalSource::Query;
                self.notice = None;
                let filtered = !self.filters.is_empty();
                if self.rows.is_empty() {
                    self.notice = Some(if filtered {
                        "no requests match the current filters".to_owned()
                    } else {
                        "the journal is empty".to_owned()
                    });
                }
            }
            Err(err) => self.error = Some(err),
        }
        self.loading = false;
    }

    pub fn apply_egress(&mut self, data: &serde_json::Value) {
        match parse_egress(data) {
            Ok(rows) => {
                self.egress = rows;
                self.egress_loaded = true;
                self.egress_error = None;
            }
            Err(err) => self.egress_error = Some(err),
        }
        self.loading = false;
    }

    pub fn can_prev(&self) -> bool {
        self.source == JournalSource::Query && self.offset > 0
    }

    pub fn can_next(&self) -> bool {
        self.source == JournalSource::Query && self.next_offset.is_some()
    }

    pub fn prev_page(&mut self) {
        self.offset = self.offset.saturating_sub(self.limit.max(1));
    }

    pub fn next_page(&mut self) {
        if let Some(next) = self.next_offset {
            self.offset = next;
        } else if self.can_next() {
            self.offset = self.offset.saturating_add(self.limit.max(1));
        }
    }

    pub fn sort_newest_first(&mut self) {
        self.rows
            .sort_by(|a, b| b.id.cmp(&a.id).then_with(|| b.ts_ms.cmp(&a.ts_ms)));
    }
}

/// One journal page. `total` is the server's global total when it sent one;
/// `count` alone is only the page size, never a total.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct PageData {
    pub rows: Vec<RequestRow>,
    pub total: u64,
    pub offset: u32,
    pub next_offset: Option<u32>,
}

/// Accept the gateway `{rows,count,limit,offset,next_offset}` shape, the
/// provisional `{requests,total}` shape, or a bare array.
pub fn parse_page_full(data: &serde_json::Value) -> Result<PageData, String> {
    #[derive(Deserialize, Default)]
    #[serde(default)]
    struct Page {
        requests: Vec<RequestRow>,
        rows: Vec<RequestRow>,
        total: u64,
        total_count: u64,
        count: u64,
        offset: u32,
        next_offset: u32,
    }
    if data.is_array() {
        let rows: Vec<RequestRow> =
            serde_json::from_value(data.clone()).map_err(|err| format!("requests: {err}"))?;
        let total = rows.len() as u64;
        return Ok(PageData {
            rows,
            total,
            offset: 0,
            next_offset: None,
        });
    }
    let page: Page =
        serde_json::from_value(data.clone()).map_err(|err| format!("requests: {err}"))?;
    let rows = if page.requests.is_empty() {
        page.rows
    } else {
        page.requests
    };
    let total = page.total.max(page.total_count);
    let next_offset = (page.next_offset > 0).then_some(page.next_offset);
    Ok(PageData {
        rows,
        total,
        offset: page.offset,
        next_offset,
    })
}

/// Tuple convenience for callers that only need the rows and a total guess.
pub fn parse_page(data: &serde_json::Value) -> Result<(Vec<RequestRow>, u64), String> {
    let page = parse_page_full(data)?;
    let total = if page.total > 0 {
        page.total
    } else if let Some(next) = page.next_offset {
        u64::from(next)
    } else {
        page.rows.len() as u64
    };
    Ok((page.rows, total))
}

#[allow(dead_code)]
fn parse_page_old(data: &serde_json::Value) -> Result<(Vec<RequestRow>, u64), String> {
    #[derive(Deserialize, Default)]
    #[serde(default)]
    struct Page {
        requests: Vec<RequestRow>,
        rows: Vec<RequestRow>,
        total: u64,
        total_count: u64,
    }
    if data.is_array() {
        let rows: Vec<RequestRow> =
            serde_json::from_value(data.clone()).map_err(|err| format!("requests: {err}"))?;
        let total = rows.len() as u64;
        return Ok((rows, total));
    }
    let page: Page =
        serde_json::from_value(data.clone()).map_err(|err| format!("requests: {err}"))?;
    let total = page.total.max(page.total_count);
    let rows = if page.requests.is_empty() {
        page.rows
    } else {
        page.requests
    };
    let total = if total == 0 { rows.len() as u64 } else { total };
    Ok((rows, total))
}

/// Accept `{egress:[...]}`, `{rows:[...]}`, or a bare array.
pub fn parse_egress(data: &serde_json::Value) -> Result<Vec<EgressEvent>, String> {
    #[derive(Deserialize, Default)]
    #[serde(default)]
    struct Wire {
        egress: Vec<EgressEvent>,
        rows: Vec<EgressEvent>,
    }
    if data.is_array() {
        return serde_json::from_value(data.clone()).map_err(|err| format!("egress: {err}"));
    }
    let wire: Wire =
        serde_json::from_value(data.clone()).map_err(|err| format!("egress: {err}"))?;
    Ok(if wire.egress.is_empty() {
        wire.rows
    } else {
        wire.egress
    })
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(default)]
pub struct AttemptRow {
    pub attempt: u32,
    pub provider: String,
    pub lane: String,
    pub proxy: String,
    pub status: u16,
    pub error: String,
    pub duration_ms: u64,
    pub waited_ms: u64,
    pub retry_ms: u64,
    pub at: String,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(default)]
pub struct UpstreamEvent {
    pub ts: String,
    pub kind: String,
    pub message: String,
    pub status: u16,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct RequestDetail {
    pub id: i64,
    pub ts: String,
    pub model: String,
    pub requested_model: String,
    pub provider: String,
    pub status: String,
    pub http_status: u16,
    pub error: String,
    pub duration_ms: u64,
    pub attempts: Vec<AttemptRow>,
    /// Attempt count reported by the row when per-attempt rows are absent.
    pub attempts_reported: i64,
    pub waited_ms: i64,
    pub retry_ms: i64,
    pub upstream: Vec<UpstreamEvent>,
    /// Raw payload so an unknown daemon shape is still inspectable.
    pub raw: serde_json::Value,
}

/// `attempts` is an array on the inspector shape and a count on `RequestRow`.
#[derive(Clone, Debug, Deserialize)]
#[serde(untagged)]
#[allow(dead_code)]
enum AttemptsWire {
    Rows(Vec<AttemptRow>),
    Count(i64),
    Other(serde_json::Value),
}

impl Default for AttemptsWire {
    fn default() -> Self {
        Self::Count(0)
    }
}

/// Parse the daemon's detail payload leniently: the row fields may sit at the
/// top level or under `request`, and attempts may be named `attempts`.
pub fn parse_detail(data: &serde_json::Value) -> Result<RequestDetail, String> {
    #[derive(Deserialize, Default)]
    #[serde(default)]
    struct Wire {
        id: i64,
        ts: String,
        model: String,
        requested_model: String,
        provider: String,
        status: String,
        http_status: u16,
        error: String,
        duration_ms: u64,
        request: Option<Box<Wire>>,
        row: Option<Box<Wire>>,
        attempts: AttemptsWire,
        waited_ms: i64,
        retry_ms: i64,
        upstream: Vec<UpstreamEvent>,
        events: Vec<UpstreamEvent>,
    }
    let wire: Wire =
        serde_json::from_value(data.clone()).map_err(|err| format!("request detail: {err}"))?;
    let (attempt_rows, attempts_reported) = match &wire.attempts {
        AttemptsWire::Rows(rows) => (rows.clone(), rows.len() as i64),
        AttemptsWire::Count(count) => (Vec::new(), *count),
        AttemptsWire::Other(_) => (Vec::new(), 0),
    };
    let mut detail = RequestDetail {
        id: wire.id,
        ts: wire.ts,
        model: wire.model,
        requested_model: wire.requested_model,
        provider: wire.provider,
        status: wire.status,
        http_status: wire.http_status,
        error: wire.error,
        duration_ms: wire.duration_ms,
        attempts: attempt_rows,
        attempts_reported,
        waited_ms: wire.waited_ms,
        retry_ms: wire.retry_ms,
        upstream: wire.upstream,
        raw: data.clone(),
    };
    if detail.upstream.is_empty() {
        detail.upstream = wire.events;
    }
    let nested = wire.request.or(wire.row);
    if let Some(inner) = nested {
        if detail.id == 0 {
            detail.id = inner.id;
        }
        if detail.ts.is_empty() {
            detail.ts = inner.ts;
        }
        if detail.model.is_empty() {
            detail.model = inner.model;
        }
        if detail.provider.is_empty() {
            detail.provider = inner.provider;
        }
        if detail.status.is_empty() {
            detail.status = inner.status;
        }
        if detail.http_status == 0 {
            detail.http_status = inner.http_status;
        }
        if detail.error.is_empty() {
            detail.error = inner.error;
        }
        if detail.duration_ms == 0 {
            detail.duration_ms = inner.duration_ms;
        }
        if detail.attempts.is_empty() {
            match &inner.attempts {
                AttemptsWire::Rows(rows) => detail.attempts = rows.clone(),
                AttemptsWire::Count(count) => detail.attempts_reported = *count,
                AttemptsWire::Other(_) => {}
            }
        }
        if detail.attempts_reported == 0 {
            detail.attempts_reported = match inner.attempts {
                AttemptsWire::Rows(ref rows) => rows.len() as i64,
                AttemptsWire::Count(count) => count,
                AttemptsWire::Other(_) => 0,
            };
        }
        if detail.waited_ms == 0 {
            detail.waited_ms = inner.waited_ms;
        }
        if detail.retry_ms == 0 {
            detail.retry_ms = inner.retry_ms;
        }
        if detail.upstream.is_empty() {
            detail.upstream = if inner.upstream.is_empty() {
                inner.events
            } else {
                inner.upstream
            };
        }
    }
    Ok(detail)
}

/// The daemon may answer an export with `{path}`, `{content}`/`{csv}`/`{text}`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ExportPayload {
    /// Server filename (`filename` on the wire); empty when none was sent.
    pub path: String,
    pub content: String,
    pub format: String,
    pub content_type: String,
    pub count: u64,
}

pub fn parse_export(data: &serde_json::Value) -> ExportPayload {
    #[derive(Deserialize, Default)]
    #[serde(default)]
    struct Wire {
        path: String,
        filename: String,
        content: String,
        csv: String,
        json: String,
        text: String,
        format: String,
        content_type: String,
        count: u64,
    }
    let wire: Wire = serde_json::from_value(data.clone()).unwrap_or_default();
    let content = if !wire.content.is_empty() {
        wire.content
    } else if !wire.csv.is_empty() {
        wire.csv
    } else if !wire.json.is_empty() {
        wire.json
    } else {
        wire.text
    };
    ExportPayload {
        path: if wire.path.is_empty() {
            wire.filename
        } else {
            wire.path
        },
        content,
        format: wire.format,
        content_type: wire.content_type,
        count: wire.count,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn page_parses_contract_object_and_bare_array() {
        let (rows, total) = parse_page(&json!({
            "requests": [{"id": 3, "model": "m", "status": "ok"}],
            "total": 42
        }))
        .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].id, 3);
        assert_eq!(total, 42);

        let (rows, total) = parse_page(&json!([
            {"id": 1}, {"id": 2}
        ]))
        .unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(total, 2);
    }

    #[test]
    fn actual_query_requests_page_uses_next_offset() {
        let mut state = JournalState {
            limit: 2,
            source: JournalSource::Snapshot,
            total: 1_000,
            ..JournalState::default()
        };
        state.apply_page(&json!({
            "rows": [{"id": 5}, {"id": 4}],
            "count": 2,
            "limit": 2,
            "offset": 4,
            "next_offset": 6
        }));
        assert_eq!(state.offset, 4);
        assert_eq!(state.rows.len(), 2);
        assert_eq!(state.next_offset, Some(6));
        assert!(state.can_next());
        state.next_page();
        assert_eq!(state.offset, 6);

        state.apply_page(&json!({
            "rows": [{"id": 1}],
            "count": 1,
            "limit": 2,
            "offset": 6,
            "next_offset": 0
        }));
        assert_eq!(state.next_offset, None);
        assert!(!state.can_next());
    }

    #[test]
    fn actual_detail_row_and_export_filename_parse() {
        let detail = parse_detail(&json!({
            "row": {"id": 11, "model": "muse", "provider": "opencode",
                    "status": "error", "http_status": 429, "error": "quota",
                    "attempts": 3, "waited_ms": 90, "retry_ms": 400}
        }))
        .unwrap();
        assert_eq!(detail.id, 11);
        assert_eq!(detail.model, "muse");
        assert_eq!(detail.http_status, 429);
        assert_eq!(detail.attempts_reported, 3);
        assert_eq!(detail.waited_ms, 90);

        let export = parse_export(&json!({
            "kind": "request",
            "format": "csv",
            "filename": "requests.csv",
            "count": 2,
            "content": "a,b\n1,2\n"
        }));
        assert_eq!(export.path, "requests.csv");
        assert_eq!(export.count, 2);
        assert_eq!(export.format, "csv");
    }

    #[test]
    fn pagination_state_respects_total() {
        let mut state = JournalState {
            limit: 100,
            total: 250,
            source: JournalSource::Query,
            next_offset: Some(100),
            ..JournalState::default()
        };
        assert!(state.can_next());
        assert!(!state.can_prev());
        state.next_page();
        assert_eq!(state.offset, 100);
        state.next_offset = Some(200);
        state.next_page();
        assert_eq!(state.offset, 200);
        state.next_offset = None;
        assert!(!state.can_next());
        state.prev_page();
        assert_eq!(state.offset, 100);
    }

    #[test]
    fn snapshot_tail_is_not_paged_by_query_arrows() {
        let mut state = JournalState::new();
        state.sync_snapshot(&[], 412_884);
        assert_eq!(state.total, 412_884);
        assert!(!state.can_next());
        assert!(!state.can_prev());
    }

    #[test]
    fn filters_and_query_action_match_contract_names() {
        let state = JournalState {
            filters: JournalFilters {
                model: " muse ".into(),
                status: "error".into(),
                since: "2026-12-11".into(),
                q: "429".into(),
            },
            limit: 50,
            offset: 100,
            ..JournalState::default()
        };
        let value = serde_json::to_value(state.query_action()).unwrap();
        assert_eq!(value["action"], "query_requests");
        assert_eq!(value["limit"], 50);
        assert_eq!(value["offset"], 100);
        assert_eq!(value["model"], "muse");
        assert_eq!(value["q"], "429");
    }

    #[test]
    fn detail_parses_nested_request_and_attempts() {
        let detail = parse_detail(&json!({
            "request": {"id": 9, "model": "muse", "provider": "opencode",
                        "status": "error", "http_status": 429, "error": "quota"},
            "attempts": [{"attempt": 1, "provider": "opencode", "status": 429,
                          "error": "quota", "waited_ms": 12, "retry_ms": 100}],
            "events": [{"kind": "gate", "message": "retry", "status": 429}]
        }))
        .unwrap();
        assert_eq!(detail.id, 9);
        assert_eq!(detail.model, "muse");
        assert_eq!(detail.attempts.len(), 1);
        assert_eq!(detail.attempts_reported, 1);
        assert_eq!(detail.attempts[0].waited_ms, 12);
        assert_eq!(detail.upstream[0].kind, "gate");
        assert_eq!(detail.raw["attempts"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn export_parses_content_aliases() {
        let payload = parse_export(&json!({"csv": "a,b\n1,2\n", "format": "csv"}));
        assert_eq!(payload.format, "csv");
        assert!(payload.content.starts_with("a,b"));
        assert!(payload.path.is_empty());
    }

    #[test]
    fn branch_cycles() {
        assert_eq!(LogsBranch::Daemon.next(), LogsBranch::Request);
        assert_eq!(LogsBranch::Request.next(), LogsBranch::Egress);
        assert_eq!(LogsBranch::Egress.next(), LogsBranch::Daemon);
    }
}
