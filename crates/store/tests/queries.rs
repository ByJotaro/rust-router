//! Operator query surfaces: filtered/paginated journal, chronological export,
//! egress event normalization inputs and usage rollup aggregates.

use rr_store::clock::{now_s, rfc3339_from_unix_s, DAY_SECS};
use rr_store::{NewEvent, NewRequest, RequestQuery, Store};
use serde_json::json;

fn temp_store() -> (tempfile::TempDir, Store) {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path().join("rr.db")).unwrap();
    (dir, store)
}

fn req(ts: i64, model: &str, provider: &str, status: &str) -> NewRequest {
    NewRequest {
        ts: Some(rfc3339_from_unix_s(ts)),
        model: model.into(),
        requested_model: model.into(),
        provider: provider.into(),
        account: "acct".into(),
        connection_id: "conn".into(),
        lane_id: "lane-1".into(),
        group64: "2001:db8::/64".into(),
        public_ip: "203.0.113.7".into(),
        status: status.into(),
        http_status: if status == "error" { 500 } else { 200 },
        duration_ms: 42,
        waited_ms: 7,
        attempts: 2,
        retry_ms: 5,
        prompt_tokens: 10,
        completion_tokens: 5,
        cache_read: 2,
        cache_write: 1,
        reasoning: 3,
        compressed: 4,
        cost_cents: 6,
        combo_name: "combo".into(),
        combo_step_id: "step".into(),
        combo_path: vec!["a".into(), "b".into()],
        ..Default::default()
    }
}

#[test]
fn request_queries_paginate_filter_and_export_chronologically() {
    let (_dir, store) = temp_store();
    let now = now_s();
    // Oldest first: ids 1..=6. Four m1/ok, one m1/error, one m2/ok.
    let rows = [
        req(now - 6 * DAY_SECS, "m1", "p1", "ok"),
        req(now - 5 * DAY_SECS, "m1", "p1", "error"),
        req(now - 4 * DAY_SECS, "m1", "p1", "ok"),
        req(now - 3 * DAY_SECS, "m2", "p2", "ok"),
        req(now - 2 * DAY_SECS, "m1", "p1", "ok"),
        req(now - DAY_SECS, "m1", "p1", "ok"),
    ];
    for row in &rows {
        store.record_request(row).unwrap();
    }

    // Newest first, page 2 with page size 2 => ids 4 and 3.
    let page = store
        .query_requests(&RequestQuery {
            limit: 2,
            offset: 2,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(page.iter().map(|r| r.id).collect::<Vec<_>>(), vec![4, 3]);

    let errors = store
        .query_requests(&RequestQuery {
            limit: 50,
            status: "error".into(),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0].http_status, 500);

    let m2 = store
        .query_requests(&RequestQuery {
            limit: 50,
            model: "m2".into(),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(m2.len(), 1);
    assert_eq!(m2[0].provider, "p2");

    let text = store
        .query_requests(&RequestQuery {
            limit: 50,
            q: "p1".into(),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(text.len(), 5);
    assert!(text.iter().all(|r| r.provider == "p1"));

    // since accepts a bare day and keeps rows at/after that day.
    let since = rr_store::clock::day_from_unix_s(now - 3 * DAY_SECS);
    let recent = store
        .query_requests(&RequestQuery {
            limit: 50,
            since: Some(since),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(recent.len(), 3, "days -3..-1 inclusive");
    assert_eq!(recent.first().map(|r| r.id), Some(6));

    let bad_since = store.query_requests(&RequestQuery {
        limit: 50,
        since: Some("not-a-time".into()),
        ..Default::default()
    });
    assert!(
        bad_since.is_err(),
        "an invalid filter is rejected, not ignored"
    );

    // Export is the newest window in chronological order.
    let export = store.export_requests(4).unwrap();
    assert_eq!(
        export.iter().map(|r| r.id).collect::<Vec<_>>(),
        vec![3, 4, 5, 6]
    );
    let row = &export[0];
    assert_eq!(row.account, "acct");
    assert_eq!(row.connection_id, "conn");
    assert_eq!(row.lane_id, "lane-1");
    assert_eq!(row.group64, "2001:db8::/64");
    assert_eq!(row.public_ip, "203.0.113.7");
    assert_eq!(row.waited_ms, 7);
    assert_eq!(row.attempts, 2);
    assert_eq!(row.retry_ms, 5);
    assert_eq!(row.combo_path, vec!["a".to_string(), "b".to_string()]);

    // The panel may filter by the id the client sent while the row stores the
    // resolved upstream id: both spellings must find the row. This row is
    // older than the window above, so it is recorded after those assertions.
    let mut composite = req(now - 10 * DAY_SECS, "upstream", "p3", "ok");
    composite.requested_model = "p3/upstream".into();
    store.record_request(&composite).unwrap();
    let by_requested = store
        .query_requests(&RequestQuery {
            limit: 50,
            model: "p3/upstream".into(),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(by_requested.len(), 1);
    assert_eq!(by_requested[0].model, "upstream");
}

#[test]
fn usage_aggregates_sum_by_model_provider_and_day() {
    let (_dir, store) = temp_store();
    let now = now_s();
    let day1 = now - 2 * DAY_SECS;
    let day2 = now - DAY_SECS;

    store.record_request(&req(day1, "m1", "p1", "ok")).unwrap();
    store
        .record_request(&req(day2, "m1", "p1", "error"))
        .unwrap();
    store.record_request(&req(day2, "m2", "p2", "ok")).unwrap();

    let models = store.usage_by_model(90).unwrap();
    let m1 = models.iter().find(|r| r.model == "m1").unwrap();
    assert_eq!(m1.requests, 2);
    assert_eq!(m1.errors, 1);
    assert_eq!(m1.prompt_tokens, 20);
    assert_eq!(m1.completion_tokens, 10);
    assert_eq!(m1.cache_read, 4);
    assert_eq!(m1.cache_write, 2);
    assert_eq!(m1.reasoning, 6);
    assert_eq!(m1.total_tokens, 30);
    assert_eq!(m1.cost_cents, 12);
    assert_eq!(
        m1.last_used,
        rr_store::clock::day_from_unix_s(day2),
        "last_used is the newest day with traffic"
    );

    let providers = store.usage_by_provider(90).unwrap();
    let p1 = providers.iter().find(|r| r.provider == "p1").unwrap();
    assert_eq!(p1.requests, 2);
    assert_eq!(p1.errors, 1);
    assert_eq!(p1.prompt_tokens, 20);
    assert_eq!(p1.cache_read, 4);
    assert_eq!(p1.cost_cents, 12);

    let days = store.usage_days(90).unwrap();
    assert_eq!(days.len(), 2);
    assert_eq!(days[0].requests, 1);
    assert_eq!(days[1].requests, 2);

    let totals = store.usage_totals(90).unwrap();
    assert_eq!(totals.requests, 3);
    assert_eq!(totals.errors, 1);
    assert_eq!(totals.prompt_tokens, 30);
    assert_eq!(totals.completion_tokens, 15);
    assert_eq!(totals.cost_cents, 18);

    let per_day = store.usage_day_models(90).unwrap();
    assert_eq!(per_day.len(), 3);
    assert!(per_day
        .iter()
        .any(|row| row.model == "m2" && row.day == rr_store::clock::day_from_unix_s(day2)));
}

#[test]
fn egress_events_read_and_clear_only_proxy_sources() {
    let (_dir, store) = temp_store();
    let base = now_s() - DAY_SECS;
    for (kind, source, status) in [
        ("proxy_test", "proxy", 200),
        ("proxy_rotate", "egress", 0),
        ("egress_fail", "gateway", 502),
        ("info", "gateway", 0),
    ] {
        store
            .insert_event(&NewEvent {
                ts: Some(rfc3339_from_unix_s(base + i64::from(status % 7))),
                source: source.into(),
                kind: kind.into(),
                lane_id: "lane-9".into(),
                data: json!({
                    "proxy": "http://127.0.0.1:8118",
                    "ip": "198.51.100.9",
                    "provider": "p1",
                    "status": status,
                    "ok": status < 400,
                    "message": kind,
                    "latency_ms": 13,
                }),
                ..Default::default()
            })
            .unwrap();
    }

    let rows = store.egress_events(50, None).unwrap();
    assert_eq!(
        rows.len(),
        3,
        "proxy/egress sources and proxy*/egress* kinds only"
    );
    assert!(rows.iter().all(|row| row.kind != "info"));
    assert!(rows
        .iter()
        .any(|row| row.kind == "egress_fail" && row.source == "gateway"));

    let since = rr_store::clock::day_from_unix_s(now_s());
    let recent = store.egress_events(50, Some(since.as_str())).unwrap();
    assert!(recent.len() <= 3);

    assert_eq!(store.clear_egress_events().unwrap(), 3);
    assert!(store.egress_events(50, None).unwrap().is_empty());
    // The ordinary gateway event stream is not collateral.
    assert_eq!(store.recent_events(50).unwrap().len(), 1);
}
