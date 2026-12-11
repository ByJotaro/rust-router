//! Per-key health: every upstream answer must be charged to the key that
//! actually carried the attempt, and the panel snapshot must read the rows.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use bytes::Bytes;
use rr_gateway::ledger::NoopLedger;
use rr_gateway::router::{Config, ProviderConfig, Router};
use rr_gateway::ui_api::key_health_rows;

fn key_id(key: &str) -> String {
    rr_control::hash_secret(key).as_str().to_string()
}

#[tokio::test]
async fn key_health_records_the_key_behind_each_upstream_answer() {
    let calls = Arc::new(AtomicU64::new(0));
    let seen = calls.clone();
    let app = axum::Router::new().route(
        "/v1/chat/completions",
        axum::routing::post(move || {
            let n = seen.fetch_add(1, Ordering::Relaxed);
            async move {
                if n == 0 {
                    (
                        axum::http::StatusCode::TOO_MANY_REQUESTS,
                        [(axum::http::header::RETRY_AFTER, "60")],
                        "{}",
                    )
                } else {
                    (
                        axum::http::StatusCode::OK,
                        [(axum::http::header::CONTENT_TYPE, "application/json")],
                        r#"{"choices":[]}"#,
                    )
                }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let provider = ProviderConfig {
        name: "key-health-two-keys".into(),
        base_url: format!("http://{addr}/v1"),
        models: vec!["m".into()],
        api_keys: vec!["sk-health-429".into(), "sk-health-200".into()],
        transport: "direct".into(),
        proxy: None,
        ..ProviderConfig::default()
    };
    let config = Config {
        providers: vec![provider],
        ..Config::default()
    };
    let router = Router::new(config, Arc::new(NoopLedger));

    let resp = router
        .call(
            "rid-key-health",
            "m",
            Bytes::from_static(br#"{"model":"m"}"#),
            false,
        )
        .await
        .unwrap();
    assert_eq!(resp.status, 200);
    server.abort();
    assert_eq!(calls.load(Ordering::Relaxed), 2);

    let rows = key_health_rows("key-health-two-keys");
    assert_eq!(rows.len(), 2, "{rows:?}");
    let rate_limited = rows
        .iter()
        .find(|row| row.key_id == key_id("sk-health-429"))
        .expect("429 key row");
    assert!(!rate_limited.healthy, "{rate_limited:?}");
    assert!(rate_limited.backoff_secs > 0, "{rate_limited:?}");
    assert_eq!(rate_limited.last_status, 429);
    assert_eq!((rate_limited.requests, rate_limited.errors), (1, 1));

    let served = rows
        .iter()
        .find(|row| row.key_id == key_id("sk-health-200"))
        .expect("200 key row");
    assert!(served.healthy, "{served:?}");
    assert_eq!(served.backoff_secs, 0);
    assert_eq!(served.last_status, 200);
    assert_eq!((served.requests, served.errors), (1, 0));
}
