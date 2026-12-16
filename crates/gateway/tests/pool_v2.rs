//! v2 lease wire: acquire maps the batch envelope onto one lane, release names
//! the v2 `lease_ids` array, and the v1 default stays untouched.

use std::sync::{Arc, Mutex};

use axum::body::Bytes;
use axum::extract::State;
use axum::response::IntoResponse;
use axum::routing::post;
use axum::Router as AxumRouter;
use serde_json::{json, Value};

use rr_gateway::PoolClient;

#[derive(Default)]
struct Seen {
    acquire: Vec<Value>,
    release: Vec<Value>,
    rotate: Vec<Value>,
}

async fn acquire(State(seen): State<Arc<Mutex<Seen>>>, body: Bytes) -> impl IntoResponse {
    let doc: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    seen.lock().unwrap().acquire.push(doc);
    axum::Json(json!({
        "epoch": 7,
        "leases": [{
            "lease_id": "lz_9",
            "backend_id": "b3",
            "proxy_url": "http://127.0.0.1:9999",
            "public_ip": "2a09:bac5:1:2::3",
            "country": "US",
            "anycast": false,
            "account": "acct-a"
        }]
    }))
}

async fn release(State(seen): State<Arc<Mutex<Seen>>>, body: Bytes) -> impl IntoResponse {
    let doc: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    seen.lock().unwrap().release.push(doc);
    axum::Json(json!({"epoch": 7, "released": ["lz_9"], "unknown": []}))
}

async fn rotate(State(seen): State<Arc<Mutex<Seen>>>, body: Bytes) -> impl IntoResponse {
    let doc: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    seen.lock().unwrap().rotate.push(doc);
    axum::Json(json!({"rotated": true, "respawned": 1, "epoch": 8}))
}

#[tokio::test]
async fn v2_acquire_release_and_rotate_use_the_lease_layer() {
    let seen = Arc::new(Mutex::new(Seen::default()));
    let app = AxumRouter::new()
        .route("/api/v2/pool/acquire", post(acquire))
        .route("/api/v2/pool/release", post(release))
        .route("/api/v2/pool/rotate", post(rotate))
        .with_state(seen.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let client = PoolClient::new_with_api(format!("http://{addr}"), None, "v2");
    assert_eq!(client.api(), "v2");
    let lane = client.acquire().await.unwrap();
    assert_eq!(lane.id, "b3");
    assert_eq!(lane.lease_id, "lz_9");
    assert_eq!(lane.proxy_url, "http://127.0.0.1:9999");
    assert_eq!(lane.public_ip, "2a09:bac5:1:2::3");
    assert_eq!(lane.group64.as_deref(), Some("2a09:bac5:1:2"));
    assert_eq!(lane.account.as_deref(), Some("acct-a"));

    client.release("lz_9").await.unwrap();
    client.rotate().await.unwrap();
    let seen = seen.lock().unwrap();
    assert_eq!(seen.acquire[0]["n"], 1);
    assert_eq!(seen.acquire[0]["owner"], "arouter");
    assert_eq!(seen.release[0]["lease_ids"][0], "lz_9");
    assert_eq!(seen.rotate[0], json!({}));
}

#[tokio::test]
async fn redraw_outcome_reports_the_replacement_proxy() {
    let app = AxumRouter::new().route(
        "/api/v1/pool/redraw",
        post(|| async {
            axum::Json(json!({
                "id": "lane-7",
                "state": "up",
                "public_ip": "2a09:bac5:9:9::1",
                "http_addr": "127.0.0.1:28060"
            }))
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let client = PoolClient::new_with_api(format!("http://{addr}"), None, "v2");
    let outcome = client.redraw_outcome(Some("lane-7")).await.unwrap();
    assert_eq!(outcome.lane_id, "lane-7");
    assert_eq!(outcome.state, "up");
    assert_eq!(outcome.proxy_url, "http://127.0.0.1:28060");
}

#[tokio::test]
async fn redraw_outcome_without_http_addr_keeps_the_proxy_unknown() {
    let app = AxumRouter::new().route(
        "/api/v1/pool/redraw",
        post(|| async {
            axum::Json(json!({
                "id": "lane-7",
                "state": "up",
                "public_ip": "2a09:bac5:9:9::1"
            }))
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let client = PoolClient::new_with_api(format!("http://{addr}"), None, "v2");
    let outcome = client.redraw_outcome(Some("lane-7")).await.unwrap();
    assert!(outcome.proxy_url.is_empty());
}

#[tokio::test]
async fn empty_v2_batch_is_an_error_not_a_fake_lane() {
    let app = AxumRouter::new().route(
        "/api/v2/pool/acquire",
        post(|| async { axum::Json(json!({"epoch": 1, "leases": []})) }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let client = PoolClient::new_with_api(format!("http://{addr}"), None, "v2");
    let err = client.acquire().await.unwrap_err();
    assert!(err.contains("no leases"), "{err}");
}
