//! v2 lease wire: acquire maps the batch envelope onto one lane, release names
//! the v2 `lease_ids` array, and the v1 default stays untouched.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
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
    drop(lane);
    tokio::time::sleep(Duration::from_millis(100)).await;
    client.rotate().await.unwrap();
    let seen = seen.lock().unwrap();
    assert_eq!(seen.acquire[0]["n"], 1);
    assert_eq!(seen.acquire[0]["owner"], "arouter");
    assert_eq!(
        seen.release.len(),
        1,
        "drop must not repeat an explicit release"
    );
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
async fn dropping_an_unreleased_v2_lane_returns_the_lease_once() {
    let seen = Arc::new(Mutex::new(Seen::default()));
    let app = AxumRouter::new()
        .route("/api/v2/pool/acquire", post(acquire))
        .route("/api/v2/pool/release", post(release))
        .with_state(seen.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let client = PoolClient::new_with_api(format!("http://{addr}"), None, "v2");
    let lane = client.acquire().await.unwrap();
    let clone = lane.clone();
    drop(clone);
    tokio::task::yield_now().await;
    assert!(
        seen.lock().unwrap().release.is_empty(),
        "a live clone must keep the lease"
    );
    drop(lane);
    for _ in 0..100 {
        if !seen.lock().unwrap().release.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let seen = seen.lock().unwrap();
    assert_eq!(
        seen.release.len(),
        1,
        "dropping the last owner releases once"
    );
    assert_eq!(seen.release[0]["lease_ids"][0], "lz_9");
}

#[tokio::test]
async fn a_stale_owner_cannot_release_a_reissued_lease_id() {
    let seen = Arc::new(Mutex::new(Seen::default()));
    let app = AxumRouter::new()
        .route("/api/v2/pool/acquire", post(acquire))
        .route("/api/v2/pool/release", post(release))
        .with_state(seen.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let client = PoolClient::new_with_api(format!("http://{addr}"), None, "v2");
    let old = client.acquire().await.unwrap();
    let new = client.acquire().await.unwrap();
    assert_eq!(old.lease_id, new.lease_id);
    // A pool restart reissued lz_9. The old lane's explicit release and its
    // later drop must both leave the new owner's lease untouched.
    client.release_owned(&old).await.unwrap();
    drop(old);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        seen.lock().unwrap().release.is_empty(),
        "a stale owner must not release the reissued lease id"
    );
    client.release_owned(&new).await.unwrap();
    let seen = seen.lock().unwrap();
    assert_eq!(seen.release.len(), 1);
    assert_eq!(seen.release[0]["lease_ids"][0], "lz_9");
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

async fn serve(app: AxumRouter) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    format!("http://{addr}")
}

#[derive(Default)]
struct CancelState {
    started: tokio::sync::Notify,
    proceed: tokio::sync::Notify,
    release: Mutex<Vec<Value>>,
}

async fn cancel_acquire(State(state): State<Arc<CancelState>>) -> axum::Json<Value> {
    state.started.notify_one();
    state.proceed.notified().await;
    axum::Json(json!({
        "epoch": 1,
        "leases": [{
            "lease_id": "lz_cancel",
            "backend_id": "b1",
            "proxy_url": "http://127.0.0.1:9999"
        }]
    }))
}

async fn cancel_release(State(state): State<Arc<CancelState>>, body: Bytes) -> impl IntoResponse {
    let doc: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    state.release.lock().unwrap().push(doc);
    axum::Json(json!({"epoch": 1, "released": ["lz_cancel"], "unknown": []}))
}

#[tokio::test]
async fn cancelling_acquire_in_flight_still_releases_the_minted_lease() {
    let state = Arc::new(CancelState::default());
    let app = AxumRouter::new()
        .route("/api/v2/pool/acquire", post(cancel_acquire))
        .route("/api/v2/pool/release", post(cancel_release))
        .with_state(state.clone());
    let base = serve(app).await;
    let client = PoolClient::new_with_api(base, None, "v2");

    let mut started = Box::pin(state.started.notified());
    let mut acquire = Box::pin(client.acquire());
    tokio::select! {
        _ = &mut started => {}
        result = &mut acquire => panic!("acquire finished before the test cancelled it: {result:?}"),
    }
    // The mock still holds the response. Cancelling the outer future must
    // leave a task that consumes it and releases the minted lease.
    drop(acquire);
    state.proceed.notify_one();
    for _ in 0..100 {
        if !state.release.lock().unwrap().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let release = state.release.lock().unwrap();
    assert_eq!(release.len(), 1, "cancelled acquire must release its lease");
    assert_eq!(release[0]["lease_ids"][0], "lz_cancel");
}

#[derive(Default)]
struct FlakyState {
    attempts: AtomicUsize,
    releases: Mutex<Vec<Value>>,
}

async fn flaky_acquire() -> axum::Json<Value> {
    axum::Json(json!({
        "epoch": 1,
        "leases": [{
            "lease_id": "lz_flaky",
            "backend_id": "b1",
            "proxy_url": "http://127.0.0.1:9999"
        }]
    }))
}

async fn flaky_release(State(state): State<Arc<FlakyState>>, body: Bytes) -> Response {
    let doc: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    state.releases.lock().unwrap().push(doc);
    if state.attempts.fetch_add(1, Ordering::SeqCst) == 0 {
        (StatusCode::INTERNAL_SERVER_ERROR, "try later").into_response()
    } else {
        axum::Json(json!({"epoch": 1, "released": ["lz_flaky"], "unknown": []})).into_response()
    }
}

#[tokio::test]
async fn a_failed_explicit_release_is_retried_by_the_last_owner_drop() {
    let state = Arc::new(FlakyState::default());
    let app = AxumRouter::new()
        .route("/api/v2/pool/acquire", post(flaky_acquire))
        .route("/api/v2/pool/release", post(flaky_release))
        .with_state(state.clone());
    let base = serve(app).await;
    let client = PoolClient::new_with_api(base, None, "v2");
    let lane = client.acquire().await.unwrap();
    let error = client.release_owned(&lane).await.unwrap_err();
    assert!(error.contains("HTTP 500"), "{error}");
    drop(lane);
    for _ in 0..100 {
        if state.releases.lock().unwrap().len() >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let releases = state.releases.lock().unwrap();
    assert_eq!(releases.len(), 2, "drop must retry the failed release");
    assert_eq!(releases[0]["lease_ids"][0], "lz_flaky");
    assert_eq!(releases[1]["lease_ids"][0], "lz_flaky");
}

#[derive(Default)]
struct MalformedState {
    releases: Mutex<Vec<Value>>,
}

async fn malformed_acquire() -> axum::Json<Value> {
    axum::Json(json!({
        "epoch": 1,
        "leases": [{"lease_id": "lz_bad", "proxy_url": ""}]
    }))
}

async fn malformed_release(
    State(state): State<Arc<MalformedState>>,
    body: Bytes,
) -> impl IntoResponse {
    let doc: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    state.releases.lock().unwrap().push(doc);
    axum::Json(json!({"epoch": 1, "released": ["lz_bad"], "unknown": []}))
}

#[tokio::test]
async fn malformed_v2_lease_is_released_before_the_acquire_error() {
    let state = Arc::new(MalformedState::default());
    let app = AxumRouter::new()
        .route("/api/v2/pool/acquire", post(malformed_acquire))
        .route("/api/v2/pool/release", post(malformed_release))
        .with_state(state.clone());
    let base = serve(app).await;
    let client = PoolClient::new_with_api(base, None, "v2");
    let error = client.acquire().await.unwrap_err();
    assert!(error.contains("empty proxy_url"), "{error}");
    for _ in 0..100 {
        if !state.releases.lock().unwrap().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let releases = state.releases.lock().unwrap();
    assert_eq!(releases.len(), 1);
    assert_eq!(releases[0]["lease_ids"][0], "lz_bad");
}

#[derive(Default)]
struct ConcurrentState {
    next: AtomicUsize,
    releases: Mutex<Vec<String>>,
}

async fn concurrent_acquire(State(state): State<Arc<ConcurrentState>>) -> axum::Json<Value> {
    let n = state.next.fetch_add(1, Ordering::SeqCst) + 1;
    axum::Json(json!({
        "epoch": 1,
        "leases": [{
            "lease_id": format!("lz_{n}"),
            "backend_id": format!("b{n}"),
            "proxy_url": format!("http://127.0.0.1:{}", 10_000 + n),
            "public_ip": "2a09:bac5:1:2::3"
        }]
    }))
}

async fn concurrent_release(
    State(state): State<Arc<ConcurrentState>>,
    body: Bytes,
) -> impl IntoResponse {
    let doc: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let id = doc["lease_ids"][0].as_str().unwrap_or_default().to_string();
    state.releases.lock().unwrap().push(id);
    axum::Json(json!({"epoch": 1, "released": [], "unknown": []}))
}

#[tokio::test]
async fn concurrent_acquires_release_each_unique_lease_exactly_once() {
    let state = Arc::new(ConcurrentState::default());
    let app = AxumRouter::new()
        .route("/api/v2/pool/acquire", post(concurrent_acquire))
        .route("/api/v2/pool/release", post(concurrent_release))
        .with_state(state.clone());
    let base = serve(app).await;
    let client = PoolClient::new_with_api(base, None, "v2");
    let mut tasks = Vec::new();
    for index in 0..12 {
        let client = client.clone();
        tasks.push(tokio::spawn(async move {
            let lane = client.acquire().await.unwrap();
            let id = lane.lease_id.clone();
            if index % 2 == 0 {
                client.release_owned(&lane).await.unwrap();
            }
            drop(lane);
            id
        }));
    }
    let mut acquired = Vec::new();
    for task in tasks {
        acquired.push(task.await.unwrap());
    }
    for _ in 0..200 {
        if state.releases.lock().unwrap().len() >= acquired.len() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let mut released = state.releases.lock().unwrap().clone();
    acquired.sort();
    released.sort();
    assert_eq!(
        released, acquired,
        "each lease must be released exactly once"
    );
}

#[derive(Default)]
struct V1State {
    releases: Mutex<Vec<Value>>,
}

async fn v1_acquire() -> axum::Json<Value> {
    axum::Json(json!({
        "id": "lane-1",
        "lease_id": "lz_v1",
        "proxy_url": "http://127.0.0.1:9999",
        "public_ip": "2a09:bac5:1:2::3"
    }))
}

async fn v1_release(State(state): State<Arc<V1State>>, body: Bytes) -> impl IntoResponse {
    let doc: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    state.releases.lock().unwrap().push(doc);
    axum::Json(json!({"released": true}))
}

#[tokio::test]
async fn dropping_an_unreleased_v1_lane_returns_the_lease() {
    let state = Arc::new(V1State::default());
    let app = AxumRouter::new()
        .route("/api/v1/pool/acquire", post(v1_acquire))
        .route("/api/v1/pool/release", post(v1_release))
        .with_state(state.clone());
    let base = serve(app).await;
    let client = PoolClient::new_with_api(base, None, "v1");
    let lane = client.acquire().await.unwrap();
    assert_eq!(lane.lease_id, "lz_v1");
    drop(lane);
    for _ in 0..100 {
        if !state.releases.lock().unwrap().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let releases = state.releases.lock().unwrap();
    assert_eq!(
        releases.len(),
        1,
        "v1 drop must use the v1 release envelope"
    );
    assert_eq!(releases[0]["lease_id"], "lz_v1");
}
