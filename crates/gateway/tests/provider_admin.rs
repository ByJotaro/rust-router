//! Provider admin actions over HTTP: `upsert_provider` and `delete_provider`
//! applied through the authenticated UI API must reach `/v1/models`, route a
//! chat turn to the new upstream, survive a gateway restart via the persisted
//! overlay, and reject invalid gate/http combinations without touching the
//! live table.
//!
//! Separate file on purpose: the stand helper in `gateway_http.rs` pins a
//! fixed data root and must not inherit an overlay written by this test.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU16, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::Router;
use bytes::Bytes;
use http::header::{AUTHORIZATION, CONTENT_TYPE};
use http::{Request, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use rr_gateway::ledger::MemoryLedger;
use rr_gateway::mock;
use rr_gateway::{Config, Gateway, ProviderConfig};
use serde_json::{json, Value};
use tokio::net::TcpListener;

const UI_TOKEN: &str = "ui-secret";

static NEXT_PORT: AtomicU16 = AtomicU16::new(29600);
static NEXT_ROOT: AtomicU64 = AtomicU64::new(0);

async fn spawn(app: Router) -> SocketAddr {
    for _ in 0..200 {
        let port = NEXT_PORT.fetch_add(1, Ordering::Relaxed);
        if port >= 29700 {
            NEXT_PORT.store(29600, Ordering::Relaxed);
            continue;
        }
        if let Ok(listener) = TcpListener::bind(("127.0.0.1", port)).await {
            let addr = listener.local_addr().unwrap();
            tokio::spawn(async move {
                let _ = axum::serve(listener, app).await;
            });
            return addr;
        }
    }
    panic!("no free test port in 29600-29699");
}

fn unique_root() -> PathBuf {
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let seq = NEXT_ROOT.fetch_add(1, Ordering::Relaxed);
    let root = PathBuf::from("D:/OMP_TMP").join(format!(
        "rr-gateway-provider-admin-{}-{stamp}-{seq}",
        std::process::id()
    ));
    std::fs::create_dir_all(&root).unwrap();
    root
}

fn config(mock_addr: SocketAddr, root: &Path) -> Config {
    Config {
        listen: None,
        admin_token: None,
        ui_token: Some(UI_TOKEN.into()),
        api_keys: Vec::new(),
        virtual_keys: Vec::new(),
        control: Default::default(),
        ui_listen: None,
        data_root: root.display().to_string(),
        providers: vec![ProviderConfig {
            name: "mock".into(),
            base_url: format!("http://{mock_addr}/v1"),
            models: vec!["mock-text".into()],
            api_keys: Vec::new(),
            transport: "direct".into(),
            proxy: None,
            ..ProviderConfig::default()
        }],
        mock: false,
        mock_listen: None,
        ledger: String::new(),
        pool_url: None,
        pool_token: None,
        prices: Default::default(),
        pool_static: Vec::new(),
        ..Default::default()
    }
}

struct Stand {
    gateway: SocketAddr,
    ui: SocketAddr,
    cfg: Config,
    root: PathBuf,
}

impl Drop for Stand {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

async fn stand(cfg: Config, root: PathBuf) -> Stand {
    let gw = Gateway::new(cfg.clone(), Arc::new(MemoryLedger::new()));
    let gateway = spawn(gw.app()).await;
    let ui = spawn(gw.ui_app()).await;
    Stand {
        gateway,
        ui,
        cfg,
        root,
    }
}

async fn post_json(
    addr: SocketAddr,
    path: &str,
    token: Option<&str>,
    body: Value,
) -> (StatusCode, Value) {
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
    let mut builder = Request::builder()
        .method("POST")
        .uri(format!("http://{addr}{path}"))
        .header(CONTENT_TYPE, "application/json");
    if let Some(token) = token {
        builder = builder.header(AUTHORIZATION, format!("Bearer {token}"));
    }
    let resp = tokio::time::timeout(
        Duration::from_secs(30),
        client.request(
            builder
                .body(Full::new(Bytes::from(body.to_string())))
                .unwrap(),
        ),
    )
    .await
    .expect("request timed out")
    .expect("request failed");
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, value)
}

async fn get_json(addr: SocketAddr, path: &str) -> Value {
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
    let resp = client
        .request(
            Request::builder()
                .method("GET")
                .uri(format!("http://{addr}{path}"))
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .expect("request failed");
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).unwrap_or(Value::Null)
}

async fn model_ids(addr: SocketAddr) -> Vec<String> {
    let doc = get_json(addr, "/v1/models").await;
    doc["data"]
        .as_array()
        .map(|rows| {
            rows.iter()
                .filter_map(|row| row["id"].as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

async fn provider_names(ui: SocketAddr) -> Vec<String> {
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
    let resp = client
        .request(
            Request::builder()
                .method("GET")
                .uri(format!("http://{ui}/api/v1/ui/snapshot"))
                .header(AUTHORIZATION, format!("Bearer {UI_TOKEN}"))
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .expect("snapshot request failed");
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let doc: Value = serde_json::from_slice(&bytes).unwrap();
    doc["providers"]
        .as_array()
        .map(|rows| {
            rows.iter()
                .filter_map(|row| row["name"].as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn provider_upsert_delete_persist_and_reject_invalid_gate() {
    let mock_addr = spawn(mock::mock_app()).await;
    let root = unique_root();
    let cfg = config(mock_addr, &root);

    // 1) Add a provider through the panel API.
    let first = stand(cfg.clone(), root.clone()).await;
    let added_base = format!("http://{mock_addr}/v1");
    let (code, result) = post_json(
        first.ui,
        "/api/v1/ui/actions",
        Some(UI_TOKEN),
        json!({
            "action": "upsert_provider",
            "name": "added",
            "base_url": added_base,
            "models": ["mock-added"],
            "api_keys": [],
            "transport": "direct"
        }),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{result}");
    assert_eq!(result["ok"], true, "{result}");

    let ids = model_ids(first.gateway).await;
    assert!(ids.iter().any(|id| id == "mock-added"), "{ids:?}");
    assert!(ids.iter().any(|id| id == "added/mock-added"), "{ids:?}");
    assert!(provider_names(first.ui).await.iter().any(|n| n == "added"));

    let (code, body) = post_json(
        first.gateway,
        "/v1/chat/completions",
        None,
        json!({"model": "mock-added", "messages": [{"role": "user", "content": "hi"}]}),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{body}");
    assert_eq!(
        body["choices"][0]["message"]["content"], "MOCK_OK non-stream",
        "the new provider must route to the mock upstream: {body}"
    );

    // 2) Restart the gateway on the same data root: the overlay persisted.
    let second = stand(first.cfg.clone(), root.clone()).await;
    let ids = model_ids(second.gateway).await;
    assert!(
        ids.iter().any(|id| id == "mock-added"),
        "overlay survived restart: {ids:?}"
    );
    assert!(provider_names(second.ui).await.iter().any(|n| n == "added"));

    // 3) Delete: the model disappears from the live table.
    let (code, result) = post_json(
        second.ui,
        "/api/v1/ui/actions",
        Some(UI_TOKEN),
        json!({"action": "delete_provider", "name": "added"}),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{result}");
    assert_eq!(result["ok"], true, "{result}");
    let ids = model_ids(second.gateway).await;
    assert!(!ids.iter().any(|id| id == "mock-added"), "{ids:?}");
    let names = provider_names(second.ui).await;
    assert!(!names.iter().any(|n| n == "added"), "{names:?}");
    assert!(names.iter().any(|n| n == "mock"), "{names:?}");

    // 4) Restart again: the deletion persisted as well.
    let third = stand(first.cfg.clone(), root.clone()).await;
    let ids = model_ids(third.gateway).await;
    assert!(
        !ids.iter().any(|id| id == "mock-added"),
        "deletion survived restart: {ids:?}"
    );
    assert!(ids.iter().any(|id| id == "mock-text"), "{ids:?}");

    // 5) An invalid gate+http provider is refused with 400 and changes nothing.
    let names_before = provider_names(third.ui).await;
    let ids_before = model_ids(third.gateway).await;
    let (code, result) = post_json(
        third.ui,
        "/api/v1/ui/actions",
        Some(UI_TOKEN),
        json!({
            "action": "upsert_provider",
            "name": "bad",
            "base_url": "http://127.0.0.1:9/v1",
            "models": ["bad-model"],
            "api_keys": [],
            "transport": "gate"
        }),
    )
    .await;
    assert_eq!(code, StatusCode::BAD_REQUEST, "{result}");
    assert_eq!(result["ok"], false, "{result}");
    assert!(
        result["message"]
            .as_str()
            .unwrap_or_default()
            .contains("gate transport requires an https base_url"),
        "{result}"
    );
    assert_eq!(provider_names(third.ui).await, names_before);
    assert_eq!(model_ids(third.gateway).await, ids_before);
    let overlay = std::fs::read_to_string(root.join("providers.yaml")).unwrap_or_default();
    assert!(
        !overlay.contains("bad"),
        "rejected provider was persisted: {overlay}"
    );
}
