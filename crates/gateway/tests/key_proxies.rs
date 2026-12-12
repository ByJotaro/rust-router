//! Key-pinned egress: `key_proxies` binds one account to one proxy.
//!
//! The direct upstream is a mock that always fails; the proxy tunnels to a
//! mock that serves. A turn that leaves through the proxy succeeds without
//! touching the direct path, which is exactly the Go `clientThroughProxy`
//! contract. Every listener is ephemeral and loopback-only.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use axum::routing::post;
use axum::Router as AxumRouter;
use bytes::Bytes;
use rr_gateway::ledger::NoopLedger;
use rr_gateway::{Config, ProviderConfig, Router};
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

async fn spawn(app: AxumRouter) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    addr
}

/// Minimal HTTP CONNECT proxy that always tunnels to `upstream`, counting the
/// CONNECTs it accepted. The requested authority is deliberately ignored: the
/// test wants to prove that traffic used this hop, not where DNS points.
async fn spawn_proxy(upstream: SocketAddr, hits: Arc<AtomicU64>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((mut client, _)) = listener.accept().await else {
                break;
            };
            let hits = hits.clone();
            tokio::spawn(async move {
                let mut head = Vec::new();
                let mut byte = [0u8; 1];
                while !head.ends_with(b"\r\n\r\n") {
                    if client.read(&mut byte).await.unwrap_or(0) == 0 {
                        return;
                    }
                    head.push(byte[0]);
                }
                hits.fetch_add(1, Ordering::SeqCst);
                let Ok(mut server) = tokio::net::TcpStream::connect(upstream).await else {
                    return;
                };
                client
                    .write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")
                    .await
                    .ok();
                let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
            });
        }
    });
    addr
}

fn provider(base_url: &str, key: &str, key_proxies: BTreeMap<String, String>) -> ProviderConfig {
    ProviderConfig {
        name: "lane".into(),
        base_url: base_url.into(),
        models: vec!["m".into()],
        api_keys: vec![key.into()],
        transport: "direct".into(),
        key_proxies,
        ..ProviderConfig::default()
    }
}

#[tokio::test]
async fn a_pinned_key_leaves_through_its_proxy_and_an_unpinned_key_does_not() {
    let direct_calls = Arc::new(AtomicU64::new(0));
    let direct = direct_calls.clone();
    let direct_addr = spawn(AxumRouter::new().route(
        "/v1/chat/completions",
        post(move || {
            let direct = direct.clone();
            async move {
                direct.fetch_add(1, Ordering::SeqCst);
                (
                    axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                    axum::Json(json!({"error": {"message": "direct path must not be used"}})),
                )
            }
        }),
    ))
    .await;
    let served_calls = Arc::new(AtomicU64::new(0));
    let served = served_calls.clone();
    let served_addr = spawn(AxumRouter::new().route(
        "/v1/chat/completions",
        post(move || {
            let served = served.clone();
            async move {
                served.fetch_add(1, Ordering::SeqCst);
                axum::Json(
                    json!({"choices": [{"message": {"role": "assistant", "content": "ok"}}]}),
                )
            }
        }),
    ))
    .await;
    let proxy_hits = Arc::new(AtomicU64::new(0));
    let proxy_addr = spawn_proxy(served_addr, proxy_hits.clone()).await;

    let key = "pinned-secret";
    let hash = rr_control::hash_secret(key).as_str().to_string();
    let mut key_proxies = BTreeMap::new();
    key_proxies.insert(hash.clone(), format!("http://{proxy_addr}"));
    // Round-trip the operator format before it reaches the router: the map is
    // part of the YAML contract and must survive serialization unchanged.
    let yaml = serde_yaml::to_string(&provider(
        &format!("http://{direct_addr}/v1"),
        key,
        key_proxies.clone(),
    ))
    .unwrap();
    let mut live = provider(
        &format!("http://{direct_addr}/v1"),
        key,
        key_proxies.clone(),
    );
    let decoded: ProviderConfig = serde_yaml::from_str(&yaml).unwrap();
    assert_eq!(decoded.key_proxies, key_proxies, "{yaml}");
    live.key_proxies = decoded.key_proxies;

    let router = Router::new(
        Config {
            providers: vec![live],
            data_root: String::new(),
            ..Config::default()
        },
        Arc::new(NoopLedger),
    );
    let response = router
        .call(
            "rid-pinned",
            "m",
            Bytes::from_static(br#"{"model":"m","messages":[]}"#),
            false,
        )
        .await
        .expect("a pinned key must reach the proxy's upstream");
    assert_eq!(response.status, 200);
    assert_eq!(
        proxy_hits.load(Ordering::SeqCst),
        1,
        "the turn used the key proxy"
    );
    assert_eq!(served_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        direct_calls.load(Ordering::SeqCst),
        0,
        "a key-pinned turn must not fall back to the direct client"
    );

    // The same provider without a binding uses the direct client, which fails:
    // proof that the success above came from the map, not from the mock pair.
    let plain = provider(&format!("http://{direct_addr}/v1"), key, BTreeMap::new());
    let router = Router::new(
        Config {
            providers: vec![plain],
            data_root: String::new(),
            ..Config::default()
        },
        Arc::new(NoopLedger),
    );
    let err = match router
        .call(
            "rid-plain",
            "m",
            Bytes::from_static(br#"{"model":"m","messages":[]}"#),
            false,
        )
        .await
    {
        Ok(_) => panic!("the direct mock cannot serve"),
        Err(e) => e,
    };
    assert!(
        err.message().contains("direct path must not be used"),
        "{err:?}"
    );
    assert_eq!(proxy_hits.load(Ordering::SeqCst), 1, "no second proxy hop");
    assert!(direct_calls.load(Ordering::SeqCst) > 0);
}
