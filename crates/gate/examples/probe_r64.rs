use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use rr_gate::{
    gate_probe_body, mint_cli_id, mint_session, opencode_cli_headers, GateClient, GateRequest,
    ShapedRustlsTransport,
};

#[tokio::main]
async fn main() {
    let proxy = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "http://127.0.0.1:12854".into());
    let path = std::env::args()
        .nth(2)
        .unwrap_or_else(|| "/inference/openai/v1/chat/completions".into());
    let ua = std::env::args()
        .nth(3)
        .unwrap_or_else(|| "opencode/latest/2.5.1/cli".into());
    let transport = ShapedRustlsTransport::with_cli_shape("opencode.ai").expect("hello shape");
    let client = GateClient::new(Arc::new(transport));
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    let seed = format!("probe-{now}");
    let body = gate_probe_body("deepseek-v4.1-flash-free");
    let (wire_body, encoding) = rr_gate::encode_gate_body(&body);
    let headers = opencode_cli_headers(
        "opencode.ai",
        &ua,
        Some(&mint_cli_id("msg_", &seed, now)),
        Some(&mint_session(&seed, now)),
        wire_body.len(),
        encoding,
    );
    let req = GateRequest::new(
        Some(proxy),
        "opencode.ai",
        443,
        "POST",
        path,
        headers,
        wire_body,
        true,
    );
    match client.execute(req).await {
        Ok(resp) => println!(
            "status={} reason={} retry_after={:?}",
            resp.status,
            resp.reason,
            resp.headers.get("retry-after")
        ),
        Err(err) => println!("ERR {err}"),
    }
}
