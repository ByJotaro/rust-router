//! Post-redraw admission check for one pool lane.
//!
//! gate-probe --lane http://127.0.0.1:PORT --model deepseek-v4.1-flash-free [--timeout 30] [--json]
//!
//! Exit 0 only on HTTP 200. The canonical request body is never printed; a
//! refusal body snippet is the only body output.

use std::time::Duration;

use rr_gate::{probe_lane, LaneProbe};
use serde_json::json;

fn arg(args: &[String], name: &str) -> Option<String> {
    args.iter()
        .position(|a| a == name)
        .and_then(|i| args.get(i + 1).cloned())
}

fn snippet(bytes: &[u8], max: usize) -> String {
    String::from_utf8_lossy(&bytes[..bytes.len().min(max)])
        .replace('\n', "\\n")
        .replace('\r', "\\r")
}

fn labels(probe: &LaneProbe) -> (String, String) {
    match &probe.classification {
        Some(c) => (format!("{:?}", c.refusal), format!("{:?}", c.kind)),
        None => ("none".into(), "none".into()),
    }
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let Some(lane) = arg(&args, "--lane") else {
        eprintln!("usage: gate-probe --lane http://127.0.0.1:PORT [--model ID] [--timeout SECONDS] [--json]");
        std::process::exit(2);
    };
    let model = arg(&args, "--model").unwrap_or_else(|| "deepseek-v4.1-flash-free".into());
    let timeout_s = arg(&args, "--timeout")
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(30);
    if timeout_s == 0 {
        eprintln!("--timeout must be positive");
        std::process::exit(2);
    }
    let as_json = args.iter().any(|a| a == "--json");
    let timeout = Duration::from_secs(timeout_s);

    match probe_lane(lane.clone(), &model, timeout).await {
        Ok(probe) => {
            let refusal = probe.status != 200 || probe.classification.is_some();
            let (refusal_label, kind_label) = labels(&probe);
            if as_json {
                let mut out = json!({
                    "lane": lane,
                    "model": model,
                    "status": probe.status,
                    "classification": if refusal_label == "none" { serde_json::Value::Null } else { json!(refusal_label) },
                    "kind": if kind_label == "none" { serde_json::Value::Null } else { json!(kind_label) },
                    "retry_after": probe.retry_after,
                    "elapsed_ms": probe.elapsed_ms,
                    "tls": {
                        "version": probe.tls.version,
                        "cipher": probe.tls.cipher_suite,
                        "alpn": probe.tls.alpn,
                    },
                });
                if refusal {
                    out["body_peek"] = json!(snippet(&probe.body_peek, 400));
                }
                println!("{out}");
            } else {
                println!(
                    "lane={lane} model={model} status={} classification={refusal_label}/{kind_label} retry_after={:?} elapsed_ms={} tls={:?}/{:?}/{:?}",
                    probe.status,
                    probe.retry_after,
                    probe.elapsed_ms,
                    probe.tls.version,
                    probe.tls.cipher_suite,
                    probe.tls.alpn
                );
                if refusal {
                    println!("body={}", snippet(&probe.body_peek, 400));
                }
            }
            std::process::exit(if probe.status == 200 { 0 } else { 1 });
        }
        Err(e) => {
            if as_json {
                println!(
                    "{}",
                    json!({
                        "lane": lane,
                        "model": model,
                        "status": serde_json::Value::Null,
                        "error": e.to_string(),
                        "elapsed_ms": timeout.as_millis() as u64,
                    })
                );
            } else {
                eprintln!("lane={lane} model={model} error={e}");
            }
            std::process::exit(2);
        }
    }
}
