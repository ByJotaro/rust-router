//! Read-only live positive control: one canonical free-tier body through up
//! to four pool lanes, using the measured 2.5.1 client shape and the shaped
//! CLI ClientHello. No pool mutation, no live gateway/admin requests.
//!
//! cargo run -p rr-gate --example probe_live -- \
//!   --lanes 127.0.0.1:8004,127.0.0.1:8009,127.0.0.1:8014,127.0.0.1:8019 \
//!   --model deepseek-v4.1-flash-free

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rr_gate::{
    gate_probe_body_with, mint_cli_id, mint_session, opencode_cli_headers, GateClient, GateRequest,
    GateTimeouts, HelloCapture, ShapedRustlsTransport, CHAT_COMPLETIONS_PATH,
};
use rr_net::Headers;

const UA: &str = "opencode/latest/2.5.1/cli";

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn arg(args: &[String], name: &str) -> Option<String> {
    args.iter()
        .position(|a| a == name)
        .and_then(|i| args.get(i + 1).cloned())
}

fn fnv(bytes: &[u8]) -> u32 {
    let mut h: u32 = 2_166_136_261;
    for &b in bytes {
        h ^= u32::from(b);
        h = h.wrapping_mul(16_777_619);
    }
    h
}

fn body_head(bytes: &[u8], n: usize) -> String {
    let s = String::from_utf8_lossy(&bytes[..bytes.len().min(n)]);
    s.replace('\n', "\\n").replace('\r', "\\r")
}

fn first_content(text: &str) -> Option<String> {
    let needle = "\"content\":\"";
    let mut at = 0;
    while let Some(pos) = text[at..].find(needle) {
        let start = at + pos + needle.len();
        if text.as_bytes().get(start) != Some(&b'"') {
            let mut out = String::new();
            let mut chars = text[start..].chars();
            while let Some(c) = chars.next() {
                match c {
                    '"' => return Some(out),
                    '\\' => {
                        if let Some(esc) = chars.next() {
                            out.push(match esc {
                                'n' => '\n',
                                't' => '\t',
                                other => other,
                            });
                        }
                    }
                    other => out.push(other),
                }
            }
        }
        at = start;
    }
    None
}

fn looks_like_answer(text: &str) -> (bool, bool, Option<String>) {
    let content = first_content(text);
    let usage = text.contains("\"usage\"") && text.contains("prompt_tokens");
    (content.is_some(), usage, content)
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let lanes_arg = arg(&args, "--lanes").unwrap_or_default();
    let lanes: Vec<String> = lanes_arg
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .collect();
    if lanes.is_empty() {
        eprintln!("usage: probe_live --lanes host:port[,host:port...] [--model id] [--path /inference/...]");
        std::process::exit(2);
    }
    let model = arg(&args, "--model").unwrap_or_else(|| "deepseek-v4.1-flash-free".into());
    let path = arg(&args, "--path").unwrap_or_else(|| CHAT_COMPLETIONS_PATH.into());
    let max_tokens = arg(&args, "--max-tokens")
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(1);
    let prompt = arg(&args, "--prompt").unwrap_or_else(|| "ok".into());
    let body = gate_probe_body_with(&model, max_tokens, &prompt);
    let shape_ok = rr_gate::gated_shape_complete(&body, true);
    println!(
        "probe model={model} path={path} body={}B shape_ok={shape_ok} ua={UA}",
        body.len()
    );

    let timeouts = GateTimeouts {
        connect: Duration::from_secs(15),
        write: Duration::from_secs(30),
        response_head: Duration::from_secs(90),
        body_idle: Duration::from_secs(120),
    };

    for (attempt, lane) in lanes.iter().take(4).enumerate() {
        let now = now_ms();
        let seed = format!("{lane}|rr-gate-probe");
        let session = mint_session(&seed, now);
        let msg = mint_cli_id("msg_", &session, now);
        let (wire_body, encoding) = rr_gate::encode_gate_body(&body);
        let headers: Headers = opencode_cli_headers(
            "opencode.ai",
            UA,
            Some(&msg),
            Some(&session),
            wire_body.len(),
            encoding,
        );
        let req = GateRequest::new(
            Some(lane.clone()),
            "opencode.ai",
            443,
            "POST",
            path.clone(),
            headers,
            wire_body,
            shape_ok,
        );
        let capture = Arc::new(HelloCapture::default());
        let transport =
            match ShapedRustlsTransport::with_cli_shape_capture("opencode.ai", capture.clone()) {
                Ok(t) => Arc::new(t),
                Err(e) => {
                    println!("attempt={attempt} lane={lane} build_error={e}");
                    continue;
                }
            };
        let client = GateClient::with_timeouts(transport, timeouts);
        println!("attempt={attempt} lane={lane} session={session} request={msg}",);
        match client.execute(req).await {
            Ok(mut resp) => {
                let hello = capture.take();
                let hello_desc = hello
                    .as_deref()
                    .map(|h| format!("{}B fnv={:08x}", h.len(), fnv(h)))
                    .unwrap_or_else(|| "none".to_string());
                println!(
                    "  tls={:?} cipher={:?} alpn={:?} hello={hello_desc}",
                    resp.tls.version, resp.tls.cipher_suite, resp.tls.alpn
                );
                let ra = resp.headers.get("Retry-After").map(str::to_owned);
                let class = resp
                    .classification
                    .as_ref()
                    .map(|c| format!("{:?}/{:?}", c.refusal, c.kind))
                    .unwrap_or_else(|| "none".into());
                println!(
                    "  status={} reason={:?} retry_after={:?} class={class}",
                    resp.status, resp.reason, ra
                );

                let mut seen = Vec::new();
                let mut read_err = None;
                while seen.len() < 256 * 1024 {
                    match resp.body.next_chunk(16 * 1024).await {
                        Ok(Some(chunk)) => seen.extend_from_slice(&chunk),
                        Ok(None) => break,
                        Err(e) => {
                            read_err = Some(e.to_string());
                            break;
                        }
                    }
                }
                let text = String::from_utf8_lossy(&seen);
                let (content, usage, content_text) = looks_like_answer(&text);
                println!(
                    "  body={}B content={content} usage={usage} content_text={:?} read_error={:?}",
                    seen.len(),
                    content_text,
                    read_err
                );
                println!("  body_head={}", body_head(&seen, 400));
                if seen.len() > 400 {
                    let start = seen.len().saturating_sub(400);
                    println!("  body_tail={}", body_head(&seen[start..], 400));
                }

                if resp.status == 200 && (content || usage) {
                    println!("VERDICT 200 real answer/usage");
                    return;
                }
                if resp.status == 200 {
                    println!("VERDICT 200 but no content/usage marker; trying next lane");
                    continue;
                }
                let spent = resp.classification.as_ref().is_some_and(|c| {
                    matches!(
                        c.refusal,
                        rr_gate::Refusal::DayScale
                            | rr_gate::Refusal::FreeUsageLimit
                            | rr_gate::Refusal::ShortWindow
                            | rr_gate::Refusal::Group
                    )
                });
                if spent {
                    println!("  lane spent (429); next lane");
                    continue;
                }
                println!("VERDICT non-200 refusal; stop (shape/account/transport)");
                return;
            }
            Err(e) => {
                let hello = capture.take();
                println!(
                    "  transport_error={e} hello={}B",
                    hello.as_deref().map(|h| h.len()).unwrap_or(0)
                );
                continue;
            }
        }
    }
    println!("VERDICT no 200 across {} lane(s)", lanes.len().min(4));
}
