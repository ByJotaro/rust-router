//! Live chat-completion probe used by the tray "Test" item and the panel.
//!
//! This speaks the gateway's OpenAI-compatible surface, not the UI API: the
//! panel reports the real HTTP status and a short answer, or the real error.
//! The probe is intentionally tiny (`max_tokens: 8`) so it costs almost
//! nothing and never turns a tray click into a long generation.

use std::time::{Duration, Instant};

#[derive(Clone, Debug, Default, PartialEq)]
pub struct GatewayProbe {
    pub ok: bool,
    pub http_status: u16,
    pub latency_ms: u64,
    pub model: String,
    pub reply: String,
    pub error: String,
}

impl GatewayProbe {
    pub fn summary(&self) -> String {
        if self.ok {
            format!(
                "chat ok · {} · {}ms · {:?}",
                if self.model.is_empty() {
                    "?"
                } else {
                    &self.model
                },
                self.latency_ms,
                self.reply
            )
        } else if self.http_status > 0 {
            format!("chat FAILED · HTTP {} · {}", self.http_status, self.error)
        } else {
            format!("chat FAILED · {}", self.error)
        }
    }
}

/// Normalize `127.0.0.1:19001`, `http://host`, or a base already ending in
/// `/v1` into the chat-completions URL.
pub fn chat_url(base: &str) -> String {
    let mut base = base.trim().trim_end_matches('/').to_owned();
    if base.is_empty() {
        return String::new();
    }
    if !base.contains("://") {
        base = format!("http://{base}");
    }
    if base.ends_with("/v1") {
        format!("{base}/chat/completions")
    } else if base.ends_with("/chat/completions") {
        base
    } else {
        format!("{base}/v1/chat/completions")
    }
}

/// Run one short non-streaming chat completion. `Err` means the probe could
/// not be attempted (bad URL); an HTTP failure is a successful probe report
/// with `ok: false` so the panel can show the upstream status.
pub fn probe_gateway(base: &str, token: &str, model: &str) -> Result<GatewayProbe, String> {
    let url = chat_url(base);
    if url.is_empty() {
        return Err("gateway address is empty (snapshot settings.gateway_addr)".to_owned());
    }
    let agent = ureq::Agent::new_with_config(
        ureq::Agent::config_builder()
            .timeout_global(Some(Duration::from_secs(20)))
            .timeout_connect(Some(Duration::from_secs(4)))
            .http_status_as_error(false)
            .build(),
    );
    let body = serde_json::json!({
        "model": model,
        "messages": [{"role": "user", "content": "Reply with the single word: pong"}],
        "max_tokens": 8,
        "stream": false
    });
    let mut request = agent
        .post(&url)
        .header("Accept", "application/json")
        .header("Content-Type", "application/json");
    if !token.is_empty() {
        request = request.header("Authorization", format!("Bearer {token}"));
    }
    let started = Instant::now();
    let response = match request.send(serde_json::to_string(&body).map_err(|e| e.to_string())?) {
        Ok(response) => response,
        Err(err) => {
            return Ok(GatewayProbe {
                ok: false,
                http_status: 0,
                latency_ms: started.elapsed().as_millis() as u64,
                model: model.to_owned(),
                reply: String::new(),
                error: err.to_string(),
            })
        }
    };
    let status = response.status().as_u16();
    let mut response = response;
    let text = response
        .body_mut()
        .with_config()
        .limit(2 * 1024 * 1024)
        .read_to_string()
        .unwrap_or_else(|err| format!("<body: {err}>"));
    let latency_ms = started.elapsed().as_millis() as u64;
    if !(200..300).contains(&status) {
        return Ok(GatewayProbe {
            ok: false,
            http_status: status,
            latency_ms,
            model: model.to_owned(),
            reply: String::new(),
            error: truncate(&text, 240),
        });
    }
    let reply = extract_reply(&text).unwrap_or_default();
    Ok(GatewayProbe {
        ok: true,
        http_status: status,
        latency_ms,
        model: model.to_owned(),
        reply,
        error: String::new(),
    })
}

fn extract_reply(text: &str) -> Option<String> {
    let value: serde_json::Value = serde_json::from_str(text).ok()?;
    let content = value
        .pointer("/choices/0/message/content")
        .and_then(|v| v.as_str())
        .or_else(|| value.pointer("/choices/0/text").and_then(|v| v.as_str()))
        .or_else(|| value.get("content").and_then(|v| v.as_str()))
        .unwrap_or("");
    Some(truncate(content.trim(), 160))
}

fn truncate(text: &str, max: usize) -> String {
    if text.chars().count() <= max {
        text.to_owned()
    } else {
        let cut: String = text.chars().take(max).collect();
        format!("{cut}…")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn url_normalization() {
        assert_eq!(
            chat_url("127.0.0.1:19001"),
            "http://127.0.0.1:19001/v1/chat/completions"
        );
        assert_eq!(chat_url("http://x/v1/"), "http://x/v1/chat/completions");
        assert_eq!(
            chat_url("https://x/v1/chat/completions"),
            "https://x/v1/chat/completions"
        );
        assert!(chat_url(" ").is_empty());
    }

    fn read_request(stream: &mut std::net::TcpStream) -> String {
        use std::io::Read;
        let mut buf = Vec::new();
        loop {
            let mut chunk = [0_u8; 4096];
            let n = stream.read(&mut chunk).unwrap();
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&chunk[..n]);
            let text = String::from_utf8_lossy(&buf);
            if let Some(head_end) = text.find("\r\n\r\n") {
                let content_len = text[..head_end]
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse::<usize>().ok())?
                    })
                    .unwrap_or(0);
                if buf.len() >= head_end + 4 + content_len {
                    break;
                }
            }
        }
        String::from_utf8_lossy(&buf).to_string()
    }

    #[test]
    fn probe_reports_real_status_and_reply() {
        use std::io::Write;
        use std::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let request = read_request(&mut stream);
            assert!(request.starts_with("POST /v1/chat/completions "));
            let body = r#"{"choices":[{"message":{"content":"pong"}}]}"#;
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(response.as_bytes()).unwrap();
        });
        let probe = probe_gateway(&base, "", "muse").unwrap();
        assert!(probe.ok, "{probe:?}");
        assert_eq!(probe.http_status, 200);
        assert_eq!(probe.reply, "pong");
        server.join().unwrap();
    }

    #[test]
    fn probe_reports_http_error_body() {
        use std::io::Write;
        use std::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let _ = read_request(&mut stream);
            let body = r#"{"error":"no provider"}"#;
            let response = format!(
                "HTTP/1.1 502 Bad Gateway\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(response.as_bytes()).unwrap();
            stream.flush().unwrap();
            // Windows may RST a closing loopback socket before the client
            // reads the buffered 502; keep the peer alive briefly.
            std::thread::sleep(Duration::from_millis(500));
        });
        let probe = probe_gateway(&base, "t", "muse").unwrap();
        assert!(!probe.ok);
        assert_eq!(probe.http_status, 502, "{probe:?}");
        assert!(probe.error.contains("no provider"));
        server.join().unwrap();
    }
}
