//! DeepAI Code key minting.
//!
//! Go's `DeepAILogin` opens the DeepAI desktop sign-in page, captures the
//! OAuth-style callback on a loopback port, exchanges the one-time code for an
//! api-key and appends it to the `deepai-code` provider. This module keeps the
//! same flow without a browser dependency: the caller supplies the browser
//! opener (the panel action), while the loopback capture and exchange happen
//! here and are unit-testable against a local HTTP server.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::time::{Duration, Instant};

/// Unmetered (0 Theos) ids of the DeepAI Code lane, same list as the Go GUI.
pub const MODELS: &[&str] = &[
    "glm-5.3-flash",
    "deepseek-v4.1-flash",
    "mimo-2.6-flash",
    "qwen-3.8-flash",
    "minimax-m3.1-flash",
    "muse-ember",
    "solar-mini-4",
    "gpt-6-luna",
    "mimo-2.6-pro",
    "glyph-cluster",
    "deepai-cyber",
];

pub const PROVIDER: &str = "deepai-code";

/// Provider headers the Go GUI writes on first use (DeepAI instance marker).
pub fn provider_headers() -> Vec<(&'static str, String)> {
    vec![
        ("X-DeepAI-Code-Theos", "7".to_string()),
        ("X-DeepAI-Code-Instance", random_hex(16)),
    ]
}
pub const EXCHANGE_URL: &str = "https://api.deepai.org/deepai_code/desktop_auth/exchange";
const AUTH_URL: &str = "https://api.deepai.org/deepai_code/desktop_auth/";
const USER_AGENT: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/131.0.0.0 Safari/537.36";

/// What the exchange returns; only the key and username are used.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MintedKey {
    pub api_key: String,
    pub username: String,
}

/// Open the browser sign-in and wait for the callback, then exchange the code.
///
/// `open` is injected so tests can skip launching a browser; production passes
/// [`open_browser`].
pub fn login(open: &dyn Fn(&str) -> Result<(), String>) -> Result<MintedKey, String> {
    login_with_exchange(open, EXCHANGE_URL)
}

/// [`login`] with a caller-chosen exchange endpoint. The callback stays on
/// loopback; tests point `exchange_url` at their own local server so the whole
/// mint path runs without external network.
pub fn login_with_exchange(
    open: &dyn Fn(&str) -> Result<(), String>,
    exchange_url: &str,
) -> Result<MintedKey, String> {
    let listener =
        TcpListener::bind(("127.0.0.1", 0)).map_err(|e| format!("bind loopback callback: {e}"))?;
    let port = listener
        .local_addr()
        .map_err(|e| format!("loopback address: {e}"))?
        .port();
    let state = random_hex(32);
    let url = format!("{AUTH_URL}?state={}&port={port}", url_encode(&state));
    open(&url)?;
    let code = wait_for_code(&listener, &state, Duration::from_secs(300))?;
    exchange_code_at(exchange_url, &code)
}

/// Blocking loopback accept loop. Non-blocking polling keeps the deadline
/// honest without `SO_RCVTIMEO`, which Windows does not apply to `accept`.
fn wait_for_code(
    listener: &TcpListener,
    expected_state: &str,
    timeout: Duration,
) -> Result<String, String> {
    listener
        .set_nonblocking(true)
        .map_err(|e| format!("loopback nonblocking: {e}"))?;
    let deadline = Instant::now() + timeout;
    loop {
        match listener.accept() {
            Ok((mut socket, _)) => {
                let _ = socket.set_read_timeout(Some(Duration::from_secs(5)));
                let code = match handle_callback(&mut socket, expected_state) {
                    Ok(code) => code,
                    Err(err) => {
                        // A stray request (favicon, preflight) must not kill
                        // the sign-in; only the real callback carries state.
                        if err == "state mismatch" {
                            continue;
                        }
                        return Err(err);
                    }
                };
                return Ok(code);
            }
            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                if Instant::now() >= deadline {
                    return Err("sign-in was not completed within 5 minutes".into());
                }
                std::thread::sleep(Duration::from_millis(100));
            }
            Err(err) => return Err(format!("loopback accept: {err}")),
        }
    }
}

fn handle_callback(socket: &mut TcpStream, expected_state: &str) -> Result<String, String> {
    let mut buf = [0u8; 8192];
    let n = socket
        .read(&mut buf)
        .map_err(|e| format!("callback read: {e}"))?;
    let request = String::from_utf8_lossy(&buf[..n]);
    let path = request
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .ok_or_else(|| "callback: malformed request line".to_string())?;
    let (state, code) = parse_callback(path)?;
    if state != expected_state {
        let _ = respond(socket, 400, "state mismatch");
        return Err("state mismatch".into());
    }
    if code.is_empty() {
        let _ = respond(socket, 400, "no code");
        return Err("callback carried no code".into());
    }
    let _ = respond(socket, 200, "DeepAI: sign-in complete — close this window.");
    Ok(code)
}

fn respond(socket: &mut TcpStream, status: u16, body: &str) -> std::io::Result<()> {
    let reason = if status == 200 { "OK" } else { "Bad Request" };
    let response = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    socket.write_all(response.as_bytes())
}

/// Parse `/auth-callback?code=..&state=..` into `(state, code)`.
fn parse_callback(path: &str) -> Result<(String, String), String> {
    let query = path
        .split_once('?')
        .map(|(_, query)| query)
        .ok_or_else(|| "callback: no query string".to_string())?;
    let mut state = String::new();
    let mut code = String::new();
    for part in query.split('&') {
        let Some((key, value)) = part.split_once('=') else {
            continue;
        };
        match key {
            "state" => state = url_decode(value),
            "code" => code = url_decode(value),
            _ => {}
        }
    }
    if state.is_empty() {
        return Err("callback: missing state".into());
    }
    Ok((state, code))
}

/// POST the one-time code to the exchange endpoint. Kept separate so a test
/// can point it at a local server.
pub fn exchange_code(code: &str) -> Result<MintedKey, String> {
    exchange_code_at(EXCHANGE_URL, code)
}

fn exchange_code_at(url: &str, code: &str) -> Result<MintedKey, String> {
    let body = serde_json::json!({ "code": code }).to_string();
    let mut response = ureq::post(url)
        .header("Content-Type", "application/json")
        .header("User-Agent", USER_AGENT)
        .send(body)
        .map_err(|e| format!("exchange: {e}"))?;
    let status = response.status().as_u16();
    let text = response
        .body_mut()
        .with_config()
        .limit(1 << 20)
        .read_to_string()
        .map_err(|e| format!("exchange body: {e}"))?;
    if status != 200 {
        return Err(format!("exchange HTTP {status}: {text}"));
    }
    let value: serde_json::Value =
        serde_json::from_str(&text).map_err(|e| format!("exchange json: {e}"))?;
    let api_key = value
        .get("api_key")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default()
        .trim()
        .to_string();
    if api_key.is_empty() {
        return Err("exchange returned no api_key".into());
    }
    let username = value
        .get("username")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default()
        .to_string();
    Ok(MintedKey { api_key, username })
}

/// Launch the OS browser. Errors are returned so the panel can show them
/// instead of waiting five minutes for a window that never opened.
pub fn open_browser(url: &str) -> Result<(), String> {
    #[cfg(windows)]
    let spawned = std::process::Command::new("rundll32")
        .args(["url.dll,FileProtocolHandler", url])
        .spawn();
    #[cfg(target_os = "macos")]
    let spawned = std::process::Command::new("open").arg(url).spawn();
    #[cfg(all(unix, not(target_os = "macos")))]
    let spawned = std::process::Command::new("xdg-open").arg(url).spawn();
    spawned
        .map(|_| ())
        .map_err(|e| format!("browser did not open: {e}"))
}

fn random_hex(bytes: usize) -> String {
    let mut data = vec![0u8; bytes];
    // A loopback OAuth state is anti-CSRF, not a secret at rest. Use the OS
    // RNG when available and only fall back to a time hash if it is not.
    if getrandom(&mut data).is_err() {
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        for (i, byte) in data.iter_mut().enumerate() {
            *byte = ((stamp >> (i % 16 * 8)) as u8) ^ (i as u8);
        }
    }
    data.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(windows)]
fn getrandom(buf: &mut [u8]) -> Result<(), ()> {
    // BCryptGenRandom is available through the Windows system APIs; avoiding a
    // new crate keeps the build self-contained. The exact algorithm is not
    // load-bearing (the state is compared on loopback within five minutes).
    #[link(name = "bcrypt")]
    extern "system" {
        fn BCryptGenRandom(
            algo: *mut std::ffi::c_void,
            buffer: *mut u8,
            len: u32,
            flags: u32,
        ) -> i32;
    }
    const BCRYPT_USE_SYSTEM_PREFERRED_RNG: u32 = 0x0000_0002;
    // SAFETY: buf is valid for `len` bytes; passing a null algorithm handle
    // with BCRYPT_USE_SYSTEM_PREFERRED_RNG is the documented contract.
    let status = unsafe {
        BCryptGenRandom(
            std::ptr::null_mut(),
            buf.as_mut_ptr(),
            buf.len() as u32,
            BCRYPT_USE_SYSTEM_PREFERRED_RNG,
        )
    };
    if status == 0 {
        Ok(())
    } else {
        Err(())
    }
}

#[cfg(not(windows))]
fn getrandom(buf: &mut [u8]) -> Result<(), ()> {
    use std::io::Read;
    std::fs::File::open("/dev/urandom")
        .and_then(|mut file| file.read_exact(buf))
        .map_err(|_| ())
}

fn url_encode(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char)
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

fn url_decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(value) = u8::from_str_radix(&text[i + 1..i + 3], 16) {
                out.push(value);
                i += 3;
                continue;
            }
        }
        out.push(if bytes[i] == b'+' { b' ' } else { bytes[i] });
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn callback_query_is_parsed_and_decoded() {
        let (state, code) = parse_callback("/auth-callback?code=a%2Fb&state=s%20t").unwrap();
        assert_eq!(state, "s t");
        assert_eq!(code, "a/b");
    }

    #[test]
    fn callback_without_state_is_rejected() {
        assert!(parse_callback("/auth-callback?code=x").is_err());
        assert!(parse_callback("/auth-callback").is_err());
    }

    #[test]
    fn exchange_reads_key_and_username() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            // A single read can stop at the header/body boundary; read the
            // whole request the way a real server would before asserting.
            let mut request = Vec::new();
            let mut buf = [0u8; 4096];
            loop {
                let n = socket.read(&mut buf).unwrap();
                if n == 0 {
                    break;
                }
                request.extend_from_slice(&buf[..n]);
                let text = String::from_utf8_lossy(&request);
                if let Some(head_end) = text.find("\r\n\r\n") {
                    let want = text[..head_end]
                        .lines()
                        .find_map(|line| {
                            let (name, value) = line.split_once(':')?;
                            if name.eq_ignore_ascii_case("content-length") {
                                value.trim().parse::<usize>().ok()
                            } else {
                                None
                            }
                        })
                        .unwrap_or(0);
                    if request.len() >= head_end + 4 + want {
                        break;
                    }
                }
            }
            let request = String::from_utf8_lossy(&request);
            assert!(request.starts_with("POST /exchange HTTP/1.1"));
            assert!(request.contains("\"code\":\"one-time\""));
            let body = r#"{"api_key":"sk-test","username":"operator","is_pro":false}"#;
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(response.as_bytes()).unwrap();
        });
        let key =
            exchange_code_at(&format!("http://127.0.0.1:{port}/exchange"), "one-time").unwrap();
        server.join().unwrap();
        assert_eq!(key.api_key, "sk-test");
        assert_eq!(key.username, "operator");
    }

    #[test]
    fn loopback_capture_accepts_the_real_callback() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        let state = "abc123".to_string();
        let expected = state.clone();
        let server = std::thread::spawn(move || {
            wait_for_code(&listener, &expected, Duration::from_secs(5)).unwrap()
        });
        // Give the accept loop one poll before connecting.
        std::thread::sleep(Duration::from_millis(150));
        let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
        stream
            .write_all(b"GET /auth-callback?code=the-code&state=abc123 HTTP/1.1\r\nHost: x\r\n\r\n")
            .unwrap();
        let mut reply = [0u8; 128];
        let _ = stream.read(&mut reply);
        assert_eq!(server.join().unwrap(), "the-code");
    }
}
