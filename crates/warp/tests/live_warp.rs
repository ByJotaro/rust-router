//! Live WARP dataplane proof. This test is opt-in because it registers or
//! consumes a real Cloudflare WARP device and needs outbound UDP/TCP:
//!
//! ```text
//! WARP_ACCOUNT_DIR=D:/path/to/accounts/<id> cargo test -p rr-warp --test live_warp -- --nocapture
//! ```
//!
//! It starts one lane, probes the egress through the tunnel, then sends the
//! same trace request through BOTH local fronts (HTTP absolute-form and
//! SOCKS5 CONNECT) and checks that every path reports the tunnel address and
//! that the address differs from the host's direct egress.

use std::path::PathBuf;
use std::time::Duration;

use rr_warp::{LaneConfig, WarpLane};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const HOST: &str = "www.cloudflare.com";
const TRACE_HOST: &str = "cloudflare.com";
const TRACE_IP6: &str = "[2606:4700:4700::1111]";
const PATH: &str = "/cdn-cgi/trace";
const TIMEOUT: Duration = Duration::from_secs(25);

fn account_dir() -> Option<PathBuf> {
    std::env::var_os("WARP_ACCOUNT_DIR").map(PathBuf::from)
}

async fn http_get_direct(host: &str, port: u16, path: &str) -> std::io::Result<String> {
    let fut = async {
        let mut stream = TcpStream::connect((host, port)).await?;
        stream.set_nodelay(true).ok();
        let req = format!(
            "GET {path} HTTP/1.1\r\nHost: {host}\r\nUser-Agent: rr-warp-test\r\nConnection: close\r\n\r\n"
        );
        stream.write_all(req.as_bytes()).await?;
        let mut out = Vec::new();
        stream.read_to_end(&mut out).await?;
        Ok::<_, std::io::Error>(String::from_utf8_lossy(&out).into_owned())
    };
    tokio::time::timeout(TIMEOUT, fut)
        .await
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "direct HTTP"))?
}

async fn http_proxy_get(
    proxy: std::net::SocketAddr,
    target_host: &str,
    host_header: &str,
    port: u16,
    path: &str,
) -> std::io::Result<String> {
    let fut = async {
        let mut stream = TcpStream::connect(proxy).await?;
        stream.set_nodelay(true).ok();
        let req = format!(
            "GET http://{target_host}:{port}{path} HTTP/1.1\r\nHost: {host_header}\r\nUser-Agent: rr-warp-test\r\nConnection: close\r\n\r\n"
        );
        stream.write_all(req.as_bytes()).await?;
        let mut out = Vec::new();
        stream.read_to_end(&mut out).await?;
        Ok::<_, std::io::Error>(String::from_utf8_lossy(&out).into_owned())
    };
    tokio::time::timeout(TIMEOUT, fut)
        .await
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "HTTP proxy"))?
}

async fn http_connect_get(
    proxy: std::net::SocketAddr,
    target_host: &str,
    host_header: &str,
    port: u16,
    path: &str,
) -> std::io::Result<String> {
    let fut = async {
        let mut stream = TcpStream::connect(proxy).await?;
        stream.set_nodelay(true).ok();
        let connect =
            format!("CONNECT {target_host}:{port} HTTP/1.1\r\nHost: {host_header}:{port}\r\n\r\n");
        stream.write_all(connect.as_bytes()).await?;
        let mut head = Vec::new();
        let mut byte = [0u8; 1];
        while !head.ends_with(b"\r\n\r\n") {
            if head.len() > 16 * 1024 {
                return Err(std::io::Error::other("CONNECT response head too large"));
            }
            let n = stream.read(&mut byte).await?;
            if n == 0 {
                return Err(std::io::Error::other("CONNECT closed before response"));
            }
            head.push(byte[0]);
        }
        let head = String::from_utf8_lossy(&head);
        if !head.starts_with("HTTP/1.1 200") {
            return Err(std::io::Error::other(format!("CONNECT reply: {head}")));
        }
        let req = format!(
            "GET {path} HTTP/1.1\r\nHost: {host_header}\r\nUser-Agent: rr-warp-test\r\nConnection: close\r\n\r\n"
        );
        stream.write_all(req.as_bytes()).await?;
        let mut out = Vec::new();
        stream.read_to_end(&mut out).await?;
        Ok::<_, std::io::Error>(String::from_utf8_lossy(&out).into_owned())
    };
    tokio::time::timeout(TIMEOUT, fut)
        .await
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "HTTP CONNECT"))?
}

async fn socks_get(
    proxy: std::net::SocketAddr,
    target_host: &str,
    host_header: &str,
    port: u16,
    path: &str,
) -> std::io::Result<String> {
    let fut = async {
        let mut stream = TcpStream::connect(proxy).await?;
        stream.set_nodelay(true).ok();
        stream.write_all(&[5, 1, 0]).await?;
        let mut method = [0u8; 2];
        stream.read_exact(&mut method).await?;
        if method != [5, 0] {
            return Err(std::io::Error::other("SOCKS5 method rejected"));
        }
        let mut req = vec![5, 1, 0];
        match target_host
            .trim_matches(['[', ']'])
            .parse::<std::net::IpAddr>()
        {
            Ok(std::net::IpAddr::V6(ip)) => {
                req.push(4);
                req.extend_from_slice(&ip.octets());
            }
            Ok(std::net::IpAddr::V4(ip)) => {
                req.push(1);
                req.extend_from_slice(&ip.octets());
            }
            Err(_) => {
                req.push(3);
                req.push(target_host.len() as u8);
                req.extend_from_slice(target_host.as_bytes());
            }
        }
        req.extend_from_slice(&port.to_be_bytes());
        stream.write_all(&req).await?;
        let mut reply = [0u8; 4];
        stream.read_exact(&mut reply).await?;
        if reply[0] != 5 || reply[1] != 0 {
            return Err(std::io::Error::other(format!("SOCKS5 reply {reply:?}")));
        }
        // Consume the bound address (ATYP + address + port).
        let skip = match reply[3] {
            1 => 4 + 2,
            4 => 16 + 2,
            3 => {
                let mut len = [0u8; 1];
                stream.read_exact(&mut len).await?;
                len[0] as usize + 2
            }
            other => return Err(std::io::Error::other(format!("ATYP {other}"))),
        };
        let mut junk = vec![0u8; skip];
        stream.read_exact(&mut junk).await?;
        let req = format!(
            "GET {path} HTTP/1.1\r\nHost: {host_header}\r\nUser-Agent: rr-warp-test\r\nConnection: close\r\n\r\n"
        );
        stream.write_all(req.as_bytes()).await?;
        let mut out = Vec::new();
        stream.read_to_end(&mut out).await?;
        Ok::<_, std::io::Error>(String::from_utf8_lossy(&out).into_owned())
    };
    tokio::time::timeout(TIMEOUT, fut)
        .await
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "SOCKS proxy"))?
}

fn body(raw: &str) -> &str {
    raw.split_once("\r\n\r\n")
        .map(|(_, body)| body)
        .unwrap_or(raw)
}

fn trace_field(raw: &str, key: &str) -> Option<String> {
    body(raw).lines().find_map(|line| {
        let (k, v) = line.split_once('=')?;
        (k == key).then(|| v.trim().to_string())
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_warp_egress_differs_from_host() {
    let Some(account) = account_dir() else {
        eprintln!(
            "SKIP live_warp_egress_differs_from_host: set WARP_ACCOUNT_DIR to an account directory"
        );
        return;
    };

    let direct = http_get_direct(HOST, 80, PATH)
        .await
        .expect("host direct trace");
    let host_ip = trace_field(&direct, "ip").expect("host trace ip");
    println!("host direct egress: {host_ip}");

    let identity = rr_warp::account::Identity::load(&account).expect("identity load");
    let health =
        rr_warp::probe_endpoint(&identity, "162.159.192.10:2408", Duration::from_secs(8)).await;
    println!(
        "endpoint health: endpoint={} ok={} rtt={}ms",
        health.endpoint, health.ok, health.rtt_ms
    );
    assert!(health.ok, "endpoint handshake probe failed");

    let cfg = LaneConfig::new(
        &account,
        "127.0.0.1:0".parse().unwrap(),
        "127.0.0.1:0".parse().unwrap(),
    );
    let mut lane = WarpLane::start(cfg).await.expect("lane start");
    println!(
        "lane fronts: socks={} http={}",
        lane.socks_addr().unwrap(),
        lane.http_addr().unwrap()
    );
    let egress = lane.probe().await.expect("lane probe");
    println!(
        "WARP handshake={}ms probe={}ms ip={:?} /64={:?} colo={:?} country={:?} warp={:?} endpoint={:?}",
        egress.handshake_ms,
        egress.latency_ms,
        egress.public_ip,
        egress.group64,
        egress.colo,
        egress.country,
        egress.warp,
        egress.endpoint
    );

    assert!(egress.public_ip.is_some(), "probe returned no egress ip");
    assert_eq!(egress.warp, Some(true), "trace did not report warp=on");
    assert!(
        egress.group64.is_some(),
        "egress is not IPv6; the IPv6 path through the tunnel failed: {:?}",
        egress.public_ip
    );
    assert_ne!(
        egress.public_ip.as_deref(),
        Some(host_ip.as_str()),
        "WARP egress equals the host's direct egress"
    );

    let via_http = http_proxy_get(lane.http_addr().unwrap(), TRACE_IP6, TRACE_HOST, 80, PATH)
        .await
        .expect("HTTP proxy trace");
    let http_ip = trace_field(&via_http, "ip").expect("HTTP proxy trace ip");
    println!("HTTP front egress: {http_ip}");
    assert_eq!(Some(http_ip.clone()), egress.public_ip);
    assert_ne!(http_ip, host_ip);

    let via_connect = http_connect_get(lane.http_addr().unwrap(), TRACE_IP6, TRACE_HOST, 80, PATH)
        .await
        .expect("HTTP CONNECT trace");
    let connect_ip = trace_field(&via_connect, "ip").expect("CONNECT trace ip");
    println!("HTTP CONNECT front egress: {connect_ip}");
    assert_eq!(Some(connect_ip.clone()), egress.public_ip);
    assert_ne!(connect_ip, host_ip);

    let via_socks = socks_get(lane.socks_addr().unwrap(), TRACE_IP6, TRACE_HOST, 80, PATH)
        .await
        .expect("SOCKS5 trace");
    let socks_ip = trace_field(&via_socks, "ip").expect("SOCKS5 trace ip");
    println!("SOCKS front egress: {socks_ip}");
    assert_eq!(Some(socks_ip.clone()), egress.public_ip);
    assert_ne!(socks_ip, host_ip);

    // Rotation rebuilds the tunnel and must keep both fronts serving.
    let rotated = lane.rotate().await.expect("lane rotate");
    println!(
        "rotated handshake={}ms ip={:?} /64={:?} colo={:?} endpoint={:?}",
        rotated.handshake_ms, rotated.public_ip, rotated.group64, rotated.colo, rotated.endpoint
    );
    assert!(rotated.public_ip.is_some());
    let after_rotate = http_proxy_get(lane.http_addr().unwrap(), TRACE_IP6, TRACE_HOST, 80, PATH)
        .await
        .expect("HTTP proxy trace after rotate");
    let rotated_ip = trace_field(&after_rotate, "ip").expect("trace ip after rotate");
    assert_eq!(Some(rotated_ip.clone()), rotated.public_ip);
    assert_ne!(rotated_ip, host_ip);

    lane.stop().await;
    println!("PASS: both fronts left through {socks_ip}; rotate served {rotated_ip}");
}
