//! Live proof of the synchronous `WarpDriver` surface used by rr-pool:
//! start two lanes in one process, probe, rotate, stop, and send an HTTP
//! request through a lane front. Opt-in:
//!
//! ```text
//! WARP_ACCOUNTS_DIR=D:/path/to/accounts cargo test -p rr-warp --test live_driver -- --nocapture
//! ```

use std::time::Duration;

use rr_warp::{list_accounts, loopback, WarpDriver, WarpDriverConfig};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[test]
fn live_driver_starts_two_lanes_and_rotates() {
    let Some(dir) = std::env::var_os("WARP_ACCOUNTS_DIR") else {
        eprintln!("SKIP live_driver_starts_two_lanes_and_rotates: set WARP_ACCOUNTS_DIR");
        return;
    };
    let accounts = list_accounts(&dir).expect("accounts listing");
    if accounts.len() < 2 {
        eprintln!("SKIP: need >=2 accounts, have {}", accounts.len());
        return;
    }

    let cfg = WarpDriverConfig {
        accounts_dir: dir.into(),
        ..Default::default()
    };
    let driver = WarpDriver::new(cfg).expect("driver");

    let t = std::time::Instant::now();
    let e1 = driver
        .start(1, loopback(0), loopback(0))
        .expect("start lane 1");
    println!("start lane1 took {}ms", t.elapsed().as_millis());
    let t = std::time::Instant::now();
    let e2 = driver
        .start(2, loopback(0), loopback(0))
        .expect("start lane 2");
    println!("start lane2 took {}ms", t.elapsed().as_millis());
    println!("lane1 ip={:?} /64={:?}", e1.public_ip, e1.group64);
    println!("lane2 ip={:?} /64={:?}", e2.public_ip, e2.group64);

    let statuses = driver.statuses();
    assert_eq!(statuses.len(), 2);
    assert!(statuses.iter().all(|s| s.alive));
    let http2 = statuses
        .iter()
        .find(|s| s.slot == 2)
        .expect("slot 2")
        .http_addr
        .parse::<std::net::SocketAddr>()
        .expect("http addr");

    let target = "[2606:4700:4700::1111]:80";
    let request = format!(
        "GET http://{target}/cdn-cgi/trace HTTP/1.1\r\nHost: cloudflare.com\r\nConnection: close\r\n\r\n"
    );
    let body = std::thread::spawn(move || {
        let rt = tokio::runtime::Runtime::new().expect("client runtime");
        rt.block_on(async move {
            let mut stream =
                tokio::time::timeout(Duration::from_secs(20), TcpStream::connect(http2))
                    .await
                    .expect("connect timeout")
                    .expect("connect");
            stream.write_all(request.as_bytes()).await.expect("write");
            let mut out = Vec::new();
            stream.read_to_end(&mut out).await.expect("read");
            String::from_utf8_lossy(&out).into_owned()
        })
    })
    .join()
    .expect("client thread");
    let ip = body
        .split_once("\r\n\r\n")
        .map(|(_, b)| b)
        .unwrap_or(&body)
        .lines()
        .find_map(|l| l.strip_prefix("ip=").map(str::to_string))
        .expect("trace ip");
    println!("lane2 HTTP front egress: {ip}");
    assert_eq!(Some(ip), e2.public_ip);

    let t = std::time::Instant::now();
    let r1 = driver.rotate(1).expect("rotate lane 1");
    println!("rotate lane1 took {}ms", t.elapsed().as_millis());
    println!("lane1 rotated ip={:?} /64={:?}", r1.public_ip, r1.group64);
    assert!(driver.status(1).map(|s| s.alive).unwrap_or(false));

    let t = std::time::Instant::now();
    let t1 = driver.retunnel(1).expect("retunnel lane 1");
    println!("retunnel lane1 took {}ms", t.elapsed().as_millis());
    println!(
        "lane1 retunneled ip={:?} /64={:?}",
        t1.public_ip, t1.group64
    );
    assert!(t1.public_ip.is_some());
    assert!(driver.status(1).map(|s| s.alive).unwrap_or(false));

    driver.stop(1);
    driver.stop(2);
    assert!(driver.statuses().is_empty());
    println!("PASS: driver start/probe/rotate/stop with two in-process lanes");
}
