//! Start N real WARP lanes in one process, probe each, and report the RSS.
//!
//! ```text
//! cargo run -p rr-warp --example lane_bench -- D:/warp-accounts 3
//! ```
//!
//! `accounts/` must contain at least N Go-compatible account directories.
//! Lanes listen on ephemeral loopback ports (the pool normally assigns
//! 28000-28099). Nothing here touches the live 8787/9001 services.

use std::time::Duration;

use rr_warp::{list_accounts, process_rss_bytes, LaneConfig, WarpLane};

fn mib(bytes: u64) -> f64 {
    bytes as f64 / (1024.0 * 1024.0)
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let accounts_dir = args
        .next()
        .ok_or("usage: lane_bench <accounts-dir> [count]")?;
    let count: usize = args.next().unwrap_or_else(|| "1".into()).parse()?;

    let accounts = list_accounts(&accounts_dir)?;
    if accounts.len() < count {
        return Err(format!("{} accounts available, {count} requested", accounts.len()).into());
    }
    let before = process_rss_bytes().unwrap_or(0);
    println!(
        "accounts={} lanes={count} rss_before={:.1} MiB",
        accounts.len(),
        mib(before)
    );

    let mut lanes = Vec::new();
    for (i, account) in accounts.iter().take(count).enumerate() {
        let t = std::time::Instant::now();
        let cfg = LaneConfig::new(
            &account.path,
            "127.0.0.1:0".parse()?,
            "127.0.0.1:0".parse()?,
        );
        let lane = WarpLane::start(cfg).await?;
        let egress = lane.probe().await?;
        let after = process_rss_bytes().unwrap_or(0);
        println!(
            "lane {i}: account={} socks={} http={} handshake={}ms probe={}ms ip={:?} /64={:?} colo={:?} warp={:?} rss={:.1} MiB start={}ms",
            account.id,
            lane.socks_addr().unwrap(),
            lane.http_addr().unwrap(),
            egress.handshake_ms,
            egress.latency_ms,
            egress.public_ip,
            egress.group64,
            egress.colo,
            egress.warp,
            mib(after),
            t.elapsed().as_millis()
        );
        lanes.push(lane);
    }

    let after = process_rss_bytes().unwrap_or(0);
    let delta = after.saturating_sub(before);
    println!(
        "rss_after={:.1} MiB delta={:.1} MiB per_lane={:.1} MiB",
        mib(after),
        mib(delta),
        mib(delta) / count as f64
    );
    for mut lane in lanes {
        lane.stop().await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    let end = process_rss_bytes().unwrap_or(0);
    println!("rss_after_stop={:.1} MiB", mib(end));
    Ok(())
}
