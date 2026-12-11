//! Register one fresh Cloudflare WARP device into an accounts directory.
//!
//! ```text
//! cargo run -p rr-warp --example register -- D:/OMP_TMP/<session>/accounts
//! ```

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = std::env::args()
        .nth(1)
        .ok_or("usage: register <accounts-dir>")?;
    let identity = rr_warp::register(&dir).await?;
    println!(
        "registered id={} local_v4={:?} local_v6={:?} peer_endpoint={:?} account_type={:?}",
        identity.id,
        identity.local_v4().ok(),
        identity.local_v6(),
        identity.peer_endpoint(),
        identity.account.get("account_type").cloned()
    );
    Ok(())
}
