//! Bounded lane admission probe.
//!
//! Sends the small canonical env+tools body through one lane, reads the
//! response head and at most [`PROBE_PEEK_BYTES`] of body, then closes. A 200
//! stream is never drained; refusal classification is already done by
//! `GateClient` on its bounded error-body peek.

use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use rr_net::Headers;

use crate::canon::gate_probe_body;
use crate::classify::{parse_retry_after_secs, Classified};
use crate::client::{GateClient, GateRequest, GateResponse, GateTimeouts};
use crate::headers::{opencode_cli_headers, CHAT_COMPLETIONS_PATH, OPENCODE_UA_2X};
use crate::session::{mint_cli_id, mint_session};
use crate::transport::{ShapedRustlsTransport, TlsInfo, TlsTransport};

/// Maximum body bytes returned for diagnostics. A successful stream is not
/// consumed past this prefix.
pub const PROBE_PEEK_BYTES: usize = 1024;

/// One bounded admission result. `body_peek` is response bytes only; callers
/// must never log the request body.
#[derive(Clone, Debug)]
pub struct LaneProbe {
    pub status: u16,
    pub classification: Option<Classified>,
    pub retry_after: Option<u64>,
    pub body_peek: Vec<u8>,
    pub tls: TlsInfo,
    pub elapsed_ms: u64,
}

/// Probe one lane with the current official CLI shape. Read-only: one POST
/// through the lane, no pool/admin mutation.
pub async fn probe_lane(
    lane: impl Into<String>,
    model: &str,
    timeout: Duration,
) -> io::Result<LaneProbe> {
    if timeout.is_zero() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "probe timeout must be positive",
        ));
    }
    let transport = Arc::new(ShapedRustlsTransport::opencode()?);
    probe_with(
        Some(lane.into()),
        "opencode.ai",
        443,
        model,
        timeout,
        transport,
    )
    .await
}

/// Testable target: `proxy=None` connects directly to `host:port` with the
/// supplied transport (local TLS server), while the public API pins the
/// opencode lane/host pair.
pub(crate) async fn probe_with(
    proxy: Option<String>,
    host: &str,
    port: u16,
    model: &str,
    timeout: Duration,
    transport: Arc<dyn TlsTransport>,
) -> io::Result<LaneProbe> {
    let started = Instant::now();
    let fut = async {
        let now = unix_ms();
        let seed = format!(
            "{}|{}|{model}|rr-probe",
            proxy.as_deref().unwrap_or(host),
            host
        );
        let session = mint_session(&seed, now);
        let msg = mint_cli_id("msg_", &session, now);
        let body = gate_probe_body(model);
        let shape_ok = crate::canon::gated_shape_complete(&body, true);
        let (wire_body, encoding) = crate::headers::encode_gate_body(&body);
        let headers: Headers = opencode_cli_headers(
            host,
            OPENCODE_UA_2X,
            Some(&msg),
            Some(&session),
            wire_body.len(),
            encoding,
        );
        let req = GateRequest::new(
            proxy,
            host,
            port,
            "POST",
            CHAT_COMPLETIONS_PATH,
            headers,
            wire_body,
            shape_ok,
        );
        let client = GateClient::with_timeouts(
            transport,
            GateTimeouts {
                connect: timeout,
                write: timeout,
                response_head: timeout,
                body_idle: timeout,
            },
        );
        let resp = client.execute(req).await?;
        let GateResponse {
            status,
            headers,
            classification,
            tls,
            mut body,
            ..
        } = resp;
        let retry_after = classification
            .as_ref()
            .and_then(|c| c.retry_after_s)
            .or_else(|| headers.get("Retry-After").and_then(parse_retry_after_secs));
        let mut body_peek = Vec::new();
        while body_peek.len() < PROBE_PEEK_BYTES {
            let want = PROBE_PEEK_BYTES - body_peek.len();
            match body.next_chunk(want).await? {
                Some(chunk) => body_peek.extend_from_slice(&chunk),
                None => break,
            }
        }
        let _ = body.close().await;
        Ok::<_, io::Error>(LaneProbe {
            status,
            classification,
            retry_after,
            body_peek,
            tls,
            elapsed_ms: 0,
        })
    };

    match tokio::time::timeout(timeout, fut).await {
        Ok(Ok(mut result)) => {
            result.elapsed_ms = started.elapsed().as_millis() as u64;
            Ok(result)
        }
        Ok(Err(e)) => Err(e),
        Err(_) => Err(timeout_error(timeout)),
    }
}

fn unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn timeout_error(duration: Duration) -> io::Error {
    io::Error::new(
        io::ErrorKind::TimedOut,
        format!("lane probe timed out after {duration:?}"),
    )
}
