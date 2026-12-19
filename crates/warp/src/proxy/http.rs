use std::io;
use std::time::Duration;

use bytes::BytesMut;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_util::sync::CancellationToken;

use super::cancel_or;
use crate::netstack::DialFn;

const MAX_HEAD: usize = 64 * 1024;
/// Upper bound for receiving a complete request head before we give up.
const HEADER_TIMEOUT: Duration = Duration::from_secs(30);

pub(crate) async fn handle(
    mut client: TcpStream,
    dial: DialFn,
    cancel: CancellationToken,
) -> io::Result<()> {
    client.set_nodelay(true).ok();
    let mut buf = BytesMut::with_capacity(8192);
    let deadline = tokio::time::Instant::now() + HEADER_TIMEOUT;
    let header_end = loop {
        if let Some(pos) = find_header_end(&buf) {
            break pos;
        }
        if buf.len() > MAX_HEAD {
            write_status(&mut client, 431, "Request Header Fields Too Large").await?;
            return Ok(());
        }
        let read = cancel_or(
            &cancel,
            tokio::time::timeout_at(deadline, client.read_buf(&mut buf)),
        )
        .await;
        let n = match read {
            None => return Ok(()),
            Some(Ok(Ok(n))) => n,
            Some(Ok(Err(e))) => return Err(e),
            Some(Err(_)) => {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "http header timeout",
                ))
            }
        };
        if n == 0 {
            return Ok(());
        }
    };
    let head = buf.split_to(header_end + 4);
    let rest = buf;
    let mut headers = [httparse::EMPTY_HEADER; 64];
    let mut req = httparse::Request::new(&mut headers);
    let parsed = match req.parse(&head) {
        Ok(httparse::Status::Complete(_)) => req,
        Ok(httparse::Status::Partial) => {
            write_status(&mut client, 400, "Bad Request").await?;
            return Ok(());
        }
        Err(_) => {
            write_status(&mut client, 400, "Bad Request").await?;
            return Ok(());
        }
    };
    let method = parsed.method.unwrap_or("GET").to_string();
    let target = parsed.path.unwrap_or("/").to_string();

    if method.eq_ignore_ascii_case("CONNECT") {
        let (host, port) = match split_authority(&target) {
            Some(parts) => parts,
            None => {
                write_status(&mut client, 400, "Bad CONNECT target").await?;
                return Ok(());
            }
        };
        let mut stream = match cancel_or(&cancel, dial(host, port)).await {
            None => return Ok(()),
            Some(Ok(stream)) => stream,
            Some(Err(_)) => {
                write_status(&mut client, 502, "Bad Gateway").await?;
                return Ok(());
            }
        };
        let established = cancel_or(
            &cancel,
            client.write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n"),
        )
        .await;
        if !matches!(established, Some(Ok(()))) {
            return Ok(());
        }
        let _ = cancel_or(
            &cancel,
            tokio::io::copy_bidirectional(&mut client, &mut stream),
        )
        .await;
        return Ok(());
    }

    let uri = match http::Uri::try_from(target.as_str()) {
        Ok(uri) if uri.scheme().is_some() && uri.host().is_some() => uri,
        _ => {
            write_status(&mut client, 400, "Proxy requires an absolute URI").await?;
            return Ok(());
        }
    };
    let host = uri.host().unwrap_or("").to_string();
    let port = uri.port_u16().unwrap_or_else(|| {
        if uri.scheme_str() == Some("https") {
            443
        } else {
            80
        }
    });
    let origin = uri
        .path_and_query()
        .map(|p| p.as_str())
        .unwrap_or("/")
        .to_string();

    let mut out = Vec::with_capacity(head.len() + 64);
    out.extend_from_slice(format!("{method} {origin} HTTP/1.1\r\n").as_bytes());
    let mut has_host = false;
    for header in parsed.headers.iter() {
        let name = header.name;
        if name.eq_ignore_ascii_case("proxy-authorization")
            || name.eq_ignore_ascii_case("proxy-connection")
        {
            continue;
        }
        if name.eq_ignore_ascii_case("host") {
            has_host = true;
        }
        out.extend_from_slice(name.as_bytes());
        out.extend_from_slice(b": ");
        out.extend_from_slice(header.value);
        out.extend_from_slice(b"\r\n");
    }
    if !has_host {
        out.extend_from_slice(format!("Host: {host}\r\n").as_bytes());
    }
    out.extend_from_slice(b"\r\n");
    out.extend_from_slice(&rest);

    let mut stream = match cancel_or(&cancel, dial(host, port)).await {
        None => return Ok(()),
        Some(Ok(stream)) => stream,
        Some(Err(_)) => {
            write_status(&mut client, 502, "Bad Gateway").await?;
            return Ok(());
        }
    };
    if cancel_or(&cancel, stream.write_all(&out)).await.is_none() {
        return Ok(());
    }
    let _ = cancel_or(
        &cancel,
        tokio::io::copy_bidirectional(&mut client, &mut stream),
    )
    .await;
    Ok(())
}

fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

fn split_authority(target: &str) -> Option<(String, u16)> {
    if let Some(rest) = target.strip_prefix('[') {
        let end = rest.find(']')?;
        let host = &rest[..end];
        let port = rest[end + 1..].strip_prefix(':')?.parse().ok()?;
        return Some((host.to_string(), port));
    }
    let (host, port) = target.rsplit_once(':')?;
    if host.is_empty() {
        return None;
    }
    Some((host.to_string(), port.parse().ok()?))
}

async fn write_status(client: &mut TcpStream, code: u16, reason: &str) -> io::Result<()> {
    let response =
        format!("HTTP/1.1 {code} {reason}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
    client.write_all(response.as_bytes()).await
}
