//! HTTP/1.1 proxy CONNECT and response-head parsing.
//!
//! The CONNECT bytes mirror the Go shim byte for byte:
//! `CONNECT host:443 HTTP/1.1`, `Host: host:443`,
//! `Proxy-Connection: keep-alive`, blank line.
//!
//! Response parsing is streaming: the returned tunnel keeps the `BufReader`,
//! so bytes the proxy sent immediately after its head are not lost.

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncWrite, BufReader, ReadBuf};
use tokio::net::TcpStream;

use crate::headers::{parse_header_lines, Headers};

/// Maximum decoded response-head bytes. Not a body limit: this only stops a
/// peer from growing one `Vec` without bound before the body starts.
const MAX_HEAD_BYTES: usize = 256 * 1024;

/// A parsed HTTP/1.1 response head.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResponseHead {
    pub status: u16,
    pub reason: String,
    pub headers: Headers,
}

impl ResponseHead {
    pub fn is_success(&self) -> bool {
        (200..300).contains(&self.status)
    }
}

/// Read a response status line and header block. Stops after the empty line
/// and leaves any following body bytes in `reader`.
pub async fn read_response_head<R>(reader: &mut R) -> io::Result<ResponseHead>
where
    R: AsyncBufRead + Unpin,
{
    let mut line = Vec::with_capacity(128);
    let mut head_bytes = 0usize;

    read_line(reader, &mut line, &mut head_bytes).await?;
    if line.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "empty response status line",
        ));
    }
    let status_line = std::str::from_utf8(&line)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "non-UTF-8 status line"))?;
    let mut parts = status_line.splitn(3, ' ');
    let version = parts.next().unwrap_or("");
    if version != "HTTP/1.1" && version != "HTTP/1.0" {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unsupported response version {version:?}"),
        ));
    }
    let code = parts
        .next()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "status line without code"))?;
    let status = code
        .parse::<u16>()
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "malformed status code"))?;
    let reason = parts.next().unwrap_or("").to_string();

    let mut lines: Vec<Vec<u8>> = Vec::new();
    loop {
        read_line(reader, &mut line, &mut head_bytes).await?;
        if line.is_empty() {
            break;
        }
        lines.push(line.clone());
    }
    let headers = parse_header_lines(lines.iter().map(|l| l.as_slice()))?;
    Ok(ResponseHead {
        status,
        reason,
        headers,
    })
}

/// Read one CRLF-terminated line into `out` (without CR/LF). Returns early on
/// EOF with whatever was read; the caller's empty check then reports the
/// truncation.
async fn read_line<R>(reader: &mut R, out: &mut Vec<u8>, total: &mut usize) -> io::Result<()>
where
    R: AsyncBufRead + Unpin,
{
    out.clear();
    loop {
        let (used, found) = {
            let buf = reader.fill_buf().await?;
            if buf.is_empty() {
                return Ok(());
            }
            match buf.iter().position(|&b| b == b'\n') {
                Some(pos) => {
                    out.extend_from_slice(&buf[..pos]);
                    (pos + 1, true)
                }
                None => {
                    out.extend_from_slice(buf);
                    (buf.len(), false)
                }
            }
        };
        *total = total.saturating_add(used);
        if *total > MAX_HEAD_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "response head exceeds limit",
            ));
        }
        reader.consume(used);
        if found {
            break;
        }
    }
    if out.last() == Some(&b'\r') {
        out.pop();
    }
    Ok(())
}

/// A TCP tunnel established through an HTTP proxy, with the proxy's response
/// head and any buffered tail preserved.
pub struct ProxyTunnel {
    pub head: ResponseHead,
    reader: BufReader<TcpStream>,
}

impl ProxyTunnel {
    pub fn into_parts(self) -> (ResponseHead, BufReader<TcpStream>) {
        (self.head, self.reader)
    }
}

impl AsyncRead for ProxyTunnel {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.reader).poll_read(cx, buf)
    }
}

impl AsyncWrite for ProxyTunnel {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.reader).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.reader).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.reader).poll_shutdown(cx)
    }
}

/// Connect to `host:port` through an HTTP proxy with a CONNECT request.
///
/// `proxy` accepts `host:port` or an `http://`/`https://`-prefixed address
/// (the scheme is stripped; the hop is always plain TCP, matching the lanes).
pub async fn connect_via_proxy(proxy: &str, host: &str, port: u16) -> io::Result<ProxyTunnel> {
    let proxy = strip_scheme(proxy);
    let stream = TcpStream::connect(proxy).await?;
    stream.set_nodelay(true)?;
    let mut reader = BufReader::new(stream);

    let authority = format!("{host}:{port}");
    let mut request = Vec::with_capacity(authority.len() * 2 + 64);
    request.extend_from_slice(b"CONNECT ");
    request.extend_from_slice(authority.as_bytes());
    request.extend_from_slice(b" HTTP/1.1\r\nHost: ");
    request.extend_from_slice(authority.as_bytes());
    request.extend_from_slice(b"\r\nProxy-Connection: keep-alive\r\n\r\n");
    {
        use tokio::io::AsyncWriteExt;
        reader.write_all(&request).await?;
        reader.flush().await?;
    }

    let head = read_response_head(&mut reader).await?;
    if !head.is_success() {
        return Err(io::Error::new(
            io::ErrorKind::ConnectionRefused,
            format!(
                "proxy CONNECT {authority} answered {} {}",
                head.status, head.reason
            ),
        ));
    }
    Ok(ProxyTunnel { head, reader })
}

fn strip_scheme(addr: &str) -> &str {
    addr.strip_prefix("http://")
        .or_else(|| addr.strip_prefix("https://"))
        .unwrap_or(addr)
        .trim_end_matches('/')
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    async fn bind_test_listener() -> TcpListener {
        // docs/PORTS.md: unit/integration listeners live in 29000-29999.
        for port in 29000..29999 {
            if let Ok(l) = TcpListener::bind(("127.0.0.1", port)).await {
                return l;
            }
        }
        panic!("no free test port in 29000-29999");
    }

    #[tokio::test]
    async fn connect_bytes_are_exact_and_tail_is_preserved() {
        let listener = bind_test_listener().await;
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut got = Vec::new();
            let mut byte = [0u8; 1];
            while !got.ends_with(b"\r\n\r\n") {
                assert_eq!(sock.read(&mut byte).await.unwrap(), 1);
                got.push(byte[0]);
            }
            assert_eq!(
                String::from_utf8(got).unwrap(),
                "CONNECT opencode.ai:443 HTTP/1.1\r\nHost: opencode.ai:443\r\nProxy-Connection: keep-alive\r\n\r\n"
            );
            sock.write_all(b"HTTP/1.1 200 Connection Established\r\nX-Proxy: yes\r\n\r\nTAIL")
                .await
                .unwrap();
            sock.flush().await.unwrap();
            // Keep the socket alive until the client has read the tail.
            tokio::time::sleep(Duration::from_millis(200)).await;
        });

        let mut tunnel = connect_via_proxy(&format!("127.0.0.1:{port}"), "opencode.ai", 443)
            .await
            .unwrap();
        assert_eq!(tunnel.head.status, 200);
        assert_eq!(tunnel.head.reason, "Connection Established");
        assert_eq!(tunnel.head.headers.get("x-proxy"), Some("yes"));
        // Header case survives parsing.
        assert_eq!(tunnel.head.headers.iter().next().unwrap().name, "X-Proxy");

        let mut tail = [0u8; 4];
        tunnel.read_exact(&mut tail).await.unwrap();
        assert_eq!(&tail, b"TAIL");
        server.await.unwrap();
    }

    #[tokio::test]
    async fn proxy_refusal_is_an_error_with_status() {
        let listener = bind_test_listener().await;
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 256];
            let _ = sock.read(&mut buf).await;
            sock.write_all(b"HTTP/1.1 407 Proxy Authentication Required\r\n\r\n")
                .await
                .unwrap();
        });
        let err = match connect_via_proxy(&format!("127.0.0.1:{port}"), "example.com", 443).await {
            Ok(_) => panic!("407 must not yield a tunnel"),
            Err(e) => e,
        };
        assert!(err.to_string().contains("407"), "{err}");
    }

    #[tokio::test]
    async fn response_head_parses_case_and_repeats() {
        let raw = b"HTTP/1.1 200 OK\r\nX-Test: one\r\nx-test: two\r\nContent-Length: 0\r\n\r\n";
        let mut reader = BufReader::new(&raw[..]);
        let head = read_response_head(&mut reader).await.unwrap();
        assert_eq!(head.status, 200);
        assert_eq!(head.reason, "OK");
        assert_eq!(
            head.headers.get_all("X-TEST").collect::<Vec<_>>(),
            vec!["one", "two"]
        );
    }
}
