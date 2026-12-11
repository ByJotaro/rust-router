//! Local SOCKS5 and HTTP CONNECT/forward fronts for a lane.
//!
//! Both fronts only translate the proxy protocol and then hand the raw byte
//! stream to the tunnel. They never buffer a request or response body.

mod http;
mod socks5;

use std::io;
use std::time::Duration;

use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tracing::{debug, warn};

use crate::netstack::DialFn;

pub(crate) fn spawn_socks5(listener: TcpListener, dial: DialFn) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            match listener.accept().await {
                Ok((client, peer)) => {
                    let dial = dial.clone();
                    tokio::spawn(async move {
                        if let Err(e) = socks5::handle(client, dial).await {
                            debug!(%peer, error = %e, "socks5 connection ended");
                        }
                    });
                }
                Err(e) => {
                    warn!(error = %e, "socks5 accept");
                    if matches!(
                        e.kind(),
                        io::ErrorKind::InvalidInput | io::ErrorKind::BrokenPipe
                    ) {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        }
    })
}

pub(crate) fn spawn_http(listener: TcpListener, dial: DialFn) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            match listener.accept().await {
                Ok((client, peer)) => {
                    let dial = dial.clone();
                    tokio::spawn(async move {
                        if let Err(e) = http::handle(client, dial).await {
                            debug!(%peer, error = %e, "http proxy connection ended");
                        }
                    });
                }
                Err(e) => {
                    warn!(error = %e, "http accept");
                    if matches!(
                        e.kind(),
                        io::ErrorKind::InvalidInput | io::ErrorKind::BrokenPipe
                    ) {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::netstack::DialFuture;
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    async fn echo_server() -> std::net::SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let (mut r, mut w) = socket.split();
                    let _ = tokio::io::copy(&mut r, &mut w).await;
                });
            }
        });
        addr
    }

    fn direct_dialer(target: std::net::SocketAddr) -> DialFn {
        Arc::new(move |_host: String, _port: u16| {
            Box::pin(async move {
                let stream = TcpStream::connect(target).await?;
                stream.set_nodelay(true).ok();
                Ok(Box::new(stream) as crate::netstack::BoxStream)
            }) as DialFuture
        })
    }

    #[tokio::test]
    async fn socks5_connect_streams_bytes() {
        let echo = echo_server().await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = spawn_socks5(listener, direct_dialer(echo));
        let mut client = TcpStream::connect(addr).await.unwrap();
        client.write_all(&[5, 1, 0]).await.unwrap();
        let mut resp = [0u8; 2];
        client.read_exact(&mut resp).await.unwrap();
        assert_eq!(resp, [5, 0]);
        let mut req = vec![5, 1, 0, 1];
        req.extend_from_slice(&[127, 0, 0, 1]);
        req.extend_from_slice(&echo.port().to_be_bytes());
        client.write_all(&req).await.unwrap();
        let mut reply = [0u8; 10];
        client.read_exact(&mut reply).await.unwrap();
        assert_eq!(reply[0], 5);
        assert_eq!(reply[1], 0);
        client.write_all(b"ping").await.unwrap();
        let mut got = [0u8; 4];
        client.read_exact(&mut got).await.unwrap();
        assert_eq!(&got, b"ping");
        task.abort();
    }

    #[tokio::test]
    async fn http_connect_streams_bytes() {
        let echo = echo_server().await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = spawn_http(listener, direct_dialer(echo));
        let mut client = TcpStream::connect(addr).await.unwrap();
        let req = format!(
            "CONNECT 127.0.0.1:{} HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n",
            echo.port()
        );
        client.write_all(req.as_bytes()).await.unwrap();
        let mut head = Vec::new();
        let mut byte = [0u8; 1];
        while !head.ends_with(b"\r\n\r\n") {
            client.read_exact(&mut byte).await.unwrap();
            head.push(byte[0]);
        }
        assert!(String::from_utf8_lossy(&head).starts_with("HTTP/1.1 200"));
        client.write_all(b"pong").await.unwrap();
        let mut got = [0u8; 4];
        client.read_exact(&mut got).await.unwrap();
        assert_eq!(&got, b"pong");
        task.abort();
    }

    #[tokio::test]
    async fn http_absolute_form_is_rewritten_to_origin_form() {
        let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server_addr = server.local_addr().unwrap();
        let seen = Arc::new(tokio::sync::Mutex::new(String::new()));
        let seen2 = seen.clone();
        tokio::spawn(async move {
            let (mut socket, _) = server.accept().await.unwrap();
            let mut buf = vec![0u8; 4096];
            let n = socket.read(&mut buf).await.unwrap();
            let head = String::from_utf8_lossy(&buf[..n]).to_string();
            *seen2.lock().await = head.clone();
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
                .await
                .unwrap();
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = spawn_http(listener, direct_dialer(server_addr));
        let mut client = TcpStream::connect(addr).await.unwrap();
        let req = "GET http://example.test/abc?q=1 HTTP/1.1\r\nHost: example.test\r\nProxy-Connection: keep-alive\r\n\r\n";
        client.write_all(req.as_bytes()).await.unwrap();
        let mut out = Vec::new();
        client.read_to_end(&mut out).await.unwrap();
        assert!(String::from_utf8_lossy(&out).contains("200 OK"));
        let head = seen.lock().await.clone();
        assert!(head.starts_with("GET /abc?q=1 HTTP/1.1"), "{head}");
        assert!(head.to_lowercase().contains("host: example.test"), "{head}");
        assert!(!head.to_lowercase().contains("proxy-connection"), "{head}");
        task.abort();
    }
}
