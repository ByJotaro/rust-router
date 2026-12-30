use std::io;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_util::sync::CancellationToken;

use super::cancel_or;
use crate::netstack::DialFn;

const REPLY_OK: [u8; 10] = [5, 0, 0, 1, 0, 0, 0, 0, 0, 0];
/// Upper bound for the greeting + request negotiation before dialing.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(30);

async fn read_exact_timeout(
    client: &mut TcpStream,
    buf: &mut [u8],
    cancel: &CancellationToken,
    deadline: tokio::time::Instant,
) -> io::Result<()> {
    match cancel_or(
        cancel,
        tokio::time::timeout_at(deadline, client.read_exact(buf)),
    )
    .await
    {
        None => Err(io::Error::new(io::ErrorKind::Interrupted, "cancelled")),
        Some(Ok(Ok(_))) => Ok(()),
        Some(Ok(Err(e))) => Err(e),
        Some(Err(_)) => Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "socks5 handshake timeout",
        )),
    }
}

pub(crate) async fn handle(
    mut client: TcpStream,
    dial: DialFn,
    cancel: CancellationToken,
) -> io::Result<()> {
    client.set_nodelay(true).ok();
    let deadline = tokio::time::Instant::now() + HANDSHAKE_TIMEOUT;
    let mut greeting = [0u8; 2];
    read_exact_timeout(&mut client, &mut greeting, &cancel, deadline).await?;
    if greeting[0] != 5 {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "not socks5"));
    }
    let mut methods = vec![0u8; greeting[1] as usize];
    read_exact_timeout(&mut client, &mut methods, &cancel, deadline).await?;
    if !methods.contains(&0) {
        if cancel_or(&cancel, client.write_all(&[5, 0xff]))
            .await
            .is_none()
        {
            return Ok(());
        }
        return Ok(());
    }
    if cancel_or(&cancel, client.write_all(&[5, 0]))
        .await
        .is_none()
    {
        return Ok(());
    }

    let mut head = [0u8; 4];
    read_exact_timeout(&mut client, &mut head, &cancel, deadline).await?;
    if head[0] != 5 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "bad socks version",
        ));
    }
    let command = head[1];
    let atyp = head[3];
    let host = match atyp {
        1 => {
            let mut raw = [0u8; 4];
            read_exact_timeout(&mut client, &mut raw, &cancel, deadline).await?;
            std::net::Ipv4Addr::from(raw).to_string()
        }
        3 => {
            let mut len = [0u8; 1];
            read_exact_timeout(&mut client, &mut len, &cancel, deadline).await?;
            let mut raw = vec![0u8; len[0] as usize];
            read_exact_timeout(&mut client, &mut raw, &cancel, deadline).await?;
            String::from_utf8(raw)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "bad hostname"))?
        }
        4 => {
            let mut raw = [0u8; 16];
            read_exact_timeout(&mut client, &mut raw, &cancel, deadline).await?;
            std::net::Ipv6Addr::from(raw).to_string()
        }
        _ => {
            if cancel_or(&cancel, client.write_all(&[5, 8, 0, 1, 0, 0, 0, 0, 0, 0]))
                .await
                .is_none()
            {
                return Ok(());
            }
            return Ok(());
        }
    };
    let mut port_raw = [0u8; 2];
    read_exact_timeout(&mut client, &mut port_raw, &cancel, deadline).await?;
    let port = u16::from_be_bytes(port_raw);

    if command != 1 {
        // BIND and UDP ASSOCIATE are not part of a TCP tunnel front.
        if cancel_or(&cancel, client.write_all(&[5, 7, 0, 1, 0, 0, 0, 0, 0, 0]))
            .await
            .is_none()
        {
            return Ok(());
        }
        return Ok(());
    }

    let mut stream = match cancel_or(&cancel, dial(host, port)).await {
        None => return Ok(()),
        Some(Ok(stream)) => stream,
        Some(Err(e)) => {
            let code = match e.kind() {
                io::ErrorKind::ConnectionRefused => 5,
                io::ErrorKind::NotFound | io::ErrorKind::AddrNotAvailable => 4,
                io::ErrorKind::TimedOut => 6,
                _ => 1,
            };
            if cancel_or(
                &cancel,
                client.write_all(&[5, code, 0, 1, 0, 0, 0, 0, 0, 0]),
            )
            .await
            .is_none()
            {
                return Ok(());
            }
            return Ok(());
        }
    };
    if cancel_or(&cancel, client.write_all(&REPLY_OK))
        .await
        .is_none()
    {
        return Ok(());
    }
    let _ = cancel_or(
        &cancel,
        tokio::io::copy_bidirectional(&mut client, &mut stream),
    )
    .await;
    Ok(())
}
