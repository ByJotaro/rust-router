use std::io;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::netstack::DialFn;

const REPLY_OK: [u8; 10] = [5, 0, 0, 1, 0, 0, 0, 0, 0, 0];

pub(crate) async fn handle(mut client: TcpStream, dial: DialFn) -> io::Result<()> {
    client.set_nodelay(true).ok();
    let mut greeting = [0u8; 2];
    client.read_exact(&mut greeting).await?;
    if greeting[0] != 5 {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "not socks5"));
    }
    let mut methods = vec![0u8; greeting[1] as usize];
    client.read_exact(&mut methods).await?;
    if !methods.contains(&0) {
        client.write_all(&[5, 0xff]).await?;
        return Ok(());
    }
    client.write_all(&[5, 0]).await?;

    let mut head = [0u8; 4];
    client.read_exact(&mut head).await?;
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
            client.read_exact(&mut raw).await?;
            std::net::Ipv4Addr::from(raw).to_string()
        }
        3 => {
            let mut len = [0u8; 1];
            client.read_exact(&mut len).await?;
            let mut raw = vec![0u8; len[0] as usize];
            client.read_exact(&mut raw).await?;
            String::from_utf8(raw)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "bad hostname"))?
        }
        4 => {
            let mut raw = [0u8; 16];
            client.read_exact(&mut raw).await?;
            std::net::Ipv6Addr::from(raw).to_string()
        }
        _ => {
            client.write_all(&[5, 8, 0, 1, 0, 0, 0, 0, 0, 0]).await?;
            return Ok(());
        }
    };
    let mut port_raw = [0u8; 2];
    client.read_exact(&mut port_raw).await?;
    let port = u16::from_be_bytes(port_raw);

    if command != 1 {
        // BIND and UDP ASSOCIATE are not part of a TCP tunnel front.
        client.write_all(&[5, 7, 0, 1, 0, 0, 0, 0, 0, 0]).await?;
        return Ok(());
    }

    let mut stream = match dial(host, port).await {
        Ok(stream) => stream,
        Err(e) => {
            let code = match e.kind() {
                io::ErrorKind::ConnectionRefused => 5,
                io::ErrorKind::NotFound | io::ErrorKind::AddrNotAvailable => 4,
                io::ErrorKind::TimedOut => 6,
                _ => 1,
            };
            client.write_all(&[5, code, 0, 1, 0, 0, 0, 0, 0, 0]).await?;
            return Ok(());
        }
    };
    client.write_all(&REPLY_OK).await?;
    let _ = tokio::io::copy_bidirectional(&mut client, &mut stream).await?;
    Ok(())
}
