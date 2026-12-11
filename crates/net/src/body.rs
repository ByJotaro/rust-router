//! Streaming request-head writer and response-body reader.
//!
//! No whole-body buffering: the head is small and built once; bodies are
//! consumed as frames arrive. `BodyReader` handles `Content-Length`, chunked
//! transfer coding (extensions and trailers included), and connection-close
//! bodies. SSE is just one of these framings: each `next_chunk` returns as
//! soon as bytes are available, without waiting for a terminal frame.

use std::io;
use std::pin::Pin;
use std::task::{ready, Context, Poll};

use bytes::{Bytes, BytesMut};
use tokio::io::{AsyncBufRead, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};

use crate::headers::Headers;
use crate::proxy::ResponseHead;

/// How the response body is delimited on the wire.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BodyKind {
    ContentLength(u64),
    Chunked,
    UntilEof,
}

/// Serialize a request line plus the ordered header block. The returned bytes
/// end with the blank line; the body is never included or copied.
pub fn request_head_bytes(method: &str, path: &str, headers: &Headers) -> io::Result<Vec<u8>> {
    if method.is_empty() || method.bytes().any(|b| b <= b' ' || b == 0x7f) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid HTTP method",
        ));
    }
    if path.bytes().any(|b| b == b'\r' || b == b'\n' || b == 0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "request path contains a control byte",
        ));
    }
    let mut out = Vec::with_capacity(64 + headers.len() * 48);
    out.extend_from_slice(method.as_bytes());
    out.push(b' ');
    out.extend_from_slice(path.as_bytes());
    out.extend_from_slice(b" HTTP/1.1\r\n");
    headers.write_fields(&mut out)?;
    out.extend_from_slice(b"\r\n");
    Ok(out)
}

/// Write a request head; the caller streams the body next.
pub async fn write_request_head<W>(
    writer: &mut W,
    method: &str,
    path: &str,
    headers: &Headers,
) -> io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    let head = request_head_bytes(method, path, headers)?;
    writer.write_all(&head).await
}

#[derive(Clone, Copy, Debug)]
enum State {
    Length(u64),
    ChunkSize,
    ChunkData(u64),
    ChunkCrlf,
    Trailers,
    UntilEof,
    Done,
}

/// Streaming body reader over an already-buffered response connection.
pub struct BodyReader<R> {
    inner: R,
    state: State,
    line: Vec<u8>,
    crlf: [u8; 2],
    crlf_len: usize,
}

impl<R> BodyReader<R>
where
    R: AsyncBufRead + Unpin,
{
    pub fn new(inner: R, kind: BodyKind) -> Self {
        let state = match kind {
            BodyKind::ContentLength(n) => {
                if n == 0 {
                    State::Done
                } else {
                    State::Length(n)
                }
            }
            BodyKind::Chunked => State::ChunkSize,
            BodyKind::UntilEof => State::UntilEof,
        };
        Self {
            inner,
            state,
            line: Vec::with_capacity(128),
            crlf: [0; 2],
            crlf_len: 0,
        }
    }

    /// Build from a parsed head. `Transfer-Encoding: chunked` wins over
    /// `Content-Length`, as RFC 9112 requires.
    pub fn from_head(inner: R, head: &ResponseHead) -> io::Result<Self> {
        let kind = body_kind(head)?;
        Ok(Self::new(inner, kind))
    }

    /// Read the next body bytes into the caller's buffer. Returns 0 at the
    /// framed end of the body.
    pub async fn read_chunk_into(&mut self, out: &mut BytesMut) -> io::Result<usize> {
        AsyncReadExt::read_buf(self, out).await
    }

    /// Convenience wrapper returning owned bytes. Allocates one `Bytes` per
    /// call; `read_chunk_into` reuses caller capacity.
    pub async fn next_chunk(&mut self, max: usize) -> io::Result<Option<Bytes>> {
        let mut buf = BytesMut::with_capacity(max.min(16 * 1024));
        let n = self.read_chunk_into(&mut buf).await?;
        if n == 0 {
            Ok(None)
        } else {
            Ok(Some(buf.freeze()))
        }
    }

    /// Read the whole remaining body. Test/offline helper only; the transport
    /// path must stream via `next_chunk`.
    pub async fn read_to_end(&mut self) -> io::Result<Vec<u8>> {
        let mut out = Vec::new();
        AsyncReadExt::read_to_end(self, &mut out).await?;
        Ok(out)
    }

    pub fn into_inner(self) -> R {
        self.inner
    }
}

/// Derive the framing from a response head.
pub fn body_kind(head: &ResponseHead) -> io::Result<BodyKind> {
    if head.headers.contains_token("Transfer-Encoding", "chunked") {
        return Ok(BodyKind::Chunked);
    }
    if let Some(raw) = head.headers.get("Content-Length") {
        let raw = raw.trim();
        let n = raw
            .parse::<u64>()
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "malformed Content-Length"))?;
        return Ok(BodyKind::ContentLength(n));
    }
    Ok(BodyKind::UntilEof)
}

fn parse_chunk_size(line: &[u8]) -> io::Result<u64> {
    let end = line.iter().position(|&b| b == b';').unwrap_or(line.len());
    let digits = &line[..end];
    let digits = trim_ascii(digits);
    if digits.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "empty chunk size",
        ));
    }
    let s = std::str::from_utf8(digits)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "non-ASCII chunk size"))?;
    u64::from_str_radix(s, 16)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "malformed chunk size"))
}

fn trim_ascii(mut b: &[u8]) -> &[u8] {
    while let [first, rest @ ..] = b {
        if first.is_ascii_whitespace() {
            b = rest;
        } else {
            break;
        }
    }
    while let [rest @ .., last] = b {
        if last.is_ascii_whitespace() {
            b = rest;
        } else {
            break;
        }
    }
    b
}

impl<R> BodyReader<R>
where
    R: AsyncBufRead + Unpin,
{
    /// Read a line into `line`, consuming from `inner`. Returns false on EOF
    /// before any bytes (not on a final line without a newline).
    fn poll_read_line(me: &mut Self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        me.line.clear();
        loop {
            let buf = ready!(Pin::new(&mut me.inner).poll_fill_buf(cx))?;
            if buf.is_empty() {
                return Poll::Ready(Ok(()));
            }
            if let Some(pos) = buf.iter().position(|&b| b == b'\n') {
                me.line.extend_from_slice(&buf[..pos]);
                Pin::new(&mut me.inner).consume(pos + 1);
                if me.line.last() == Some(&b'\r') {
                    me.line.pop();
                }
                return Poll::Ready(Ok(()));
            }
            me.line.extend_from_slice(buf);
            let used = buf.len();
            Pin::new(&mut me.inner).consume(used);
        }
    }
}

fn poll_read_limited<R>(
    inner: &mut R,
    cx: &mut Context<'_>,
    buf: &mut ReadBuf<'_>,
    want: usize,
) -> Poll<io::Result<usize>>
where
    R: AsyncRead + Unpin,
{
    // `ReadBuf::take` returns an uninitialized view; tokio's inner read marks
    // bytes initialized inside that view, not in the parent. Build the sub
    // view from the parent's unfilled region and copy the initialized count
    // back, so no zero-fill is paid per read and the parent's invariants hold.
    let dst = unsafe { buf.unfilled_mut() };
    let mut sub = ReadBuf::uninit(&mut dst[..want]);
    match Pin::new(inner).poll_read(cx, &mut sub) {
        Poll::Ready(Ok(())) => {
            let n = sub.filled().len();
            // Mark the bytes initialized; the caller advances its own filled
            // cursor exactly once.
            unsafe { buf.assume_init(n) };
            Poll::Ready(Ok(n))
        }
        Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
        Poll::Pending => Poll::Pending,
    }
}

impl<R> AsyncRead for BodyReader<R>
where
    R: AsyncBufRead + Unpin,
{
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let me = self.get_mut();
        loop {
            match me.state {
                State::Done => return Poll::Ready(Ok(())),
                State::Length(remaining) => {
                    if remaining == 0 {
                        me.state = State::Done;
                        return Poll::Ready(Ok(()));
                    }
                    let want = remaining.min(buf.remaining() as u64) as usize;
                    if want == 0 {
                        return Poll::Ready(Ok(()));
                    }
                    let read = match poll_read_limited(&mut me.inner, cx, buf, want) {
                        Poll::Ready(Ok(n)) => n,
                        Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                        Poll::Pending => return Poll::Pending,
                    };
                    if read == 0 {
                        me.state = State::Done;
                        return Poll::Ready(Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "body ended before Content-Length",
                        )));
                    }
                    buf.advance(read);
                    let left = remaining - read as u64;
                    me.state = if left == 0 {
                        State::Done
                    } else {
                        State::Length(left)
                    };
                    return Poll::Ready(Ok(()));
                }
                State::UntilEof => {
                    let before = buf.filled().len();
                    match Pin::new(&mut me.inner).poll_read(cx, buf) {
                        Poll::Ready(Ok(())) => {
                            if buf.filled().len() == before {
                                me.state = State::Done;
                            }
                            return Poll::Ready(Ok(()));
                        }
                        Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                        Poll::Pending => return Poll::Pending,
                    }
                }
                State::ChunkSize => {
                    ready!(Self::poll_read_line(me, cx))?;
                    if me.line.is_empty() {
                        return Poll::Ready(Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "chunked body ended before the zero chunk",
                        )));
                    }
                    let size = parse_chunk_size(&me.line)?;
                    if size == 0 {
                        me.state = State::Trailers;
                    } else {
                        me.state = State::ChunkData(size);
                    }
                }
                State::ChunkData(remaining) => {
                    let want = remaining.min(buf.remaining() as u64) as usize;
                    if want == 0 {
                        return Poll::Ready(Ok(()));
                    }
                    let read = match poll_read_limited(&mut me.inner, cx, buf, want) {
                        Poll::Ready(Ok(n)) => n,
                        Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                        Poll::Pending => return Poll::Pending,
                    };
                    if read == 0 {
                        return Poll::Ready(Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "chunked body ended inside a chunk",
                        )));
                    }
                    buf.advance(read);
                    let left = remaining - read as u64;
                    me.state = if left == 0 {
                        State::ChunkCrlf
                    } else {
                        State::ChunkData(left)
                    };
                    return Poll::Ready(Ok(()));
                }
                State::ChunkCrlf => {
                    while me.crlf_len < 2 {
                        let buf = ready!(Pin::new(&mut me.inner).poll_fill_buf(cx))?;
                        if buf.is_empty() {
                            return Poll::Ready(Err(io::Error::new(
                                io::ErrorKind::UnexpectedEof,
                                "chunked body ended before chunk CRLF",
                            )));
                        }
                        let take = (2 - me.crlf_len).min(buf.len());
                        me.crlf[me.crlf_len..me.crlf_len + take].copy_from_slice(&buf[..take]);
                        me.crlf_len += take;
                        Pin::new(&mut me.inner).consume(take);
                    }
                    me.crlf_len = 0;
                    if &me.crlf != b"\r\n" {
                        return Poll::Ready(Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "missing CRLF after chunk data",
                        )));
                    }
                    me.state = State::ChunkSize;
                }
                State::Trailers => {
                    ready!(Self::poll_read_line(me, cx))?;
                    if me.line.is_empty() {
                        me.state = State::Done;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncWriteExt, BufReader};

    #[test]
    fn request_head_is_exact() {
        let mut h = Headers::new();
        h.push("Host", "opencode.ai");
        h.push("Authorization", "Bearer public");
        h.push("Content-Type", "application/json");
        h.push("User-Agent", "opencode/1.19.6");
        h.push("Connection", "keep-alive");
        h.push("Accept", "*/*");
        h.push("Content-Length", "2");
        let bytes =
            request_head_bytes("POST", "/inference/openai/v1/chat/completions", &h).unwrap();
        assert_eq!(
            String::from_utf8(bytes).unwrap(),
            "POST /inference/openai/v1/chat/completions HTTP/1.1\r\nHost: opencode.ai\r\nAuthorization: Bearer public\r\nContent-Type: application/json\r\nUser-Agent: opencode/1.19.6\r\nConnection: keep-alive\r\nAccept: */*\r\nContent-Length: 2\r\n\r\n"
        );
    }

    #[tokio::test]
    async fn content_length_body_streams() {
        let raw = b"hello world";
        let head = ResponseHead {
            status: 200,
            reason: String::new(),
            headers: {
                let mut h = Headers::new();
                h.push("Content-Length", "11");
                h
            },
        };
        let mut body = BodyReader::from_head(BufReader::new(&raw[..]), &head).unwrap();
        let mut first = BytesMut::with_capacity(4);
        assert_eq!(body.read_chunk_into(&mut first).await.unwrap(), 4);
        assert_eq!(&first[..], b"hell");
        let rest = body.read_to_end().await.unwrap();
        assert_eq!(&rest, b"o world");
    }

    #[tokio::test]
    async fn chunked_body_parses_extensions_and_trailers() {
        let raw: &[u8] = b"5;foo=bar\r\nhello\r\n6\r\n world\r\n0\r\nX-Trailer: yes\r\n\r\n";
        let head = ResponseHead {
            status: 200,
            reason: String::new(),
            headers: {
                let mut h = Headers::new();
                h.push("Transfer-Encoding", "chunked");
                h
            },
        };
        let mut body = BodyReader::from_head(BufReader::new(raw), &head).unwrap();
        let mut got = Vec::new();
        while let Some(chunk) = body.next_chunk(64).await.unwrap() {
            got.extend_from_slice(&chunk);
        }
        assert_eq!(&got, b"hello world");
    }

    #[tokio::test]
    async fn chunked_parser_accepts_split_frames() {
        // Every byte arrives separately: the state machine must not assume a
        // chunk header, data and CRLF share a read.
        let raw = b"3\r\nabc\r\n2\r\nde\r\n0\r\n\r\n";
        let (mut tx, rx) = tokio::io::duplex(64);
        let writer = tokio::spawn(async move {
            for b in raw.iter() {
                tx.write_all(std::slice::from_ref(b)).await.unwrap();
                tx.flush().await.unwrap();
            }
        });
        let head = ResponseHead {
            status: 200,
            reason: String::new(),
            headers: {
                let mut h = Headers::new();
                h.push("Transfer-Encoding", "chunked");
                h
            },
        };
        let mut body = BodyReader::from_head(BufReader::new(rx), &head).unwrap();
        let mut got = Vec::new();
        while let Some(chunk) = body.next_chunk(8).await.unwrap() {
            got.extend_from_slice(&chunk);
        }
        assert_eq!(&got, b"abcde");
        writer.await.unwrap();
    }

    #[tokio::test]
    async fn sse_chunk_is_returned_before_the_stream_closes() {
        let (mut tx, rx) = tokio::io::duplex(64);
        tx.write_all(b"b\r\ndata: one\n\n\r\n").await.unwrap();
        tx.flush().await.unwrap();
        let head = ResponseHead {
            status: 200,
            reason: String::new(),
            headers: {
                let mut h = Headers::new();
                h.push("Transfer-Encoding", "chunked");
                h.push("Content-Type", "text/event-stream");
                h
            },
        };
        let mut body = BodyReader::from_head(BufReader::new(rx), &head).unwrap();
        // The writer is still open; a buffering reader would hang here.
        let chunk = tokio::time::timeout(std::time::Duration::from_secs(2), body.next_chunk(64))
            .await
            .expect("SSE chunk was not delivered while the stream stayed open")
            .unwrap()
            .unwrap();
        assert_eq!(&chunk[..], b"data: one\n\n");
    }

    #[tokio::test]
    async fn truncated_content_length_is_an_error() {
        let raw = b"abc";
        let head = ResponseHead {
            status: 200,
            reason: String::new(),
            headers: {
                let mut h = Headers::new();
                h.push("Content-Length", "10");
                h
            },
        };
        let mut body = BodyReader::from_head(BufReader::new(&raw[..]), &head).unwrap();
        let err = body.read_to_end().await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
    }
}
