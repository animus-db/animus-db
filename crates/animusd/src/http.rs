//! Thin `TcpStream` wrapper over `animus-node`'s pure HTTP helpers (ADR 0061
//! rung C4a): [`read_http_request`] does only `stream.read()`, handing every
//! parsing decision to [`animus_node::http::parse_request_head`];
//! [`write_response`]/[`write_response_with`] do only `stream.write_all()`,
//! formatting via [`animus_node::http::format_response`]. `HttpRequest`
//! itself, `query_param`, `CORS_HEADERS`, and `eof` are re-exported from
//! there — every existing `http::*` call site this crate still uses (across
//! `dynamo.rs`/`admin.rs`) keeps compiling unchanged. `percent_decode` isn't
//! re-exported here any more — its one caller (table/index-name decoding in
//! `console.rs`'s per-table routing) moved to `animus-node` whole (ADR 0061
//! rung C4c), so nothing in this crate calls it directly today. Real tokio
//! sockets — this is `ProdEnv`-only edge code, never under `SimEnv`.
//!
//! **Generic over the stream type (ADR 0064, S-01 commit 2)**: every
//! function here is `S: AsyncRead + AsyncWrite + Unpin` rather than a
//! concrete `TcpStream`, so the exact same code serves a plain connection
//! or a [`animus_env::MaybeTlsStream`] (TLS on/off per listener, ADR 0064)
//! with zero duplication — the body never touches a `TcpStream`-specific
//! method (`peer_addr`/`set_nodelay`/etc), only `AsyncRead`/`AsyncWrite`.
//! Every existing call site keeps compiling unchanged (the concrete
//! `TcpStream` it already passes satisfies the new bound by inference).

pub(crate) use animus_node::http::{CORS_HEADERS, HttpRequest, eof, query_param};

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Read one HTTP/1.1 request from `stream`, buffering into `buf` (which may
/// already hold bytes of the next pipelined request). Returns `None` at clean
/// EOF before any bytes of a new request. All parsing (header-block framing,
/// `Content-Length` validation, header lowercasing/comma-joining) happens in
/// `animus_node::http::parse_request_head`; this function does only the
/// socket reads.
#[cfg(feature = "server")]
pub(crate) async fn read_http_request<S: AsyncRead + Unpin>(
    stream: &mut S,
    buf: &mut Vec<u8>,
) -> std::io::Result<Option<HttpRequest>> {
    read_http_request_with(
        stream,
        buf,
        KEEPALIVE_IDLE_TIMEOUT,
        HEADER_READ_TIMEOUT,
        MAX_HEAD_BYTES,
    )
    .await
}

/// D-6: the largest request line plus header block the dynamo and admin
/// listeners buffer (64 KiB: a SigV4 request carries a few KiB of headers, and
/// common HTTP servers cap this at 8 to 16 KiB). Before this the head was
/// bounded only by [`MAX_BODY`] (1 MiB), so a connection could make the node
/// buffer a megabyte of header per connection before any parsing.
#[cfg(feature = "server")]
pub(crate) const MAX_HEAD_BYTES: usize = 64 << 10;

/// D-6: the console listener's header bound, 16 KiB. The console is a browser
/// page and a small JSON API (no SigV4), so its headers are a cookie-sized
/// few hundred bytes; the body keeps the shared [`MAX_BODY`] cap because the
/// console can put an item (up to 400 KB).
#[cfg(feature = "server")]
pub(crate) const CONSOLE_MAX_HEAD_BYTES: usize = 16 << 10;

/// [`read_http_request`] with the console listener's tighter header bound
/// ([`CONSOLE_MAX_HEAD_BYTES`]).
#[cfg(feature = "server")]
pub(crate) async fn read_console_request<S: AsyncRead + Unpin>(
    stream: &mut S,
    buf: &mut Vec<u8>,
) -> std::io::Result<Option<HttpRequest>> {
    read_http_request_with(
        stream,
        buf,
        KEEPALIVE_IDLE_TIMEOUT,
        HEADER_READ_TIMEOUT,
        CONSOLE_MAX_HEAD_BYTES,
    )
    .await
}

/// ADR 0080 section 5 (4.6): once the first byte of a request has arrived, the
/// whole header block must follow within this long, or the connection is
/// closed (a slow-header client otherwise holds a connection permit forever).
#[cfg(feature = "server")]
pub(crate) const HEADER_READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// ADR 0080 section 5 (4.6): an idle keep-alive connection (no byte of a new
/// request) is closed after this long. The AWS SDK pools keep idle
/// connections for less than this, and an SDK retries a request that finds its
/// pooled connection closed.
#[cfg(feature = "server")]
pub(crate) const KEEPALIVE_IDLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(120);

/// [`read_http_request`] with explicit timeouts (the test seam). An idle
/// timeout before any byte of a new request is a clean close (`Ok(None)`); a
/// header block that does not complete within `header` is a `TimedOut` error.
#[cfg(feature = "server")]
pub(crate) async fn read_http_request_with<S: AsyncRead + Unpin>(
    stream: &mut S,
    buf: &mut Vec<u8>,
    idle: std::time::Duration,
    header: std::time::Duration,
    max_head: usize,
) -> std::io::Result<Option<HttpRequest>> {
    let mut header_deadline: Option<tokio::time::Instant> = if buf.is_empty() {
        None
    } else {
        Some(tokio::time::Instant::now() + header)
    };
    // Read until we have the full header block (terminated by CRLFCRLF).
    let header_end = loop {
        if let Some(pos) = animus_node::http::find_subslice(buf, b"\r\n\r\n") {
            break pos + 4;
        }
        let mut chunk = [0u8; 4096];
        let n = match header_deadline {
            None => match tokio::time::timeout(idle, stream.read(&mut chunk)).await {
                Ok(r) => r?,
                Err(_) => return Ok(None),
            },
            Some(d) => match tokio::time::timeout_at(d, stream.read(&mut chunk)).await {
                Ok(r) => r?,
                Err(_) => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "request headers not received in time",
                    ));
                }
            },
        };
        if header_deadline.is_none() && n > 0 {
            header_deadline = Some(tokio::time::Instant::now() + header);
        }
        if n == 0 {
            return if buf.is_empty() {
                Ok(None)
            } else {
                Err(eof("connection closed mid-request"))
            };
        }
        buf.extend_from_slice(&chunk[..n]);
        // Bound the head before its terminator arrives (a header block that
        // never ends) and again once it has (one that ends past the bound).
        if buf.len() > max_head
            && animus_node::http::find_subslice(buf, b"\r\n\r\n").is_none_or(|p| p + 4 > max_head)
        {
            return Err(eof("request headers too large"));
        }
    };
    if header_end > max_head {
        return Err(eof("request headers too large"));
    }

    let header_text = String::from_utf8_lossy(&buf[..header_end]).into_owned();
    let head = animus_node::http::parse_request_head(&header_text)?;

    // Read the body (some of which may already be buffered).
    let mut body_buf = buf.split_off(header_end);
    while body_buf.len() < head.content_length {
        let mut chunk = [0u8; 4096];
        let n = stream.read(&mut chunk).await?;
        if n == 0 {
            return Err(eof("connection closed mid-body"));
        }
        body_buf.extend_from_slice(&chunk[..n]);
    }
    // Any surplus belongs to the next pipelined request.
    let leftover = body_buf.split_off(head.content_length);
    *buf = leftover;

    Ok(Some(HttpRequest {
        method: head.method,
        path: head.path,
        query: head.query,
        target: head.target,
        headers: head.headers,
        body: body_buf,
        keep_alive: head.keep_alive,
    }))
}

/// Write a minimal HTTP/1.1 response with the given `content_type` and `body`.
/// The `Connection` header echoes the client's keep-alive choice so a
/// `Connection: close` client (which then reads to EOF) is unblocked by the
/// socket closing.
pub(crate) async fn write_response<S: AsyncWrite + Unpin>(
    stream: &mut S,
    status: u16,
    content_type: &str,
    body: &str,
    keep_alive: bool,
) -> std::io::Result<()> {
    write_response_with(stream, status, content_type, body, keep_alive, "").await
}

/// Like [`write_response`], but splices `extra_headers` (a block of complete
/// CRLF-terminated header lines, e.g. [`CORS_HEADERS`]) into the response before
/// the blank line. Pass `""` for none. Formatting happens in
/// `animus_node::http::format_response`; this function does only the socket
/// write.
pub(crate) async fn write_response_with<S: AsyncWrite + Unpin>(
    stream: &mut S,
    status: u16,
    content_type: &str,
    body: &str,
    keep_alive: bool,
    extra_headers: &str,
) -> std::io::Result<()> {
    let response =
        animus_node::http::format_response(status, content_type, body, keep_alive, extra_headers);
    stream.write_all(response.as_bytes()).await?;
    stream.flush().await
}

/// Write a DynamoDB-protocol JSON response (`application/x-amz-json-1.0`).
pub(crate) async fn write_amz_json_response<S: AsyncWrite + Unpin>(
    stream: &mut S,
    status: u16,
    body: &str,
    keep_alive: bool,
) -> std::io::Result<()> {
    write_response(
        stream,
        status,
        "application/x-amz-json-1.0",
        body,
        keep_alive,
    )
    .await
}

/// Write a `text/plain` response — used by the `/metrics` route, whose body is the
/// line-oriented metrics export rather than JSON.
pub(crate) async fn write_text_response<S: AsyncWrite + Unpin>(
    stream: &mut S,
    status: u16,
    body: &str,
    keep_alive: bool,
) -> std::io::Result<()> {
    write_response(
        stream,
        status,
        "text/plain; charset=utf-8",
        body,
        keep_alive,
    )
    .await
}

#[cfg(test)]
mod timeout_tests {
    use std::time::Duration;

    use tokio::io::AsyncWriteExt;

    use super::*;

    /// ADR 0080 section 5 (4.6): an idle keep-alive connection is closed
    /// cleanly, a stalled header block errors, a prompt request still parses.
    #[tokio::test]
    async fn idle_closes_cleanly_slow_headers_time_out_and_a_prompt_request_parses() {
        let (mut client, mut server) = tokio::io::duplex(4096);
        let mut buf = Vec::new();
        let idle = Duration::from_millis(50);
        let header = Duration::from_millis(100);

        // Nothing sent: the idle timeout is a clean close.
        let r = read_http_request_with(&mut server, &mut buf, idle, header, MAX_HEAD_BYTES).await;
        assert!(matches!(r, Ok(None)));

        // A prompt request parses.
        client
            .write_all(b"GET /metrics HTTP/1.1\r\nHost: a\r\n\r\n")
            .await
            .unwrap();
        let r = read_http_request_with(&mut server, &mut buf, idle, header, MAX_HEAD_BYTES)
            .await
            .expect("ok")
            .expect("a request");
        assert_eq!(r.path, "/metrics");

        // Headers that start and then stall hit the header timeout, not the idle
        // one (the idle one is shorter here on purpose).
        client.write_all(b"GET /metrics HTT").await.unwrap();
        let r = read_http_request_with(
            &mut server,
            &mut buf,
            Duration::from_millis(10),
            Duration::from_millis(150),
            MAX_HEAD_BYTES,
        )
        .await;
        assert!(matches!(r, Err(ref e) if e.kind() == std::io::ErrorKind::TimedOut));
    }

    /// D-6: a header block over the listener's bound is refused, whether its
    /// terminator never arrives or arrives past the bound; one at the bound
    /// parses. Uses the console's 16 KiB bound.
    #[tokio::test]
    async fn an_oversized_header_block_is_refused() {
        let idle = Duration::from_secs(5);
        let header = Duration::from_secs(5);
        let max = CONSOLE_MAX_HEAD_BYTES;

        // Never terminated: refused once the buffer passes the bound.
        let (mut client, mut server) = tokio::io::duplex(1 << 20);
        let mut buf = Vec::new();
        let mut flood = b"GET / HTTP/1.1\r\nX-Pad: ".to_vec();
        flood.resize(max + 8192, b'a');
        client.write_all(&flood).await.unwrap();
        let r = read_http_request_with(&mut server, &mut buf, idle, header, max).await;
        assert!(r.is_err(), "an unterminated oversized head must be refused");

        // Terminated, but past the bound.
        let (mut client, mut server) = tokio::io::duplex(1 << 20);
        let mut buf = Vec::new();
        let mut big = b"GET / HTTP/1.1\r\nX-Pad: ".to_vec();
        big.resize(max + 1, b'a');
        big.extend_from_slice(b"\r\n\r\n");
        client.write_all(&big).await.unwrap();
        let r = read_http_request_with(&mut server, &mut buf, idle, header, max).await;
        assert!(r.is_err(), "a head past the bound must be refused");

        // A head just under the bound parses.
        let (mut client, mut server) = tokio::io::duplex(1 << 20);
        let mut buf = Vec::new();
        let mut ok = b"GET /x HTTP/1.1\r\nX-Pad: ".to_vec();
        ok.resize(max - 8, b'a');
        ok.extend_from_slice(b"\r\n\r\n");
        assert!(ok.len() <= max);
        client.write_all(&ok).await.unwrap();
        let r = read_http_request_with(&mut server, &mut buf, idle, header, max)
            .await
            .expect("ok")
            .expect("a request");
        assert_eq!(r.path, "/x");
    }
}
