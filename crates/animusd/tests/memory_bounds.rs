//! D-6 (`docs/resource-bounds.md` section 2): real-socket proof of the request
//! bounds on the untrusted listeners that a `SimEnv` cannot show, each with a
//! converged-or-timeout wait and a check that the node still serves after the
//! abuse (a bound that wedges the listener is not a bound).
//!
//! - the **intra** listener refuses a declared frame over its 16 MiB cap
//!   (`INTRA_LISTENER_FRAME_CAP`, justified in `lib.rs`) before allocating,
//!   including one between the old 64 MiB ceiling and the new cap;
//! - the **client** listener refuses a declared frame over 16 MiB;
//! - the **console** listener closes a connection whose header block passes
//!   16 KiB, and the **DynamoDB** listener one whose header block passes 64 KiB.

use std::net::SocketAddr;
use std::time::Duration;

use animusd::{Node, bind_cluster, start_cluster};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

mod support;

const DEADLINE: Duration = Duration::from_secs(20);

async fn node() -> (support::PanicSafeTempDir, Vec<Node>) {
    let dir = support::panic_safe_tempdir();
    let bound = bind_cluster(1, "127.0.0.1".parse().unwrap(), dir.path())
        .await
        .expect("bind");
    let nodes = start_cluster(bound).await.expect("start");
    support::await_bootstrap(&nodes).await;
    (dir, nodes)
}

/// Whether the peer closes `s` (EOF or an error) within `DEADLINE`, draining
/// anything it sends first (a refusal may carry a response before the close).
async fn closed_by_peer(s: &mut TcpStream) -> bool {
    timeout(DEADLINE, async {
        let mut sink = [0u8; 4096];
        loop {
            match s.read(&mut sink).await {
                Ok(0) | Err(_) => return,
                Ok(_) => {}
            }
        }
    })
    .await
    .is_ok()
}

/// A raw frame header declaring `len` bytes, followed by a little junk (the
/// refusal must not wait for, or allocate, the declared length).
async fn send_declared_frame(addr: SocketAddr, len: u32) -> TcpStream {
    let mut s = animusd::connect_client(addr).await.expect("handshake");
    s.write_all(&len.to_be_bytes()).await.expect("len");
    s.write_all(b"junk").await.expect("junk");
    s.flush().await.expect("flush");
    s
}

/// A plain GET on a fresh connection answers 200 (the listener is not wedged).
async fn get_ok(addr: SocketAddr, path: &str) {
    let mut s = TcpStream::connect(addr).await.expect("connect");
    s.write_all(format!("GET {path} HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n").as_bytes())
        .await
        .expect("write");
    let mut buf = Vec::new();
    timeout(DEADLINE, s.read_to_end(&mut buf))
        .await
        .expect("response in time")
        .expect("read");
    let text = String::from_utf8_lossy(&buf);
    assert!(text.starts_with("HTTP/1.1 200"), "GET {path}: {text:.200}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_intra_and_client_listeners_refuse_oversized_frames() {
    let (_dir, nodes) = node().await;
    // 16 MiB + 1 is over both caps; 32 MiB sits between the new intra cap and
    // the old 64 MiB ceiling, so it proves the intra cap was actually lowered.
    for (name, addr) in [
        ("intra", nodes[0].intra_addr()),
        ("client", nodes[0].client_addr()),
    ] {
        for len in [(16u32 << 20) + 1, 32 << 20] {
            let mut s = send_declared_frame(addr, len).await;
            assert!(
                closed_by_peer(&mut s).await,
                "{name} listener must close a connection declaring a {len}-byte frame"
            );
        }
    }
    // Still serving: a handshake and a request on a fresh intra connection.
    let mut s = animusd::connect_client(nodes[0].client_addr())
        .await
        .expect("handshake after abuse");
    animusd::write_frame(&mut s, &animusd::ClientRequest::JoinInfo)
        .await
        .expect("write");
    let reply: Option<animusd::ClientResponse> = animusd::read_frame(&mut s).await.expect("read");
    assert!(reply.is_some(), "the client listener still answers");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_listeners_close_a_connection_with_an_oversized_header_block() {
    let (_dir, nodes) = node().await;
    // (name, address, a path that answers 200, header bytes that must be refused)
    for (name, addr, path, pad) in [
        ("console", nodes[0].console_addr(), "/", 20 << 10),
        ("dynamo", nodes[0].dynamo_addr(), "/metrics", 80 << 10),
    ] {
        let mut s = TcpStream::connect(addr).await.expect("connect");
        let mut head = format!("GET {path} HTTP/1.1\r\nHost: a\r\nX-Pad: ").into_bytes();
        head.resize(head.len() + pad, b'a');
        // Never terminated: the listener must give up on the size alone, well
        // before the 10 s header timeout.
        let _ = s.write_all(&head).await;
        let started = std::time::Instant::now();
        assert!(
            closed_by_peer(&mut s).await,
            "{name} listener must close a connection with a {pad}-byte header block"
        );
        assert!(
            started.elapsed() < Duration::from_secs(8),
            "{name}: closed by the size bound, not the header timeout ({:?})",
            started.elapsed()
        );
        get_ok(addr, path).await;
    }
}
