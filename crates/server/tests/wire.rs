//! Tests at the byte level: protocol errors, inline commands, RESP3 encoding,
//! limits and shutdown.

// clippy.toml allows unwrap only inside #[test] functions, not their helpers.
#![allow(clippy::unwrap_used)]

mod common;

use std::time::Duration;

use common::TestServer;
use ferrokv_server::config::Config;
use ferrokv_server::server::ConnectionLimits;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

const PATIENCE: Duration = Duration::from_secs(10);

async fn connect(server: &TestServer) -> TcpStream {
    TcpStream::connect(server.addr).await.unwrap()
}

/// Sends `input` and expects exactly `reply` back.
async fn exchange(stream: &mut TcpStream, input: &[u8], reply: &[u8]) {
    stream.write_all(input).await.unwrap();
    let mut got = vec![0; reply.len()];
    timeout(PATIENCE, stream.read_exact(&mut got))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        got.escape_ascii().to_string(),
        reply.escape_ascii().to_string()
    );
}

/// Reads until the server closes the connection.
async fn read_to_close(stream: &mut TcpStream) -> String {
    let mut got = Vec::new();
    timeout(PATIENCE, stream.read_to_end(&mut got))
        .await
        .unwrap()
        .unwrap();
    String::from_utf8(got).unwrap()
}

#[tokio::test]
async fn a_protocol_error_is_reported_after_earlier_replies_and_closes() {
    let server = TestServer::start().await;
    let mut stream = connect(&server).await;
    // Bytes after the error are never executed.
    let input = b"SET k 1\r\nGET k\r\n*1\r\n:5\r\nPING\r\n";
    stream.write_all(input).await.unwrap();
    assert_eq!(
        read_to_close(&mut stream).await,
        "+OK\r\n$1\r\n1\r\n-ERR Protocol error: expected '$', got ':'\r\n"
    );
    server.stop().await;
}

#[tokio::test]
async fn inline_commands_and_split_requests() {
    let server = TestServer::start().await;
    let mut stream = connect(&server).await;
    exchange(&mut stream, b"\r\nset k \"a b\"\r\n", b"+OK\r\n").await;
    for piece in [&b"*2\r"[..], b"\n$3\r\nGE", b"T\r\n$1\r\nk"] {
        stream.write_all(piece).await.unwrap();
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    exchange(&mut stream, b"\r\n", b"$3\r\na b\r\n").await;
    server.stop().await;
}

#[tokio::test]
async fn hello_switches_the_encoding_within_a_pipeline() {
    let server = TestServer::start().await;
    let mut stream = connect(&server).await;
    exchange(
        &mut stream,
        b"GET k\r\nHELLO 3\r\n",
        b"$-1\r\n%7\r\n$6\r\nserver\r\n",
    )
    .await;
    let mut rest = vec![0; 4096];
    let mut seen = Vec::new();
    while !seen.ends_with(b"$7\r\nmodules\r\n*0\r\n") {
        let n = timeout(PATIENCE, stream.read(&mut rest))
            .await
            .unwrap()
            .unwrap();
        assert!(n > 0);
        seen.extend_from_slice(&rest[..n]);
    }
    exchange(&mut stream, b"GET k\r\nMGET k\r\n", b"_\r\n*1\r\n_\r\n").await;
    exchange(
        &mut stream,
        b"HELLO 4\r\n",
        b"-NOPROTO unsupported protocol version\r\n",
    )
    .await;
    // A failed HELLO changes nothing.
    exchange(&mut stream, b"GET k\r\n", b"_\r\n").await;
    exchange(&mut stream, b"HELLO 2 AUTH other pw\r\n", b"-WRONGPASS ").await;
    server.stop().await;
}

#[tokio::test]
async fn quit_replies_and_ignores_the_rest() {
    let server = TestServer::start().await;
    let mut stream = connect(&server).await;
    stream.write_all(b"PING\r\nQUIT\r\nPING\r\n").await.unwrap();
    assert_eq!(read_to_close(&mut stream).await, "+PONG\r\n+OK\r\n");
    server.stop().await;
}

#[tokio::test]
async fn http_requests_are_cut_off() {
    let server = TestServer::start().await;
    let mut stream = connect(&server).await;
    let request = b"POST / HTTP/1.1\r\nHost: localhost\r\n\r\nSET k pwned\r\n";
    stream.write_all(request).await.unwrap();
    assert_eq!(read_to_close(&mut stream).await, "");
    exchange(&mut connect(&server).await, b"GET k\r\n", b"$-1\r\n").await;
    server.stop().await;
}

#[tokio::test]
async fn clients_over_the_limit_are_refused() {
    let config = Config {
        max_clients: 1,
        ..Config::default()
    };
    let server = TestServer::start_with(config, ConnectionLimits::default()).await;
    let mut first = connect(&server).await;
    exchange(&mut first, b"PING\r\n", b"+PONG\r\n").await;
    let mut second = connect(&server).await;
    assert_eq!(
        read_to_close(&mut second).await,
        "-ERR max number of clients reached\r\n"
    );
    // The place becomes free again once the first client leaves.
    drop(first);
    let retry = async {
        loop {
            let mut stream = connect(&server).await;
            let _ = stream.write_all(b"PING\r\n").await;
            let mut reply = [0; 7];
            if stream.read_exact(&mut reply).await.is_ok() && &reply == b"+PONG\r\n" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    timeout(PATIENCE, retry).await.unwrap();
    server.stop().await;
}

#[tokio::test]
async fn oversized_replies_are_replaced_by_an_error() {
    let limits = ConnectionLimits {
        max_reply_bytes: 1000,
        ..ConnectionLimits::default()
    };
    let server = TestServer::start_with(Config::default(), limits).await;
    let mut stream = connect(&server).await;
    let set = format!("SET k {}\r\n", "x".repeat(600));
    exchange(&mut stream, set.as_bytes(), b"+OK\r\n").await;
    let error = b"-ERR reply exceeds the maximum reply size\r\n$600\r\n";
    exchange(&mut stream, b"MGET k k\r\nGET k\r\n", error).await;
    server.stop().await;
}

#[tokio::test]
async fn a_client_that_does_not_read_is_dropped() {
    let limits = ConnectionLimits {
        write_timeout: Duration::from_millis(100),
        ..ConnectionLimits::default()
    };
    let server = TestServer::start_with(Config::default(), limits).await;
    let mut slow = connect(&server).await;
    let set = format!("SET k {}\r\n", "x".repeat(60_000));
    exchange(&mut slow, set.as_bytes(), b"+OK\r\n").await;
    // Ask for far more than the socket buffers hold, and read none of it.
    let flood = async {
        while slow.write_all(&b"GET k\r\n".repeat(1000)).await.is_ok() {
            tokio::task::yield_now().await;
        }
    };
    timeout(PATIENCE, flood).await.expect("still connected");
    exchange(&mut connect(&server).await, b"PING\r\n", b"+PONG\r\n").await;
    server.stop().await;
}

#[tokio::test]
async fn a_large_value_round_trips() {
    let server = TestServer::start().await;
    let mut stream = connect(&server).await;
    let value = vec![b'x'; 8 * 1024 * 1024];
    let mut set = format!("*3\r\n$3\r\nSET\r\n$1\r\nk\r\n${}\r\n", value.len()).into_bytes();
    set.extend_from_slice(&value);
    set.extend_from_slice(b"\r\n");
    exchange(&mut stream, &set, b"+OK\r\n").await;
    let mut reply = format!("${}\r\n", value.len()).into_bytes();
    reply.extend_from_slice(&value);
    reply.extend_from_slice(b"\r\n");
    stream.write_all(b"GET k\r\n").await.unwrap();
    let mut got = vec![0; reply.len()];
    timeout(PATIENCE, stream.read_exact(&mut got))
        .await
        .unwrap()
        .unwrap();
    assert!(got == reply);
    server.stop().await;
}

#[tokio::test]
async fn shutdown_closes_idle_clients_and_the_port() {
    let server = TestServer::start().await;
    let addr = server.addr;
    let mut idle = connect(&server).await;
    exchange(&mut idle, b"PING\r\n", b"+PONG\r\n").await;
    // Half a request must not hold up the shutdown either.
    let mut partial = connect(&server).await;
    exchange(&mut partial, b"PING\r\n*2\r\n$3\r\n", b"+PONG\r\n").await;
    timeout(Duration::from_secs(3), server.stop())
        .await
        .unwrap();
    assert_eq!(read_to_close(&mut idle).await, "");
    assert!(TcpStream::connect(addr).await.is_err());
}
