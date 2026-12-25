//! The dashboard over real HTTP, with a fake cluster behind it.

#![allow(
    clippy::unwrap_used,
    reason = "test helpers may panic; clippy.toml only exempts #[test] functions"
)]

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ferrokv_dashboard::server::{SNAPSHOT_INTERVAL, bind, serve};
use ferrokv_dashboard::{Control, ControlError, NodeSnapshot, PartitionRequest, Snapshot};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::time::{Instant, timeout};

const LIMIT: Duration = Duration::from_secs(5);
const HEADER: &str = "x-ferrokv-dashboard: 1\r\n";

/// Three nodes that only remember what was asked of them.
#[derive(Default)]
struct Fake {
    actions: Mutex<Vec<String>>,
}

impl Fake {
    fn note(&self, action: String) {
        self.actions.lock().unwrap().push(action);
    }

    fn actions(&self) -> Vec<String> {
        self.actions.lock().unwrap().clone()
    }
}

impl Control for Fake {
    async fn snapshot(&self) -> Snapshot {
        let killed = self.actions().contains(&"kill 1".to_owned());
        let node = |id| NodeSnapshot {
            id,
            up: id != 1 || !killed,
            role: Some("follower".into()),
            term: Some(3),
            ..NodeSnapshot::default()
        };
        Snapshot {
            nodes: vec![node(1), node(2), node(3)],
            cuts: vec![],
        }
    }

    fn kill(&self, id: u64) -> Result<(), ControlError> {
        if id > 3 {
            return Err(ControlError::NoSuchNode(id));
        }
        self.note(format!("kill {id}"));
        Ok(())
    }

    fn restart(&self, id: u64) -> Result<(), ControlError> {
        Err(ControlError::Conflict(format!("node {id} is running")))
    }

    fn partition(&self, request: &PartitionRequest) -> Result<(), ControlError> {
        self.note(format!("{request:?}"));
        Ok(())
    }

    fn heal(&self) {
        self.note("heal".into());
    }
}

async fn start() -> (SocketAddr, Arc<Fake>) {
    let fake = Arc::new(Fake::default());
    let listener = bind("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(serve(listener, Arc::clone(&fake)));
    (addr, fake)
}

/// Sends raw bytes and returns the whole response.
async fn raw(addr: SocketAddr, request: String) -> String {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    timeout(LIMIT, stream.read_to_string(&mut response))
        .await
        .unwrap()
        .unwrap();
    response
}

async fn get(addr: SocketAddr, path: &str) -> String {
    let request = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    raw(addr, request).await
}

/// Posts with a correct Host header plus `headers`, and returns the status.
async fn post(addr: SocketAddr, path: &str, headers: &str, body: &str) -> u16 {
    let request = format!(
        "POST {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n{headers}\
         Content-Length: {}\r\n\r\n{body}",
        body.len()
    );
    status(&raw(addr, request).await)
}

fn status(response: &str) -> u16 {
    response.split(' ').nth(1).unwrap().parse().unwrap()
}

#[tokio::test]
async fn serves_the_page_with_a_strict_policy() {
    let (addr, _) = start().await;
    for (path, kind, text) in [
        ("/", "text/html", "<title>ferrokv cluster</title>"),
        ("/app.js", "text/javascript", "EventSource"),
        ("/style.css", "text/css", "--leader"),
    ] {
        let response = get(addr, path).await;
        assert_eq!(status(&response), 200, "{path}");
        assert!(response.contains(text) && response.contains(kind), "{path}");
        assert!(response.contains("script-src 'self';"), "{path}");
        assert!(response.contains("frame-ancestors 'none'"), "{path}");
        assert!(!response.contains("unsafe"), "{path}");
    }
}

#[tokio::test]
async fn control_requests_need_the_header() {
    let (addr, fake) = start().await;
    let json = "Content-Type: application/json\r\n";
    for (path, body) in [
        ("/nodes/1/kill", ""),
        ("/nodes/1/restart", ""),
        ("/partition", r#"{"isolate":1}"#),
        ("/heal", ""),
    ] {
        assert_eq!(post(addr, path, json, body).await, 403, "{path}");
    }
    assert!(fake.actions().is_empty());
}

#[tokio::test]
async fn control_requests_with_the_header_reach_the_cluster() {
    let (addr, fake) = start().await;
    let json = format!("{HEADER}Content-Type: application/json\r\n");
    let own_origin = format!("{HEADER}Origin: http://{addr}\r\n");
    assert_eq!(post(addr, "/nodes/2/kill", &own_origin, "").await, 204);
    let one_way = r#"{"one_way":{"from":1,"to":2}}"#;
    let groups = r#"{"groups":[[1,2],[3]]}"#;
    for body in [r#"{"isolate":3}"#, one_way, groups] {
        assert_eq!(post(addr, "/partition", &json, body).await, 204, "{body}");
    }
    assert_eq!(post(addr, "/heal", HEADER, "").await, 204);
    assert_eq!(
        fake.actions(),
        [
            "kill 2",
            "Isolate(3)",
            "OneWay { from: 1, to: 2 }",
            "Groups([[1, 2], [3]])",
            "heal"
        ]
    );
}

#[tokio::test]
async fn bad_control_requests_get_a_fitting_status() {
    let (addr, fake) = start().await;
    let json = format!("{HEADER}Content-Type: application/json\r\n");
    assert_eq!(post(addr, "/nodes/9/kill", HEADER, "").await, 404);
    assert_eq!(post(addr, "/nodes/x/kill", HEADER, "").await, 400);
    assert_eq!(post(addr, "/nodes/1/restart", HEADER, "").await, 409);
    assert_eq!(post(addr, "/partition", &json, r#"{"drop":1}"#).await, 422);
    let huge = format!(r#"{{"groups":[[{}1]]}}"#, "1,".repeat(4000));
    assert_eq!(post(addr, "/partition", &json, &huge).await, 413);
    let killing_by_get = get(addr, "/nodes/1/kill").await;
    assert_ne!(status(&killing_by_get), 200);
    assert!(fake.actions().is_empty());
}

#[tokio::test]
async fn other_host_names_are_refused_everywhere() {
    let (addr, fake) = start().await;
    let port = addr.port();
    let hosts = [
        format!("Host: evil.example:{port}\r\n"),
        "Host: localhost\r\n".to_owned(),
        format!("Host: {addr}\r\nHost: evil.example\r\n"),
        String::new(),
    ];
    for host in hosts {
        for line in ["GET / ", "GET /events ", "POST /nodes/1/kill "] {
            let request = format!(
                "{line}HTTP/1.1\r\n{host}{HEADER}Connection: close\r\nContent-Length: 0\r\n\r\n"
            );
            let status = status(&raw(addr, request).await);
            assert!(status == 403 || status == 400, "{line}{host}: {status}");
        }
    }
    assert!(fake.actions().is_empty());
    let local = format!("GET / HTTP/1.1\r\nHost: localhost:{port}\r\nConnection: close\r\n\r\n");
    assert_eq!(status(&raw(addr, local).await), 200);
}

#[tokio::test]
async fn other_origins_are_refused_even_with_the_header() {
    let (addr, fake) = start().await;
    for origin in ["http://evil.example", "null", "https://127.0.0.1"] {
        let headers = format!("{HEADER}Origin: {origin}\r\n");
        assert_eq!(post(addr, "/heal", &headers, "").await, 403, "{origin}");
    }
    let preflight = format!(
        "OPTIONS /heal HTTP/1.1\r\nHost: {addr}\r\nOrigin: http://evil.example\r\n\
         Access-Control-Request-Method: POST\r\nConnection: close\r\n\r\n"
    );
    let response = raw(addr, preflight).await.to_lowercase();
    assert!(!response.contains("access-control-allow"), "{response}");
    assert!(fake.actions().is_empty());
}

#[tokio::test]
async fn events_stream_snapshots_that_follow_the_cluster() {
    let (addr, _) = start().await;
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let request = format!("GET /events HTTP/1.1\r\nHost: {addr}\r\n\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut lines = BufReader::new(stream).lines();
    let mut next = async || loop {
        let line = timeout(LIMIT, lines.next_line()).await.unwrap().unwrap();
        if let Some(json) = line.unwrap().strip_prefix("data: ") {
            return serde_json::from_str::<serde_json::Value>(json).unwrap();
        }
    };
    let first = next().await;
    assert_eq!(first["nodes"].as_array().unwrap().len(), 3);
    assert_eq!(first["nodes"][0]["up"], true);
    assert_eq!(first["nodes"][0]["term"], 3);

    assert_eq!(post(addr, "/nodes/1/kill", HEADER, "").await, 204);
    let killed = Instant::now();
    while next().await["nodes"][0]["up"] == true {}
    assert!(killed.elapsed() < 4 * SNAPSHOT_INTERVAL);
}

#[tokio::test]
async fn refuses_to_listen_beyond_loopback() {
    for addr in ["0.0.0.0:0", "[::]:0", "192.0.2.1:0"] {
        assert!(bind(addr.parse().unwrap()).await.is_err(), "{addr}");
    }
}
