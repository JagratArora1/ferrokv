//! Test support: a small RESP server that can misbehave on purpose.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::{Buf, Bytes, BytesMut};
use ferrokv_server::resp::{Frame, Limits, encode, parse};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use crate::args::Config;

/// What the server does with request number `n` (from 1, over all clients).
#[derive(Debug, Clone, Copy)]
pub(crate) enum Behaviour {
    Normal,
    /// Answers every `n`th request with an error.
    ErrorEvery(u64),
    /// Hangs up instead of answering every `n`th request.
    HangUpEvery(u64),
    /// Never answers.
    Silent,
    /// Stops serving everyone for a while at request `n`.
    StallOnce(u64, Duration),
    /// Answers everything with an integer.
    WrongType,
    /// Answers with bytes that are not RESP.
    Garbage,
}

/// A running server; it stops with the test's runtime.
#[derive(Debug)]
pub(crate) struct TestServer {
    pub(crate) addr: SocketAddr,
    shared: Arc<Shared>,
}

#[derive(Debug)]
struct Shared {
    behaviour: Behaviour,
    requests: AtomicU64,
    store: Mutex<HashMap<Vec<u8>, Bytes>>,
    /// Held while serving a request, so that a stall stops everyone.
    turn: tokio::sync::Mutex<()>,
}

impl TestServer {
    pub(crate) async fn start(behaviour: Behaviour) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let shared = Arc::new(Shared {
            behaviour,
            requests: AtomicU64::new(0),
            store: Mutex::default(),
            turn: tokio::sync::Mutex::default(),
        });
        let accepting = shared.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let shared = accepting.clone();
                tokio::spawn(async move { shared.serve(stream).await });
            }
        });
        Self { addr, shared }
    }

    pub(crate) fn requests(&self) -> u64 {
        self.shared.requests.load(Ordering::SeqCst)
    }

    pub(crate) fn stored_keys(&self) -> usize {
        self.shared.store.lock().unwrap().len()
    }
}

impl Shared {
    async fn serve(&self, mut stream: TcpStream) -> Option<()> {
        let mut input = BytesMut::new();
        let mut output = BytesMut::new();
        loop {
            while let Some((frame, used)) = parse(&input, &Limits::default()).unwrap() {
                input.advance(used);
                let n = self.requests.fetch_add(1, Ordering::SeqCst) + 1;
                let _turn = self.turn.lock().await;
                match self.behaviour {
                    Behaviour::ErrorEvery(every) if n.is_multiple_of(every) => {
                        encode(&Frame::Error("TRYAGAIN no leader".into()), &mut output);
                        continue;
                    }
                    Behaviour::HangUpEvery(every) if n.is_multiple_of(every) => return None,
                    Behaviour::Silent => continue,
                    Behaviour::StallOnce(at, pause) if n == at => {
                        tokio::time::sleep(pause).await;
                    }
                    Behaviour::WrongType => {
                        encode(&Frame::Integer(1), &mut output);
                        continue;
                    }
                    Behaviour::Garbage => {
                        output.extend_from_slice(b"HTTP/1.1 400 Bad Request\r\n");
                        continue;
                    }
                    _ => {}
                }
                encode(&self.execute(&frame), &mut output);
            }
            stream.write_all_buf(&mut output).await.ok()?;
            if stream.read_buf(&mut input).await.ok()? == 0 {
                return None;
            }
        }
    }

    fn execute(&self, frame: &Frame) -> Frame {
        let mut store = self.store.lock().unwrap();
        match frame.command_args().unwrap().as_slice() {
            [b"GET", key] => store.get(*key).cloned().map_or(Frame::Null, Frame::Bulk),
            [b"SET", key, value] => {
                store.insert(key.to_vec(), Bytes::copy_from_slice(value));
                Frame::Simple("OK".into())
            }
            other => panic!("unexpected command {other:?}"),
        }
    }
}

/// A short, light run.
pub(crate) fn config(addrs: Vec<SocketAddr>) -> Config {
    Config {
        addrs,
        connections: 4,
        pipeline: 4,
        read_ratio: 0.5,
        keys: 100,
        value_size: 32,
        warmup: Duration::from_millis(50),
        duration: Duration::from_millis(300),
        rate: None,
        seed: 1,
        timeout: Duration::from_secs(5),
        prefill: false,
    }
}
