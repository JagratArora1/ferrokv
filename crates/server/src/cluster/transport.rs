//! TCP connections between nodes.
//!
//! Every node dials every other node and sends on the connections it dialed;
//! an accepted connection is only read. All traffic from node i to node j thus
//! travels on one connection, in order.
//!
//! Frames may be lost: they are dropped while a peer is unreachable or its
//! queue is full. Raft tolerates that, and forwarded requests time out.
//! Nothing is ever sent twice.

use std::collections::BTreeMap;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::Sender;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard};
use std::time::Duration;

use bytes::Bytes;
use ferrokv_raft::{Membership, NodeId};
use futures_util::{SinkExt, StreamExt};
use tokio::io::AsyncReadExt;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::Handle;
use tokio::sync::mpsc;
use tokio::task::{AbortHandle, JoinSet};
use tokio::time::{Instant, sleep, timeout};
use tokio_util::codec::{FramedRead, FramedWrite, LengthDelimitedCodec};

use super::budget::{Budget, Permit};
use super::driver::Event;
use crate::backend::BackendError;
use crate::peer::{self, DEFAULT_MAX_PAYLOAD, Hello, PROTOCOL_VERSION, PeerFrame, WireError};

/// Most bytes waiting to be sent to one peer.
const SEND_QUEUE: usize = 64 * 1024 * 1024;

/// Most bytes received from one connection and not processed yet.
const RECEIVE_QUEUE: usize = 32 * 1024 * 1024;

/// Largest `Hello`; larger frames are accepted only after it was checked.
const MAX_HELLO: usize = 1024;

/// Most accepted peer connections. Clusters have a handful of nodes; the rest
/// is room for reconnects.
const MAX_INBOUND: usize = 64;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(1);
const HELLO_TIMEOUT: Duration = Duration::from_secs(5);
/// A peer that accepts nothing for this long gets a new connection.
const WRITE_TIMEOUT: Duration = Duration::from_secs(5);
const MIN_BACKOFF: Duration = Duration::from_millis(20);
const MAX_BACKOFF: Duration = Duration::from_millis(500);
/// A connection must last this long to reset the backoff. Connecting alone
/// proves nothing: a proxy accepts for a node that is down, then hangs up.
const STABLE_AFTER: Duration = Duration::from_secs(1);

/// How long to keep the connection to a node that left the cluster, so that
/// it still hears about its removal.
const FAREWELL: Duration = Duration::from_secs(5);

/// What every connection needs to know about this node.
#[derive(Debug, Clone)]
pub(super) struct Identity {
    pub node_id: NodeId,
    pub cluster_id: String,
    pub client_addr: String,
}

/// The sending side of the connections to all peers.
#[derive(Debug)]
pub(super) struct Links {
    me: Identity,
    /// Addresses from `--peers`. They win over those in the membership: each
    /// node may see its peers under different addresses.
    known: BTreeMap<NodeId, String>,
    events: Sender<Event>,
    /// The driver opens connections from outside the runtime.
    runtime: Handle,
    links: RwLock<BTreeMap<NodeId, Link>>,
    /// Each peer's address for clients, learned from its `Hello`, which may
    /// arrive before this node dials the peer.
    client_addrs: Mutex<BTreeMap<NodeId, String>>,
}

/// One peer, seen from the threads that send to it.
#[derive(Debug)]
struct Link {
    addr: String,
    /// Bounded by `budget`.
    queue: mpsc::UnboundedSender<(PeerFrame, Permit)>,
    budget: Budget,
    connected: Arc<AtomicBool>,
    /// Since when this peer has not been needed.
    unused_since: Option<Instant>,
    dialer: AbortHandle,
}

impl Drop for Link {
    fn drop(&mut self) {
        self.dialer.abort();
    }
}

impl Links {
    /// Must be called within a Tokio runtime. Dials nobody yet.
    pub fn new(me: Identity, known: BTreeMap<NodeId, String>, events: Sender<Event>) -> Self {
        Self {
            me,
            known,
            events,
            runtime: Handle::current(),
            links: RwLock::default(),
            client_addrs: Mutex::default(),
        }
    }

    fn read(&self) -> RwLockReadGuard<'_, BTreeMap<NodeId, Link>> {
        self.links.read().unwrap_or_else(PoisonError::into_inner)
    }

    /// Dials new members and forgets nodes that left a while ago. Returns
    /// whether there is still somebody to forget; call it again later then.
    pub fn follow(&self, membership: &Membership) -> bool {
        let me = self.me.node_id;
        let mut wanted: BTreeMap<NodeId, &String> = (membership.voters.iter())
            .chain(&membership.learners)
            .map(|(&id, addr)| (id, self.known.get(&id).unwrap_or(addr)))
            .collect();
        if !membership.contains(me) {
            // A node that waits to be added hears from a leader before it
            // knows the membership, and must be able to answer.
            wanted.extend(self.known.iter().map(|(&id, addr)| (id, addr)));
        }
        wanted.remove(&me);

        let mut links = self.links.write().unwrap_or_else(PoisonError::into_inner);
        for (&id, &addr) in &wanted {
            match links.get_mut(&id) {
                Some(link) if link.addr == *addr => link.unused_since = None,
                _ => {
                    links.insert(id, self.dial(id, addr.clone()));
                }
            }
        }
        let now = Instant::now();
        let mut leaving = false;
        links.retain(|id, link| {
            if wanted.contains_key(id) {
                return true;
            }
            let since = *link.unused_since.get_or_insert(now);
            let keep = now.duration_since(since) < FAREWELL;
            leaving |= keep;
            keep
        });
        leaving
    }

    fn dial(&self, id: NodeId, addr: String) -> Link {
        tracing::info!(node = %self.me.node_id, peer = %id, %addr, "dialing a peer");
        let (queue, frames) = mpsc::unbounded_channel();
        let connected = Arc::new(AtomicBool::new(false));
        let dialer = Dialer {
            peer: id,
            addr: addr.clone(),
            hello: Hello {
                cluster_id: self.me.cluster_id.clone(),
                node_id: self.me.node_id.0,
                to: id.0,
                protocol_version: PROTOCOL_VERSION,
                client_addr: self.me.client_addr.clone(),
            },
            frames,
            connected: Arc::clone(&connected),
            events: self.events.clone(),
        };
        Link {
            addr,
            queue,
            budget: Budget::new(SEND_QUEUE),
            connected,
            unused_since: None,
            dialer: self.runtime.spawn(dialer.run()).abort_handle(),
        }
    }

    /// Hangs up on every peer.
    pub fn close(&self) {
        self.links
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
    }

    /// Queues a frame. Gives it back if the peer is not connected or its queue
    /// is full; it was certainly not sent then.
    #[expect(clippy::result_large_err, reason = "the caller needs the frame back")]
    pub fn send(&self, to: NodeId, frame: PeerFrame) -> Result<(), PeerFrame> {
        let links = self.read();
        let Some(link) = links.get(&to) else {
            return Err(frame);
        };
        if !link.connected.load(Ordering::Acquire) {
            return Err(frame);
        }
        let Some(permit) = link.budget.try_take(frame.payload_len(), 1) else {
            tracing::debug!(peer = %to, "send queue full, dropping a frame");
            return Err(frame);
        };
        link.queue
            .send((frame, permit))
            .map_err(|unsent| unsent.0.0)
    }

    /// Where clients can reach `node`, if it ever connected to this one.
    pub fn client_addr(&self, node: NodeId) -> Option<String> {
        self.client_addrs().get(&node).cloned()
    }

    fn client_addrs(&self) -> MutexGuard<'_, BTreeMap<NodeId, String>> {
        self.client_addrs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn set_client_addr(&self, node: NodeId, addr: String) {
        let mut addrs = self.client_addrs();
        // Ids come from the network, so do not remember endlessly many.
        if addrs.len() < MAX_INBOUND || addrs.contains_key(&node) {
            addrs.insert(node, addr);
        }
    }

    /// How many peers this node is connected to.
    pub fn connected(&self) -> usize {
        self.read()
            .values()
            .filter(|link| link.connected.load(Ordering::Relaxed))
            .count()
    }
}

fn codec(max: usize) -> LengthDelimitedCodec {
    LengthDelimitedCodec::builder()
        .max_frame_length(max)
        .new_codec()
}

/// Keeps one outgoing connection alive and sends the queued frames on it.
struct Dialer {
    peer: NodeId,
    addr: String,
    hello: Hello,
    frames: mpsc::UnboundedReceiver<(PeerFrame, Permit)>,
    connected: Arc<AtomicBool>,
    events: Sender<Event>,
}

impl Dialer {
    async fn run(mut self) {
        let mut backoff = MIN_BACKOFF;
        loop {
            let connection = timeout(CONNECT_TIMEOUT, TcpStream::connect(&self.addr)).await;
            if let Ok(Ok(stream)) = connection {
                tracing::debug!(peer = %self.peer, addr = %self.addr, "connected to peer");
                let connected_at = Instant::now();
                let error = self.serve(stream).await;
                self.connected.store(false, Ordering::Release);
                tracing::debug!(peer = %self.peer, %error, "lost the connection to a peer");
                if self.events.send(Event::PeerDown(self.peer)).is_err() {
                    return;
                }
                if connected_at.elapsed() > STABLE_AFTER {
                    backoff = MIN_BACKOFF;
                }
            }
            sleep(backoff).await;
            backoff = (backoff * 2).min(MAX_BACKOFF);
        }
    }

    /// Sends frames until the connection fails; returns why it did.
    async fn serve(&mut self, stream: TcpStream) -> io::Error {
        if let Err(error) = stream.set_nodelay(true) {
            return error;
        }
        let (mut read, write) = stream.into_split();
        let mut sink = FramedWrite::new(write, codec(DEFAULT_MAX_PAYLOAD));
        match peer::encode(&self.hello, MAX_HELLO) {
            Ok(hello) => {
                if let Err(error) = send(&mut sink, hello.into(), true).await {
                    return error;
                }
            }
            Err(error) => return io::Error::other(error),
        }
        // Whatever was queued before this connection is stale.
        while self.frames.try_recv().is_ok() {}
        self.connected.store(true, Ordering::Release);

        let mut ignored = [0; 1];
        loop {
            let (frame, permit) = tokio::select! {
                frame = self.frames.recv() => match frame {
                    Some(frame) => frame,
                    None => return io::ErrorKind::ConnectionAborted.into(),
                },
                // The peer never sends here, so this only ends when it closes.
                closed = read.read(&mut ignored) => {
                    return closed.err().unwrap_or(io::ErrorKind::UnexpectedEof.into());
                }
            };
            let bytes = match peer::encode(&frame, DEFAULT_MAX_PAYLOAD) {
                Ok(bytes) => bytes,
                Err(error) => {
                    // The limits on requests and replies rule this out.
                    tracing::error!(peer = %self.peer, %error, "dropping a frame");
                    continue;
                }
            };
            drop(frame);
            let flush = self.frames.is_empty();
            if let Err(error) = send(&mut sink, bytes.into(), flush).await {
                return error;
            }
            drop(permit);
        }
    }
}

type Sink = FramedWrite<OwnedWriteHalf, LengthDelimitedCodec>;

async fn send(sink: &mut Sink, bytes: Bytes, flush: bool) -> io::Result<()> {
    let write = async {
        sink.feed(bytes).await?;
        if flush {
            SinkExt::<Bytes>::flush(sink).await
        } else {
            Ok(())
        }
    };
    timeout(WRITE_TIMEOUT, write)
        .await
        .unwrap_or_else(|_| Err(io::ErrorKind::TimedOut.into()))
}

/// Receives from peers and passes their frames to the driver.
pub(super) struct Inbound {
    pub me: Identity,
    pub links: Arc<Links>,
    /// Shared with the clients of this node.
    pub client_budget: Budget,
    pub events: Sender<Event>,
}

/// Why an accepted connection was closed.
#[derive(Debug, thiserror::Error)]
enum InboundError {
    #[error("connection: {0}")]
    Io(#[from] io::Error),
    #[error("{0}")]
    Wire(#[from] WireError),
    #[error("no hello within {HELLO_TIMEOUT:?}")]
    NoHello,
    #[error("wrong {what}: got {got}, expected {expected}")]
    Mismatch {
        what: &'static str,
        got: String,
        expected: String,
    },
    #[error("{hello} sent a message in the name of {message}")]
    Impostor { hello: NodeId, message: NodeId },
}

impl Inbound {
    pub async fn accept_all(self, listener: TcpListener) {
        let inbound = Arc::new(self);
        let mut connections = JoinSet::new();
        loop {
            let (stream, addr) = match listener.accept().await {
                Ok(accepted) => accepted,
                Err(error) => {
                    tracing::warn!(%error, "accepting a peer failed");
                    sleep(Duration::from_millis(100)).await;
                    continue;
                }
            };
            while connections.try_join_next().is_some() {}
            if connections.len() >= MAX_INBOUND {
                tracing::warn!(%addr, "refused a peer: too many connections");
                continue;
            }
            let inbound = Arc::clone(&inbound);
            connections.spawn(async move {
                match inbound.receive(stream).await {
                    Ok(()) => {}
                    // Peers crash and links break all the time.
                    Err(InboundError::Io(error)) => {
                        tracing::debug!(%addr, %error, "lost a connection from a peer");
                    }
                    Err(error) => tracing::warn!(%addr, %error, "closed a connection from a peer"),
                }
            });
        }
    }

    async fn receive(&self, stream: TcpStream) -> Result<(), InboundError> {
        // The accepting side never writes, but dropping its half would look
        // like the end of the connection to the peer.
        let (read, _write) = stream.into_split();
        let mut frames = FramedRead::new(read, codec(MAX_HELLO));
        let hello = timeout(HELLO_TIMEOUT, frames.next())
            .await
            .map_err(|_| InboundError::NoHello)?;
        let Some(hello) = hello else {
            return Ok(());
        };
        let from = self.check_hello(&hello?)?;
        frames
            .decoder_mut()
            .set_max_frame_length(DEFAULT_MAX_PAYLOAD);
        self.receive_from(from, frames).await
    }

    fn check_hello(&self, bytes: &[u8]) -> Result<NodeId, InboundError> {
        let hello: Hello = peer::decode(bytes, MAX_HELLO)?;
        let me = &self.me;
        let checks = [
            (
                "protocol version",
                hello.protocol_version.to_string(),
                PROTOCOL_VERSION.to_string(),
            ),
            (
                "cluster id",
                format!("{:?}", hello.cluster_id),
                format!("{:?}", me.cluster_id),
            ),
            ("node id", hello.to.to_string(), me.node_id.0.to_string()),
        ];
        for (what, got, expected) in checks {
            if got != expected {
                return Err(InboundError::Mismatch {
                    what,
                    got,
                    expected,
                });
            }
        }
        let from = NodeId(hello.node_id);
        self.links.set_client_addr(from, hello.client_addr);
        Ok(from)
    }

    async fn receive_from(
        &self,
        from: NodeId,
        mut frames: FramedRead<OwnedReadHalf, LengthDelimitedCodec>,
    ) -> Result<(), InboundError> {
        let budget = Budget::new(RECEIVE_QUEUE);
        while let Some(bytes) = frames.next().await {
            let bytes = bytes?;
            // Waiting here pushes back on the peer through TCP.
            let Some(permit) = budget.take(bytes.len()).await else {
                return Ok(());
            };
            let event = match peer::decode(&bytes, DEFAULT_MAX_PAYLOAD)? {
                PeerFrame::Raft(envelope) if envelope.from != from => {
                    return Err(InboundError::Impostor {
                        hello: from,
                        message: envelope.from,
                    });
                }
                PeerFrame::Raft(envelope) => Event::Raft(envelope, permit),
                PeerFrame::Forward { id, commands } => {
                    let count = commands.len();
                    let share = self.client_budget.try_take(commands.payload_len(), count);
                    let Some(permit) = share else {
                        let results = vec![Err(BackendError::Busy); count];
                        let start = 0;
                        // If this fails too, the sender times out.
                        let _ = self
                            .links
                            .send(from, PeerFrame::ForwardReply { id, start, results });
                        continue;
                    };
                    Event::Forwarded {
                        from,
                        id,
                        commands,
                        permit,
                    }
                }
                PeerFrame::ForwardReply { id, start, results } => Event::ForwardReply {
                    from,
                    id,
                    start,
                    results,
                    permit,
                },
            };
            if self.events.send(event).is_err() {
                // The node is stopping.
                return Ok(());
            }
        }
        Ok(())
    }
}
