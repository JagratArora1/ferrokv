//! The TCP proxy that sits on every directed peer link.
//!
//! [`ProxyMesh`] binds one loopback listener per ordered pair of nodes. Node
//! `i` dials `mesh.addr(i, j)` instead of node `j`'s real peer address, and the
//! proxy forwards to node `j` while the [`LinkTable`] allows it. The peer
//! protocol sends all messages from `i` to `j` on `i`'s own connection
//! (ARCHITECTURE §4.5), so cutting `i -> j` alone is a true one-way partition.
//! Bytes flowing back on that connection obey the `j -> i` link.
//!
//! # What a cut looks like
//!
//! A cut link swallows bytes: writes keep succeeding at the sender, new
//! connections are accepted, and the receiver hears nothing, not even a close.
//! Once any byte of a stream has been swallowed, the rest of that stream no
//! longer lines up with its framing, so the connection cannot simply resume.
//! It stays silent until the link heals and is then closed, and the sender
//! reconnects. A connection that was idle for the whole cut carries on.

use std::collections::VecDeque;
use std::io;
use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep_until, timeout};

use crate::links::{LinkAction, LinkTable};

/// Bytes a delayed link may hold per connection before it stops reading,
/// which pushes back on the sender like a full TCP window.
const MAX_QUEUED_BYTES: usize = 4 * 1024 * 1024;

/// Largest single read.
const READ_CHUNK: usize = 64 * 1024;

/// How long to wait for the real peer to accept a connection.
const DIAL_TIMEOUT: Duration = Duration::from_secs(1);

/// Pause after a failed `accept`, so that running out of file descriptors
/// does not become a busy loop.
const ACCEPT_BACKOFF: Duration = Duration::from_millis(50);

/// One listener per ordered pair of nodes, all driven by one [`LinkTable`].
/// Dropping the mesh closes every listener and connection.
#[derive(Debug)]
pub struct ProxyMesh {
    n: usize,
    links: watch::Sender<LinkTable>,
    /// `addrs[from * n + to]`; `None` on the diagonal.
    addrs: Vec<Option<SocketAddr>>,
    /// Aborted on drop, which drops the connections each listener owns.
    _listeners: JoinSet<()>,
}

impl ProxyMesh {
    /// Binds the listeners. `targets[j]` is node `j`'s real peer address; it
    /// need not be listening yet.
    ///
    /// # Errors
    ///
    /// Returns an error if a loopback listener cannot be bound.
    pub async fn start(targets: &[SocketAddr]) -> io::Result<Self> {
        let n = targets.len();
        let (links, _) = watch::channel(LinkTable::new(n));
        let mut addrs = vec![None; n * n];
        let mut listeners = JoinSet::new();
        for from in 0..n {
            for (to, &target) in targets.iter().enumerate() {
                if from == to {
                    continue;
                }
                let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
                addrs[from * n + to] = Some(listener.local_addr()?);
                let link = Link {
                    from,
                    to,
                    table: links.subscribe(),
                };
                listeners.spawn(accept_loop(listener, target, link));
            }
        }
        Ok(Self {
            n,
            links,
            addrs,
            _listeners: listeners,
        })
    }

    /// The address node `from` must dial to reach node `to`, or `None` if
    /// there is no such link.
    #[must_use]
    pub fn addr(&self, from: usize, to: usize) -> Option<SocketAddr> {
        if from >= self.n || to >= self.n {
            return None;
        }
        self.addrs[from * self.n + to]
    }

    /// Changes the link table. Takes effect at once, including for bytes
    /// already queued on a delayed link.
    pub fn update(&self, change: impl FnOnce(&mut LinkTable)) {
        self.links.send_modify(change);
    }

    /// A copy of the current link table.
    #[must_use]
    pub fn links(&self) -> LinkTable {
        self.links.borrow().clone()
    }
}

/// One direction of travel, and the table that governs it.
#[derive(Debug, Clone)]
struct Link {
    from: usize,
    to: usize,
    table: watch::Receiver<LinkTable>,
}

impl Link {
    fn action(&mut self) -> LinkAction {
        self.table.borrow_and_update().action(self.from, self.to)
    }

    fn is_cut(&mut self) -> bool {
        self.action() == LinkAction::Blackhole
    }

    fn reversed(&self) -> Self {
        Self {
            from: self.to,
            to: self.from,
            table: self.table.clone(),
        }
    }
}

async fn accept_loop(listener: TcpListener, target: SocketAddr, link: Link) {
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok((inbound, _)) => {
                    connections.spawn(serve(inbound, target, link.clone()));
                }
                Err(error) => {
                    tracing::warn!(from = link.from, to = link.to, %error, "proxy accept failed");
                    tokio::time::sleep(ACCEPT_BACKOFF).await;
                }
            },
            Some(_) = connections.join_next() => {}
        }
    }
}

/// Runs one proxied connection until either side closes or the link breaks it.
async fn serve(mut inbound: TcpStream, target: SocketAddr, mut link: Link) {
    let (from, to) = (link.from, link.to);
    if link.is_cut() {
        let (mut read, _write) = inbound.split();
        swallow(&mut read, &mut link).await;
        return;
    }
    let mut outbound = match timeout(DIAL_TIMEOUT, TcpStream::connect(target)).await {
        Ok(Ok(stream)) => stream,
        Ok(Err(error)) => {
            tracing::debug!(from, to, %error, "proxy target refused");
            return;
        }
        Err(_) => {
            tracing::debug!(from, to, "proxy target timed out");
            return;
        }
    };
    // Delays come from the link table, not from Nagle's algorithm.
    let _ = inbound.set_nodelay(true);
    let _ = outbound.set_nodelay(true);
    let back = link.reversed();
    let (in_read, in_write) = inbound.split();
    let (out_read, out_write) = outbound.split();
    let result = tokio::select! {
        result = pump(in_read, out_write, link) => result,
        result = pump(out_read, in_write, back) => result,
    };
    if let Err(error) = result {
        tracing::debug!(from, to, %error, "proxied connection failed");
    }
}

/// Copies one direction, applying the link's action to every chunk. Returns
/// when the connection should close.
async fn pump<R, W>(mut read: R, mut write: W, mut link: Link) -> io::Result<()>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let mut queue: VecDeque<(Instant, Bytes)> = VecDeque::new();
    let mut queued = 0;
    let mut open = true;
    let mut buf = BytesMut::new();
    loop {
        let due = queue.front().map(|&(at, _)| at);
        if due.is_none() && !open {
            // A close must not cross a cut link either.
            if link.is_cut() {
                swallow(&mut read, &mut link).await;
            }
            return Ok(());
        }
        buf.reserve(READ_CHUNK);
        tokio::select! {
            result = read.read_buf(&mut buf), if open && queued < MAX_QUEUED_BYTES => {
                // A reset is a close: it may not cross a cut link either.
                if !matches!(result, Ok(len) if len > 0) {
                    open = false;
                    continue;
                }
                let chunk = buf.split().freeze();
                let delay = match link.action() {
                    LinkAction::Blackhole => {
                        swallow(&mut read, &mut link).await;
                        return Ok(());
                    }
                    LinkAction::Pass => Duration::ZERO,
                    LinkAction::Delay(delay) => delay,
                };
                if delay.is_zero() && queue.is_empty() {
                    deliver(&mut write, &chunk, &mut read, &link).await?;
                    continue;
                }
                // Never earlier than the chunk before it: TCP keeps order.
                let mut at = Instant::now() + delay;
                if let Some(&(last, _)) = queue.back() {
                    at = at.max(last);
                }
                queued += chunk.len();
                queue.push_back((at, chunk));
            }
            () = sleep_until(due.unwrap_or_else(Instant::now)), if due.is_some() => {
                if link.is_cut() {
                    swallow(&mut read, &mut link).await;
                    return Ok(());
                }
                if let Some((_, chunk)) = queue.pop_front() {
                    queued -= chunk.len();
                    deliver(&mut write, &chunk, &mut read, &link).await?;
                }
            }
        }
    }
}

/// Writes one chunk. If the receiver is gone, that news travels against the
/// chunk, so it waits for the reverse link before the connection closes.
async fn deliver<R, W>(write: &mut W, chunk: &[u8], read: &mut R, link: &Link) -> io::Result<()>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let result = write.write_all(chunk).await;
    if result.is_err() {
        swallow(read, &mut link.reversed()).await;
    }
    result
}

/// Reads and discards until the link heals, so that the sender sees nothing
/// unusual. The caller then closes the connection.
async fn swallow<R: AsyncRead + Unpin>(read: &mut R, link: &mut Link) {
    let mut open = true;
    let mut sink = vec![0; READ_CHUNK];
    loop {
        if !link.is_cut() {
            return;
        }
        tokio::select! {
            changed = link.table.changed() => {
                if changed.is_err() {
                    return;
                }
            }
            result = read.read(&mut sink), if open => {
                open = matches!(result, Ok(len) if len > 0);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SHORT: Duration = Duration::from_millis(150);
    const LONG: Duration = Duration::from_secs(5);

    /// Two "nodes", each an accepting listener, joined by a mesh.
    async fn pair() -> (ProxyMesh, TcpListener, TcpListener) {
        let a = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let b = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mesh = ProxyMesh::start(&[a.local_addr().unwrap(), b.local_addr().unwrap()])
            .await
            .unwrap();
        (mesh, a, b)
    }

    /// Dials `to` as `from` and returns both ends of the proxied connection.
    async fn join(
        mesh: &ProxyMesh,
        from: usize,
        to: usize,
        listener: &TcpListener,
    ) -> (TcpStream, TcpStream) {
        let client = TcpStream::connect(mesh.addr(from, to).unwrap())
            .await
            .unwrap();
        let (server, _) = timeout(LONG, listener.accept()).await.unwrap().unwrap();
        (client, server)
    }

    async fn expect(stream: &mut TcpStream, want: &[u8]) {
        let mut got = vec![0; want.len()];
        timeout(LONG, stream.read_exact(&mut got))
            .await
            .expect("timed out")
            .unwrap();
        assert_eq!(got, want);
    }

    async fn expect_silence(stream: &mut TcpStream) {
        let mut byte = [0];
        let read = timeout(SHORT, stream.read(&mut byte)).await;
        assert!(read.is_err(), "expected silence, got {read:?}");
    }

    async fn expect_closed(stream: &mut TcpStream) {
        let mut byte = [0];
        let read = timeout(LONG, stream.read(&mut byte)).await.unwrap();
        assert!(matches!(read, Ok(0) | Err(_)), "expected close: {read:?}");
    }

    #[tokio::test]
    async fn passes_bytes_both_ways_and_propagates_close() {
        let (mesh, _a, b) = pair().await;
        let (mut client, mut server) = join(&mesh, 0, 1, &b).await;
        client.write_all(b"ping").await.unwrap();
        expect(&mut server, b"ping").await;
        server.write_all(b"pong").await.unwrap();
        expect(&mut client, b"pong").await;
        drop(client);
        expect_closed(&mut server).await;
    }

    #[tokio::test]
    async fn one_way_cut_stops_one_direction_only() {
        let (mesh, a, b) = pair().await;
        let (mut a_to_b, mut at_b) = join(&mesh, 0, 1, &b).await;
        let (mut b_to_a, mut at_a) = join(&mesh, 1, 0, &a).await;
        mesh.update(|links| links.set(0, 1, false));
        a_to_b.write_all(b"lost").await.unwrap();
        b_to_a.write_all(b"kept").await.unwrap();
        expect(&mut at_a, b"kept").await;
        expect_silence(&mut at_b).await;
    }

    #[tokio::test]
    async fn cut_is_silent_and_heal_closes_the_damaged_stream() {
        let (mesh, _a, b) = pair().await;
        let (mut client, mut server) = join(&mesh, 0, 1, &b).await;
        mesh.update(|links| links.isolate(1));
        client.write_all(b"half a fra").await.unwrap();
        expect_silence(&mut client).await;
        expect_silence(&mut server).await;
        mesh.update(LinkTable::heal);
        // Never resume mid-frame: both ends close, then a new dial works.
        expect_closed(&mut client).await;
        expect_closed(&mut server).await;
        let (mut client, mut server) = join(&mesh, 0, 1, &b).await;
        client.write_all(b"fresh").await.unwrap();
        expect(&mut server, b"fresh").await;
    }

    #[tokio::test]
    async fn idle_connection_survives_a_cut() {
        let (mesh, _a, b) = pair().await;
        let (mut client, mut server) = join(&mesh, 0, 1, &b).await;
        mesh.update(|links| links.isolate(0));
        expect_silence(&mut server).await;
        mesh.update(LinkTable::heal);
        client.write_all(b"still here").await.unwrap();
        expect(&mut server, b"still here").await;
    }

    #[tokio::test]
    async fn new_connection_during_a_cut_never_reaches_the_target() {
        let (mesh, _a, b) = pair().await;
        mesh.update(|links| links.set(0, 1, false));
        let mut client = TcpStream::connect(mesh.addr(0, 1).unwrap()).await.unwrap();
        client.write_all(b"hello").await.unwrap();
        assert!(timeout(SHORT, b.accept()).await.is_err());
        mesh.update(LinkTable::heal);
        expect_closed(&mut client).await;
    }

    #[tokio::test]
    async fn a_close_does_not_cross_a_cut_link() {
        let (mesh, _a, b) = pair().await;
        let (client, mut server) = join(&mesh, 0, 1, &b).await;
        mesh.update(|links| links.set(0, 1, false));
        drop(client);
        expect_silence(&mut server).await;
        mesh.update(LinkTable::heal);
        expect_closed(&mut server).await;
    }

    #[tokio::test]
    async fn delay_holds_bytes_back_and_keeps_order() {
        let (mesh, _a, b) = pair().await;
        let (mut client, mut server) = join(&mesh, 0, 1, &b).await;
        mesh.update(|links| links.set_delay(0, 1, SHORT));
        let start = Instant::now();
        client.write_all(b"one").await.unwrap();
        client.flush().await.unwrap();
        tokio::time::sleep(SHORT / 3).await;
        // Removing the delay must not let later bytes overtake earlier ones.
        mesh.update(LinkTable::heal);
        client.write_all(b"two").await.unwrap();
        expect(&mut server, b"onetwo").await;
        assert!(start.elapsed() >= SHORT, "{:?}", start.elapsed());
    }

    #[tokio::test]
    async fn cut_drops_bytes_already_queued_on_a_delayed_link() {
        let (mesh, _a, b) = pair().await;
        let (mut client, mut server) = join(&mesh, 0, 1, &b).await;
        mesh.update(|links| links.set_delay(0, 1, SHORT));
        client.write_all(b"in flight").await.unwrap();
        tokio::time::sleep(SHORT / 3).await;
        mesh.update(|links| links.set(0, 1, false));
        tokio::time::sleep(SHORT).await;
        expect_silence(&mut server).await;
    }

    #[tokio::test]
    async fn dead_target_closes_the_connection() {
        let (mesh, _a, b) = pair().await;
        drop(b);
        let mut client = TcpStream::connect(mesh.addr(0, 1).unwrap()).await.unwrap();
        expect_closed(&mut client).await;
    }

    #[tokio::test]
    async fn dropping_the_mesh_closes_everything() {
        let (mesh, _a, b) = pair().await;
        let (mut client, _server) = join(&mesh, 0, 1, &b).await;
        assert!(mesh.addr(0, 0).is_none() && mesh.addr(0, 9).is_none());
        drop(mesh);
        expect_closed(&mut client).await;
    }
}
