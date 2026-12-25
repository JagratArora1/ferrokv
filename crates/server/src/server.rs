//! The TCP server: accepts clients, limits how many there are, and shuts down
//! in an orderly way.

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio::time::timeout;
use tracing::Instrument;

use crate::backend::{Backend, BackendFailure, MemoryBackend};
use crate::config::Config;
use crate::connection::{self, ConnectionError};
use crate::session::NodeInfo;

pub use crate::connection::ConnectionLimits;

/// How long shutdown waits for connections to answer what they are executing.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

/// Pause after a failed `accept`, which usually means the process is out of
/// file descriptors; retrying at once would spin.
const ACCEPT_RETRY: Duration = Duration::from_millis(100);

/// A bound server that is not serving yet. Clients may already connect; they
/// are served once [`Server::run_until`] is polled.
///
/// ```no_run
/// # async fn example() -> std::io::Result<()> {
/// use ferrokv_server::{config::Config, server::Server};
///
/// let listen = std::net::SocketAddr::from(([127, 0, 0, 1], 0));
/// let server = Server::bind(Config { listen, ..Config::default() }).await?;
/// println!("listening on {}", server.local_addr());
/// let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
/// let running = tokio::spawn(server.run_until(async { drop(stopped.await) }));
/// // ... talk to it ...
/// drop(stop);
/// running.await?.expect("the in-memory backend does not fail");
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
pub struct Server<B = MemoryBackend> {
    listener: TcpListener,
    local_addr: SocketAddr,
    config: Config,
    limits: ConnectionLimits,
    backend: Arc<B>,
}

impl Server<MemoryBackend> {
    /// Binds `config.listen` with an empty in-memory store.
    ///
    /// # Errors
    ///
    /// Returns an error if the address cannot be bound.
    pub async fn bind(config: Config) -> io::Result<Self> {
        Self::bind_with(config, Arc::new(MemoryBackend::new())).await
    }
}

impl<B: Backend> Server<B> {
    /// Binds `config.listen` and serves clients from `backend`.
    ///
    /// # Errors
    ///
    /// Returns an error if the address cannot be bound.
    pub async fn bind_with(config: Config, backend: Arc<B>) -> io::Result<Self> {
        let listener = TcpListener::bind(config.listen).await?;
        Self::from_listener(listener, config, backend)
    }

    /// Serves clients that connect to an already bound listener;
    /// `config.listen` is not used.
    ///
    /// # Errors
    ///
    /// Returns an error if the listener's address cannot be read.
    pub fn from_listener(
        listener: TcpListener,
        config: Config,
        backend: Arc<B>,
    ) -> io::Result<Self> {
        let local_addr = listener.local_addr()?;
        Ok(Self {
            listener,
            local_addr,
            config,
            limits: ConnectionLimits::default(),
            backend,
        })
    }

    /// Replaces the per-connection limits.
    #[must_use]
    pub fn with_limits(mut self, limits: ConnectionLimits) -> Self {
        self.limits = limits;
        self
    }

    /// The address clients connect to, with the real port if the
    /// configuration asked for port 0.
    #[must_use]
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Serves clients until `shutdown` completes. Then it stops accepting,
    /// lets every connection answer the requests it is executing, stops the
    /// backend, and returns.
    ///
    /// # Errors
    ///
    /// Returns the backend's failure if that is what ended the server. The
    /// process should then exit.
    pub async fn run_until(self, shutdown: impl Future<Output = ()>) -> Result<(), BackendFailure> {
        let node = Arc::new(NodeInfo {
            node_id: self.config.node_id,
            tcp_port: self.local_addr.port(),
            max_clients: self.config.max_clients,
            started: Instant::now(),
            connected_clients: AtomicUsize::new(0),
        });
        let (stop, stopped) = watch::channel(false);
        let mut connections = JoinSet::new();
        tracing::info!(node = self.config.node_id, listen = %self.local_addr, "serving clients");

        let accept = async {
            let mut next_id: i64 = 0;
            loop {
                let (stream, peer) = match self.listener.accept().await {
                    Ok(accepted) => accepted,
                    Err(error) => {
                        tracing::warn!(%error, "accept failed");
                        tokio::time::sleep(ACCEPT_RETRY).await;
                        continue;
                    }
                };
                while let Some(ended) = connections.try_join_next() {
                    log_panic(ended);
                }
                if connections.len() >= self.config.max_clients {
                    tracing::warn!(%peer, "refused a client: too many connections");
                    refuse(&stream).await;
                    continue;
                }
                next_id += 1;
                let span = tracing::debug_span!("client", id = next_id, %peer);
                let task = client(
                    stream,
                    next_id,
                    self.limits,
                    Arc::clone(&node),
                    Arc::clone(&self.backend),
                    stopped.clone(),
                );
                connections.spawn(task.instrument(span));
            }
        };
        let outcome = tokio::select! {
            () = shutdown => Ok(()),
            () = accept => Ok(()),
            failure = self.backend.run() => {
                tracing::error!(%failure, "the backend failed");
                Err(failure)
            }
        };

        drop(self.listener);
        let clients = node.connected_clients.load(Ordering::Relaxed);
        tracing::info!(clients, "shutting down");
        stop.send_replace(true);
        let drained = timeout(SHUTDOWN_GRACE, async {
            while let Some(ended) = connections.join_next().await {
                log_panic(ended);
            }
        });
        if drained.await.is_err() {
            tracing::warn!(clients = connections.len(), "closing busy connections");
            connections.shutdown().await;
        }
        self.backend.shutdown().await;
        outcome
    }
}

/// Counts a connection for as long as it is alive, even if its task panics.
struct Connected(Arc<NodeInfo>);

impl Connected {
    fn new(node: Arc<NodeInfo>) -> Self {
        node.connected_clients.fetch_add(1, Ordering::Relaxed);
        Self(node)
    }
}

impl Drop for Connected {
    fn drop(&mut self) {
        self.0.connected_clients.fetch_sub(1, Ordering::Relaxed);
    }
}

async fn client<B: Backend>(
    stream: TcpStream,
    id: i64,
    limits: ConnectionLimits,
    node: Arc<NodeInfo>,
    backend: Arc<B>,
    shutdown: watch::Receiver<bool>,
) {
    let _connected = Connected::new(Arc::clone(&node));
    tracing::debug!("connected");
    // Replies are already batched, so waiting to fill packets only adds delay.
    if let Err(error) = stream.set_nodelay(true) {
        tracing::debug!(%error, "cannot set TCP_NODELAY");
    }
    match connection::serve(stream, id, limits, node, backend, shutdown).await {
        Ok(()) => tracing::debug!("disconnected"),
        Err(error @ ConnectionError::ResultCount { .. }) => {
            tracing::error!(%error, "closed a connection");
        }
        Err(error) => tracing::debug!(%error, "connection ended"),
    }
}

/// Tells a client why it is being turned away, without waiting for it.
async fn refuse(stream: &TcpStream) {
    const MESSAGE: &[u8] = b"-ERR max number of clients reached\r\n";
    // A new socket has an empty send buffer, so this is ready at once.
    if let Ok(Ok(())) = timeout(ACCEPT_RETRY, stream.writable()).await {
        let _ = stream.try_write(MESSAGE);
    }
}

fn log_panic(ended: Result<(), tokio::task::JoinError>) {
    if let Err(error) = ended
        && error.is_panic()
    {
        tracing::error!(%error, "a connection task panicked");
    }
}
