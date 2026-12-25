//! Starts an in-process server for a test.

use std::net::SocketAddr;

use ferrokv_server::config::Config;
use ferrokv_server::server::{ConnectionLimits, Server};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

pub struct TestServer {
    pub addr: SocketAddr,
    stop: oneshot::Sender<()>,
    running: JoinHandle<()>,
}

impl TestServer {
    pub async fn start() -> Self {
        Self::start_with(Config::default(), ConnectionLimits::default()).await
    }

    /// Starts on an ephemeral port, whatever `config.listen` says.
    pub async fn start_with(config: Config, limits: ConnectionLimits) -> Self {
        let listen = SocketAddr::from(([127, 0, 0, 1], 0));
        let server = Server::bind(Config { listen, ..config }).await.unwrap();
        let addr = server.local_addr();
        let (stop, stopped) = oneshot::channel();
        let running = tokio::spawn(server.with_limits(limits).run_until(async {
            let _ = stopped.await;
        }));
        Self {
            addr,
            stop,
            running,
        }
    }

    /// Shuts the server down and checks that it stops cleanly.
    pub async fn stop(self) {
        let _ = self.stop.send(());
        self.running.await.unwrap();
    }
}
