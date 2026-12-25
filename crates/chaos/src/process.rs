//! Starting, killing and restarting real node processes.
//!
//! A [`NodeProcess`] only ever signals the child it spawned, through the
//! handle it holds, so it cannot hit an unrelated process whose pid was
//! reused. Dropping it kills the child. (If the harness itself is killed with
//! SIGKILL nothing can run, and its nodes are left behind.)

use std::fs::{self, File, OpenOptions};
use std::io;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::{Mutex, MutexGuard, PoisonError};

use thiserror::Error;

/// Environment variables with this prefix configure a node; the harness clears
/// them so that only its flags apply.
const CONFIG_ENV_PREFIX: &str = "FERROKV_";

/// Held while a child is spawned and while [`crate::ports`] probes for free
/// ports. A child briefly shares every descriptor of this process until it
/// execs (and on macOS may keep one for good, because sockets there are not
/// close-on-exec from birth), so a probe that overlaps a spawn can leave its
/// port in use.
static SPAWN: Mutex<()> = Mutex::new(());

/// Waits for spawns in progress and holds off new ones.
pub(crate) fn pause_spawns() -> MutexGuard<'static, ()> {
    SPAWN.lock().unwrap_or_else(PoisonError::into_inner)
}

/// How to launch the node binary.
#[derive(Debug, Clone)]
pub struct Launcher {
    /// The `ferrokv-server` binary.
    pub program: PathBuf,
    /// Arguments placed before the node flags (empty for `ferrokv-server`).
    pub leading_args: Vec<String>,
    /// Extra environment variables, for example `RUST_LOG`.
    pub env: Vec<(String, String)>,
}

impl Launcher {
    /// Launches `program` with no extra arguments or environment.
    #[must_use]
    pub fn new(program: impl Into<PathBuf>) -> Self {
        Self {
            program: program.into(),
            leading_args: Vec::new(),
            env: Vec::new(),
        }
    }
}

/// Everything that identifies one node. Restarts reuse it unchanged.
#[derive(Debug, Clone)]
pub struct NodeSpec {
    /// Raft node id.
    pub id: u64,
    /// Name every node of the cluster shares.
    pub cluster_id: String,
    /// Client (RESP) address.
    pub listen: SocketAddr,
    /// Real peer address, which only the proxy dials.
    pub peer_listen: SocketAddr,
    /// The other nodes, at the proxy addresses this node must dial.
    pub peers: Vec<(u64, SocketAddr)>,
    /// Data directory, kept across restarts.
    pub data_dir: PathBuf,
    /// Standard output and error are appended here, across restarts.
    pub log_path: PathBuf,
}

impl NodeSpec {
    /// The command-line flags for `ferrokv-server`.
    #[must_use]
    pub fn args(&self) -> Vec<String> {
        let peers: Vec<String> = self
            .peers
            .iter()
            .map(|(id, addr)| format!("{id}={addr}"))
            .collect();
        let mut args = vec![
            "--node-id".to_owned(),
            self.id.to_string(),
            "--listen".to_owned(),
            self.listen.to_string(),
            "--peer-listen".to_owned(),
            self.peer_listen.to_string(),
            "--cluster-id".to_owned(),
            self.cluster_id.clone(),
            "--data-dir".to_owned(),
            self.data_dir.display().to_string(),
        ];
        if !peers.is_empty() {
            args.push("--peers".to_owned());
            args.push(peers.join(","));
        }
        args
    }
}

/// What a node's process is doing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProcessState {
    /// Running.
    Up,
    /// Not running because the harness killed it or has not started it.
    Down,
    /// It exited by itself, which a healthy node never does.
    Crashed(ExitStatus),
}

/// A process operation failed.
#[derive(Debug, Error)]
pub enum ProcessError {
    /// The data directory or log file could not be created.
    #[error("cannot prepare files for node {id}: {source}")]
    Files {
        /// The node.
        id: u64,
        /// The cause.
        source: io::Error,
    },
    /// The binary could not be started.
    #[error("cannot start node {id} from {program}: {source}")]
    Spawn {
        /// The node.
        id: u64,
        /// The binary.
        program: PathBuf,
        /// The cause.
        source: io::Error,
    },
    /// The operating system refused to kill or reap the child.
    #[error("cannot kill node {id}: {source}")]
    Kill {
        /// The node.
        id: u64,
        /// The cause.
        source: io::Error,
    },
    /// The node is already running.
    #[error("node {id} is already running")]
    AlreadyRunning {
        /// The node.
        id: u64,
    },
}

/// One node and, while it runs, its child process.
#[derive(Debug)]
pub struct NodeProcess {
    launcher: Launcher,
    spec: NodeSpec,
    child: Option<Child>,
    crashed: Option<ExitStatus>,
    crashes: Vec<String>,
}

impl NodeProcess {
    /// Describes a node without starting it.
    #[must_use]
    pub fn new(launcher: Launcher, spec: NodeSpec) -> Self {
        Self {
            launcher,
            spec,
            child: None,
            crashed: None,
            crashes: Vec::new(),
        }
    }

    /// The node's identity and addresses.
    #[must_use]
    pub fn spec(&self) -> &NodeSpec {
        &self.spec
    }

    /// Starts, or restarts, the node with the same flags and data directory.
    ///
    /// # Errors
    ///
    /// Returns an error if the node is running or cannot be started.
    pub fn start(&mut self) -> Result<(), ProcessError> {
        let id = self.spec.id;
        if self.state() == ProcessState::Up {
            return Err(ProcessError::AlreadyRunning { id });
        }
        let (stdout, stderr) = self
            .open_files()
            .map_err(|source| ProcessError::Files { id, source })?;
        let mut command = Command::new(&self.launcher.program);
        command
            .args(&self.launcher.leading_args)
            .args(self.spec.args())
            .stdin(Stdio::null())
            .stdout(stdout)
            .stderr(stderr);
        for (name, _) in std::env::vars_os() {
            if name.to_string_lossy().starts_with(CONFIG_ENV_PREFIX) {
                command.env_remove(name);
            }
        }
        command.envs(self.launcher.env.iter().map(|(name, value)| (name, value)));
        let spawned = {
            let _alone = pause_spawns();
            command.spawn()
        };
        let child = spawned.map_err(|source| ProcessError::Spawn {
            id,
            program: self.launcher.program.clone(),
            source,
        })?;
        tracing::info!(node = id, pid = child.id(), "node started");
        self.child = Some(child);
        self.crashed = None;
        Ok(())
    }

    /// Terminates the node with no chance to clean up (SIGKILL on Unix,
    /// `TerminateProcess` on Windows) and reaps it. Returns whether a running
    /// node was killed.
    ///
    /// # Errors
    ///
    /// Returns an error if the operating system refuses.
    pub fn kill(&mut self) -> Result<bool, ProcessError> {
        if self.state() != ProcessState::Up {
            return Ok(false);
        }
        let id = self.spec.id;
        if let Some(child) = &mut self.child {
            child
                .kill()
                .and_then(|()| child.wait())
                .map_err(|source| ProcessError::Kill { id, source })?;
            tracing::info!(node = id, "node killed");
        }
        self.child = None;
        Ok(true)
    }

    /// Checks on the child, noting it if it exited by itself.
    pub fn state(&mut self) -> ProcessState {
        if let Some(child) = &mut self.child {
            match child.try_wait() {
                Ok(None) => return ProcessState::Up,
                Ok(Some(status)) => {
                    tracing::error!(node = self.spec.id, %status, "node exited by itself");
                    self.crashes.push(status.to_string());
                    self.crashed = Some(status);
                    self.child = None;
                }
                Err(error) => {
                    tracing::error!(node = self.spec.id, %error, "cannot check on node");
                    return ProcessState::Up;
                }
            }
        }
        self.crashed
            .map_or(ProcessState::Down, ProcessState::Crashed)
    }

    /// Exit statuses of every exit the harness did not cause.
    #[must_use]
    pub fn crashes(&self) -> &[String] {
        &self.crashes
    }

    fn open_files(&self) -> io::Result<(File, File)> {
        fs::create_dir_all(&self.spec.data_dir)?;
        if let Some(parent) = self.spec.log_path.parent() {
            fs::create_dir_all(parent)?;
        }
        let log = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.spec.log_path)?;
        Ok((log.try_clone()?, log))
    }
}

impl Drop for NodeProcess {
    fn drop(&mut self) {
        if let Err(error) = self.kill() {
            tracing::error!(%error, "node may still be running");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec() -> NodeSpec {
        NodeSpec {
            id: 2,
            cluster_id: "chaos".to_owned(),
            listen: "127.0.0.1:7002".parse().unwrap(),
            peer_listen: "127.0.0.1:7102".parse().unwrap(),
            peers: vec![
                (1, "127.0.0.1:9001".parse().unwrap()),
                (3, "127.0.0.1:9003".parse().unwrap()),
            ],
            data_dir: "data".into(),
            log_path: "node.log".into(),
        }
    }

    #[test]
    fn flags_match_the_server_contract() {
        assert_eq!(
            spec().args().join(" "),
            "--node-id 2 --listen 127.0.0.1:7002 --peer-listen 127.0.0.1:7102 \
             --cluster-id chaos --data-dir data \
             --peers 1=127.0.0.1:9001,3=127.0.0.1:9003"
        );
    }

    #[test]
    fn missing_binary_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let spec = NodeSpec {
            data_dir: dir.path().join("data"),
            log_path: dir.path().join("node.log"),
            ..spec()
        };
        let mut node = NodeProcess::new(Launcher::new("/no/such/binary"), spec);
        assert!(matches!(node.start(), Err(ProcessError::Spawn { .. })));
        assert_eq!(node.state(), ProcessState::Down);
        assert!(!node.kill().unwrap());
    }
}
