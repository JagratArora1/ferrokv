//! Serves one client connection.
//!
//! Requests are taken from the socket in batches: whatever has already
//! arrived, up to a limit. Within a batch, consecutive writes (or reads) go to
//! the backend together, and each group finishes before the next begins, so a
//! pipeline behaves as if its commands ran one at a time.
//!
//! Memory per connection is bounded. The connection stops reading while it
//! executes and answers a batch, the codec limits the size of a request, and
//! replies pass through a small write buffer that is flushed as it fills. A
//! client that stops reading its replies is dropped after a timeout.

use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use futures_util::{FutureExt, SinkExt, StreamExt};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::watch;
use tokio::time::timeout;
use tokio_util::codec::Framed;

use crate::backend::{Backend, BackendResult};
use crate::codec::{CodecError, RequestCodec};
use crate::command::{Command, WriteRequest};
use crate::kv::KvQuery;
use crate::resp::{Frame, encoded_len_bound};
use crate::session::{Next, NodeInfo, Session};

/// Limits on what one connection may make the server do or hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConnectionLimits {
    /// Limits on incoming requests.
    pub request: crate::resp::Limits,
    /// Most requests executed before their replies are sent.
    pub max_batch: usize,
    /// Stop adding requests to a batch once it holds this many bytes.
    pub max_batch_bytes: usize,
    /// Largest encoded reply. `MGET` can name the same big value many times,
    /// so a small request could otherwise ask for an enormous reply.
    pub max_reply_bytes: usize,
    /// How long the client may take to accept one reply.
    pub write_timeout: Duration,
}

impl Default for ConnectionLimits {
    fn default() -> Self {
        Self {
            request: crate::resp::Limits::default(),
            max_batch: 1024,
            max_batch_bytes: 1024 * 1024,
            max_reply_bytes: 128 * 1024 * 1024,
            write_timeout: Duration::from_secs(30),
        }
    }
}

/// Above this size, the write buffer is released after a reply is sent.
const LARGE_REPLY: usize = 1024 * 1024;

/// How long, and for how many bytes, to keep reading after an orderly close.
const LINGER: Duration = Duration::from_millis(200);
const LINGER_BYTES: u64 = 1024 * 1024;

/// Why a connection ended early.
#[derive(Debug, thiserror::Error)]
pub(crate) enum ConnectionError {
    #[error(transparent)]
    Codec(#[from] CodecError),
    #[error("the client did not read its replies in time")]
    SlowReader,
    #[error("the backend returned {got} results for {expected} commands")]
    ResultCount { got: usize, expected: usize },
}

/// Consecutive commands of the same kind, waiting to go to the backend.
enum Group {
    Writes(Vec<WriteRequest>),
    Reads(Vec<KvQuery>),
}

struct Connection<S, B> {
    framed: Framed<S, RequestCodec>,
    session: Session,
    group: Option<Group>,
    limits: ConnectionLimits,
    node: Arc<NodeInfo>,
    backend: Arc<B>,
}

/// Serves requests until the client leaves, breaks the protocol, or
/// `shutdown` changes. On shutdown the current batch is still answered.
pub(crate) async fn serve<S, B>(
    stream: S,
    id: i64,
    limits: ConnectionLimits,
    node: Arc<NodeInfo>,
    backend: Arc<B>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<(), ConnectionError>
where
    S: AsyncRead + AsyncWrite + Unpin,
    B: Backend,
{
    let mut connection = Connection {
        framed: Framed::new(stream, RequestCodec::new(limits.request)),
        session: Session::new(id),
        group: None,
        limits,
        node,
        backend,
    };
    loop {
        let first = tokio::select! {
            biased;
            _ = shutdown.wait_for(|stop| *stop) => break,
            request = connection.framed.next() => request,
        };
        let Some(first) = first else {
            return Ok(());
        };
        let next = connection.batch(first).await?;
        connection.flush().await?;
        if next == Next::Close {
            break;
        }
    }
    connection.close().await;
    Ok(())
}

impl<S, B> Connection<S, B>
where
    S: AsyncRead + AsyncWrite + Unpin,
    B: Backend,
{
    /// Executes `first` and every further request that has already arrived.
    async fn batch(
        &mut self,
        first: Result<Vec<Bytes>, CodecError>,
    ) -> Result<Next, ConnectionError> {
        let mut request = first;
        let mut count = 0;
        let mut bytes = 0;
        loop {
            let args = match request {
                Ok(args) => args,
                Err(CodecError::Protocol(error)) => {
                    self.finish_group().await?;
                    tracing::debug!(%error, "closing connection");
                    self.send(Frame::Error(format!("ERR {error}"))).await?;
                    return Ok(Next::Close);
                }
                Err(error) => return Err(error.into()),
            };
            count += 1;
            bytes += args.iter().map(Bytes::len).sum::<usize>();
            if self.request(args).await? == Next::Close {
                return Ok(Next::Close);
            }
            if count >= self.limits.max_batch || bytes >= self.limits.max_batch_bytes {
                break;
            }
            match self.framed.next().now_or_never() {
                Some(Some(next)) => request = next,
                // Nothing more yet, or end of input; the main loop sees which.
                Some(None) | None => break,
            }
        }
        self.finish_group().await?;
        Ok(Next::Continue)
    }

    async fn request(&mut self, args: Vec<Bytes>) -> Result<Next, ConnectionError> {
        if is_http(&args) {
            self.finish_group().await?;
            tracing::warn!("closing a connection that speaks HTTP, possibly a cross-site request");
            return Ok(Next::Close);
        }
        match Command::parse(args) {
            Ok(Command::Write(request)) => {
                if let Some(Group::Writes(writes)) = &mut self.group {
                    writes.push(request);
                } else {
                    self.finish_group().await?;
                    self.group = Some(Group::Writes(vec![request]));
                }
            }
            Ok(Command::Read(query)) => {
                if let Some(Group::Reads(reads)) = &mut self.group {
                    reads.push(query);
                } else {
                    self.finish_group().await?;
                    self.group = Some(Group::Reads(vec![query]));
                }
            }
            Ok(Command::Admin(command)) => {
                self.finish_group().await?;
                let result = self.backend.admin(command).await;
                self.send(to_frame(result)).await?;
            }
            Ok(Command::Local(command)) => {
                self.finish_group().await?;
                let (reply, next) =
                    self.session
                        .execute(command, &self.node, self.backend.as_ref());
                self.framed
                    .codec_mut()
                    .set_protocol(self.session.protocol());
                self.send(reply).await?;
                return Ok(next);
            }
            Err(error) => {
                self.finish_group().await?;
                self.send(Frame::Error(error.to_string())).await?;
            }
        }
        Ok(Next::Continue)
    }

    /// Runs the waiting group, if any, and queues its replies.
    async fn finish_group(&mut self) -> Result<(), ConnectionError> {
        let (expected, results) = match self.group.take() {
            None => return Ok(()),
            Some(Group::Writes(writes)) => (writes.len(), self.backend.write(writes).await),
            Some(Group::Reads(reads)) => (reads.len(), self.backend.read(reads).await),
        };
        if results.len() != expected {
            // Replies would no longer line up with requests.
            let got = results.len();
            return Err(ConnectionError::ResultCount { got, expected });
        }
        for result in results {
            self.send(to_frame(result)).await?;
        }
        Ok(())
    }

    /// Queues a reply, writing to the socket when the buffer is full.
    async fn send(&mut self, reply: Frame) -> Result<(), ConnectionError> {
        let size = encoded_len_bound(&reply);
        let reply = if size > self.limits.max_reply_bytes {
            Frame::Error("ERR reply exceeds the maximum reply size".into())
        } else {
            reply
        };
        self.within_timeout(async |framed| framed.feed(reply).await)
            .await?;
        if size > LARGE_REPLY {
            self.flush().await?;
            *self.framed.write_buffer_mut() = BytesMut::new();
        }
        Ok(())
    }

    async fn flush(&mut self) -> Result<(), ConnectionError> {
        self.within_timeout(async |framed| SinkExt::<Frame>::flush(framed).await)
            .await
    }

    async fn within_timeout(
        &mut self,
        write: impl AsyncFnOnce(&mut Framed<S, RequestCodec>) -> Result<(), CodecError>,
    ) -> Result<(), ConnectionError> {
        timeout(self.limits.write_timeout, write(&mut self.framed))
            .await
            .map_err(|_| ConnectionError::SlowReader)??;
        Ok(())
    }

    /// Closes the sending side, then discards input for a moment. Closing a
    /// socket with unread input resets it, and the client could lose the last
    /// reply.
    async fn close(self) {
        let mut stream = self.framed.into_inner();
        let drain = async {
            stream.shutdown().await?;
            tokio::io::copy(&mut stream.take(LINGER_BYTES), &mut tokio::io::sink()).await
        };
        // The connection is over either way.
        let _ = timeout(LINGER, drain).await;
    }
}

fn to_frame(result: BackendResult) -> Frame {
    match result {
        Ok(reply) => reply.into(),
        Err(error) => Frame::Error(error.to_string()),
    }
}

/// Whether a request looks like HTTP. A web page can make a browser send a
/// `POST` to a port on localhost, and the lines of its body would then run as
/// inline commands. Redis closes such connections too.
fn is_http(args: &[Bytes]) -> bool {
    args.first().is_some_and(|name| {
        name.eq_ignore_ascii_case(b"post") || name.eq_ignore_ascii_case(b"host:")
    })
}
