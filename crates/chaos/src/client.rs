//! A minimal RESP client that says whether a failed request can have reached
//! the server, which is what decides how the history records it.

use std::io;
use std::net::SocketAddr;
use std::time::Duration;

use bytes::{Buf, Bytes, BytesMut};
use ferrokv_server::resp::{self, Frame, Limits, RespError};
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

/// Replies are small, so a larger one is a server bug.
fn limits() -> Limits {
    Limits {
        max_bulk_len: 1024 * 1024,
        max_array_len: 1024,
        max_depth: 4,
        ..Limits::default()
    }
}

/// A request did not get a reply.
#[derive(Debug, Error)]
pub enum ClientError {
    /// No connection was made, so the request was never sent.
    #[error("cannot connect: {0}")]
    Connect(io::Error),
    /// The connection failed after the request may have been sent.
    #[error("connection lost: {0}")]
    Lost(io::Error),
    /// No reply in time.
    #[error("no reply in time")]
    Timeout,
    /// The reply is not valid RESP.
    #[error("malformed reply: {0}")]
    Malformed(RespError),
}

impl ClientError {
    /// Whether the request certainly never reached the server.
    #[must_use]
    pub fn never_sent(&self) -> bool {
        matches!(self, Self::Connect(_))
    }
}

/// One connection to one node. After any error it must be dropped: a late
/// reply would otherwise be taken for the answer to the next request.
#[derive(Debug)]
pub struct Client {
    stream: TcpStream,
    buf: BytesMut,
}

impl Client {
    /// Connects to a node.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::Connect`] on failure or after `limit`.
    pub async fn connect(addr: SocketAddr, limit: Duration) -> Result<Self, ClientError> {
        let stream = timeout(limit, TcpStream::connect(addr))
            .await
            .map_err(|_| ClientError::Connect(io::ErrorKind::TimedOut.into()))?
            .map_err(ClientError::Connect)?;
        stream.set_nodelay(true).map_err(ClientError::Connect)?;
        Ok(Self {
            stream,
            buf: BytesMut::new(),
        })
    }

    /// Sends one command and waits for its reply.
    ///
    /// # Errors
    ///
    /// Returns an error if no well-formed reply arrives within `limit`. The
    /// command may still have taken effect.
    pub async fn request(
        &mut self,
        args: Vec<Bytes>,
        limit: Duration,
    ) -> Result<Frame, ClientError> {
        timeout(limit, self.round_trip(args))
            .await
            .map_err(|_| ClientError::Timeout)?
    }

    async fn round_trip(&mut self, args: Vec<Bytes>) -> Result<Frame, ClientError> {
        let mut out = BytesMut::new();
        resp::encode(&Frame::command(args), &mut out);
        self.stream
            .write_all(&out)
            .await
            .map_err(ClientError::Lost)?;
        loop {
            if let Some((frame, used)) =
                resp::parse(&self.buf, &limits()).map_err(ClientError::Malformed)?
            {
                self.buf.advance(used);
                return Ok(frame);
            }
            let read = self
                .stream
                .read_buf(&mut self.buf)
                .await
                .map_err(ClientError::Lost)?;
            if read == 0 {
                return Err(ClientError::Lost(io::ErrorKind::UnexpectedEof.into()));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use tokio::net::TcpListener;

    use super::*;

    const LIMIT: Duration = Duration::from_millis(500);

    /// Serves one connection: reads a request, then sends each piece.
    async fn server(pieces: &'static [&'static [u8]]) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buf = [0; 256];
            let _ = stream.read(&mut buf).await.unwrap();
            for piece in pieces {
                stream.write_all(piece).await.unwrap();
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        });
        addr
    }

    async fn ask(addr: SocketAddr) -> Result<Frame, ClientError> {
        let mut client = Client::connect(addr, LIMIT).await?;
        client.request(vec![Bytes::from("PING")], LIMIT).await
    }

    #[tokio::test]
    async fn reassembles_a_split_reply() {
        let addr = server(&[b"$5\r\nhe", b"llo\r", b"\n"]).await;
        assert_eq!(
            ask(addr).await.unwrap(),
            Frame::Bulk(Bytes::from_static(b"hello"))
        );
    }

    #[tokio::test]
    async fn dropped_connection_is_ambiguous_and_refused_is_not() {
        let lost = ask(server(&[b"$5\r\nhe"]).await).await.unwrap_err();
        assert!(matches!(lost, ClientError::Lost(_)) && !lost.never_sent());

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        assert!(ask(addr).await.unwrap_err().never_sent());
    }

    #[tokio::test]
    async fn silence_times_out_as_ambiguous() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let error = ask(listener.local_addr().unwrap()).await.unwrap_err();
        assert!(matches!(error, ClientError::Timeout) && !error.never_sent());
    }

    #[tokio::test]
    async fn garbage_is_malformed() {
        let error = ask(server(&[b"HTTP/1.1 400\r\n"]).await).await.unwrap_err();
        assert!(matches!(error, ClientError::Malformed(_)));
    }
}
