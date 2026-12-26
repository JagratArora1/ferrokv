//! Authentication between nodes, with a secret that all nodes share.
//!
//! Without a secret, whoever reaches the peer port can inject Raft messages.
//! With one, both ends of a connection prove that they know it before either
//! acts on anything the other sent:
//!
//! 1. The accepting node sends a [`Challenge`] with a random nonce.
//! 2. The dialing node answers with a [`Hello`], a nonce of its own and
//!    `HMAC-SHA-256(secret, "dialer", challenge, hello)`.
//! 3. The accepting node answers with the same under the label "acceptor".
//!
//! The nonces make recorded proofs worthless, the labels stop a proof from
//! being sent back to its author, and the `Hello` names both nodes, so that it
//! cannot be passed on to a third one.
//!
//! Every later frame ends with a tag, keyed with the same function under the
//! label "session", over the frame's number and content. Somebody on the path
//! can thus end a connection, but not change, repeat, reorder or leave out a
//! frame unnoticed.
//!
//! What this does not do: nothing is encrypted, and the secret proves
//! membership, not identity, so one stolen secret opens the whole cluster.

use std::fmt;
use std::fs::File;
use std::io::{self, Read};
use std::path::{Path, PathBuf};

use hmac::{Hmac, KeyInit, Mac};
use serde::Serialize;
use sha2::Sha256;
use thiserror::Error;

use crate::peer::{Challenge, Hello};

/// Length of the nonces in the handshake.
pub const NONCE_LEN: usize = 32;

/// Length of a proof or frame tag: a whole SHA-256 output.
pub const TAG_LEN: usize = 32;

/// Shortest secret. An eavesdropper can test guesses against a recorded
/// handshake, so the secret must be random, not a password.
pub const MIN_SECRET_LEN: usize = 32;

/// Largest secret file, so that a wrong path does not read a huge file.
const MAX_SECRET_LEN: usize = 4096;

type Tag = [u8; TAG_LEN];

/// The secret cannot be used.
#[derive(Debug, Error)]
pub enum SecretError {
    /// The file cannot be read.
    #[error("cannot read the peer secret from {path}: {source}", path = .path.display())]
    Read {
        /// The file.
        path: PathBuf,
        /// Why it failed.
        source: io::Error,
    },
    /// Too short or too long.
    #[error("the peer secret must have {MIN_SECRET_LEN} to {MAX_SECRET_LEN} bytes")]
    Length,
}

/// The secret that all nodes of a cluster share.
#[derive(Clone)]
pub struct PeerSecret(Hmac<Sha256>);

impl fmt::Debug for PeerSecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("PeerSecret(..)")
    }
}

impl PeerSecret {
    /// Uses `secret` as the key.
    ///
    /// # Errors
    ///
    /// Returns an error if the length is out of range.
    pub fn new(secret: &[u8]) -> Result<Self, SecretError> {
        if !(MIN_SECRET_LEN..=MAX_SECRET_LEN).contains(&secret.len()) {
            return Err(SecretError::Length);
        }
        Ok(Self(keyed(secret)))
    }

    /// Reads the secret from a file. White space around it does not count, so
    /// a final newline does no harm. Warns if other users can read the file.
    ///
    /// # Errors
    ///
    /// Returns an error if the file cannot be read or the length is out of
    /// range.
    pub fn read(path: &Path) -> Result<Self, SecretError> {
        let failed = |source| SecretError::Read {
            path: path.to_owned(),
            source,
        };
        let file = File::open(path).map_err(failed)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = file.metadata().map_err(failed)?.permissions().mode();
            if mode & 0o077 != 0 {
                tracing::warn!(
                    path = %path.display(),
                    "other users may access the peer secret; restrict it with chmod 600"
                );
            }
        }
        let mut secret = Vec::new();
        file.take(MAX_SECRET_LEN as u64 + 1)
            .read_to_end(&mut secret)
            .map_err(failed)?;
        if secret.len() > MAX_SECRET_LEN {
            return Err(SecretError::Length);
        }
        Self::new(secret.trim_ascii())
    }

    /// The proof of the node that dialed.
    pub(crate) fn dialer_proof(&self, challenge: &Challenge, hello: &Hello) -> Tag {
        self.derive("dialer", challenge, hello)
            .finalize()
            .into_bytes()
            .into()
    }

    /// Whether `proof` is the [`Self::dialer_proof`]. Takes the same time
    /// wherever the two differ, like all comparisons here.
    pub(crate) fn is_dialer(&self, challenge: &Challenge, hello: &Hello, proof: &Tag) -> bool {
        self.derive("dialer", challenge, hello)
            .verify_slice(proof)
            .is_ok()
    }

    /// The proof of the node that accepted.
    pub(crate) fn acceptor_proof(&self, challenge: &Challenge, hello: &Hello) -> Tag {
        self.derive("acceptor", challenge, hello)
            .finalize()
            .into_bytes()
            .into()
    }

    /// Whether `proof` is the [`Self::acceptor_proof`].
    pub(crate) fn is_acceptor(&self, challenge: &Challenge, hello: &Hello, proof: &Tag) -> bool {
        self.derive("acceptor", challenge, hello)
            .verify_slice(proof)
            .is_ok()
    }

    /// The tags of the frames that follow this handshake.
    pub(crate) fn session(&self, challenge: &Challenge, hello: &Hello) -> FrameTags {
        let key = self.derive("session", challenge, hello);
        FrameTags {
            key: keyed(&key.finalize().into_bytes()),
            next: 0,
        }
    }

    fn derive(&self, label: &str, challenge: &Challenge, hello: &Hello) -> Hmac<Sha256> {
        #[derive(Serialize)]
        struct Transcript<'a>(&'a str, &'a Challenge, &'a Hello);

        // postcard writes the length of every string, so two different
        // transcripts never have the same bytes.
        let transcript = postcard::to_stdvec(&Transcript(label, challenge, hello))
            .expect("plain structs in memory can always be encoded");
        self.0.clone().chain_update(transcript)
    }
}

fn keyed(key: &[u8]) -> Hmac<Sha256> {
    Hmac::new_from_slice(key).expect("HMAC takes keys of any length")
}

/// Adds or checks the tags of one connection's frames.
pub(crate) struct FrameTags {
    key: Hmac<Sha256>,
    /// Number of the next frame.
    next: u64,
}

impl FrameTags {
    /// Appends the tag to the next frame.
    pub fn seal(&mut self, frame: &mut Vec<u8>) {
        let tag = self.advance(frame).finalize().into_bytes();
        frame.extend_from_slice(&tag);
    }

    /// The content of the next frame, or `None` if it is not what the peer
    /// sent at this position. The connection is of no use after that.
    pub fn open<'a>(&mut self, sealed: &'a [u8]) -> Option<&'a [u8]> {
        let (frame, tag) = sealed.split_last_chunk::<TAG_LEN>()?;
        self.advance(frame).verify_slice(tag).ok()?;
        Some(frame)
    }

    fn advance(&mut self, frame: &[u8]) -> Hmac<Sha256> {
        let number = self.next;
        self.next += 1;
        self.key
            .clone()
            .chain_update(number.to_be_bytes())
            .chain_update(frame)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn secret(byte: u8) -> PeerSecret {
        PeerSecret::new(&[byte; MIN_SECRET_LEN]).unwrap()
    }

    fn transcript() -> (Challenge, Hello) {
        let challenge = Challenge {
            protocol_version: 2,
            has_secret: true,
            nonce: [1; NONCE_LEN],
        };
        let hello = Hello {
            cluster_id: "c".into(),
            node_id: 1,
            to: 2,
            protocol_version: 2,
            client_addr: "h:1".into(),
            nonce: [2; NONCE_LEN],
        };
        (challenge, hello)
    }

    #[test]
    fn a_proof_covers_the_whole_handshake() {
        let (challenge, hello) = transcript();
        let proof = secret(1).dialer_proof(&challenge, &hello);
        assert!(secret(1).is_dialer(&challenge, &hello, &proof));
        assert!(!secret(2).is_dialer(&challenge, &hello, &proof));
        assert!(!secret(1).is_acceptor(&challenge, &hello, &proof));

        let mut other = challenge.clone();
        other.nonce[31] ^= 1;
        assert!(!secret(1).is_dialer(&other, &hello, &proof));
        let changes: [fn(&mut Hello); 6] = [
            |h| h.cluster_id.push('x'),
            |h| h.node_id += 1,
            |h| h.to += 1,
            |h| h.protocol_version += 1,
            |h| h.client_addr.push('0'),
            |h| h.nonce[0] ^= 1,
        ];
        for (i, change) in changes.into_iter().enumerate() {
            let mut other = hello.clone();
            change(&mut other);
            assert!(!secret(1).is_dialer(&challenge, &other, &proof), "{i}");
        }
    }

    #[test]
    fn frames_open_only_unchanged_and_in_order() {
        let (challenge, hello) = transcript();
        let session = || secret(1).session(&challenge, &hello);
        let mut sender = session();
        let sealed: Vec<Vec<u8>> = [&b"one"[..], b"", b"three"]
            .into_iter()
            .map(|frame| {
                let mut frame = frame.to_vec();
                sender.seal(&mut frame);
                frame
            })
            .collect();

        let mut receiver = session();
        assert_eq!(receiver.open(&sealed[0]), Some(&b"one"[..]));
        assert_eq!(receiver.open(&sealed[1]), Some(&b""[..]));
        assert_eq!(receiver.open(&sealed[2]), Some(&b"three"[..]));

        // Skipped.
        assert_eq!(session().open(&sealed[1]), None);
        // Repeated.
        let mut receiver = session();
        assert!(receiver.open(&sealed[0]).is_some());
        assert_eq!(receiver.open(&sealed[0]), None);
        // Every single bit counts.
        for bit in 0..sealed[0].len() * 8 {
            let mut changed = sealed[0].clone();
            changed[bit / 8] ^= 1 << (bit % 8);
            assert_eq!(session().open(&changed), None, "bit {bit}");
        }
        // Cut short, down to nothing.
        for len in 0..sealed[0].len() {
            assert_eq!(session().open(&sealed[0][..len]), None, "length {len}");
        }
        // From another connection.
        let mut other = hello.clone();
        other.nonce[0] ^= 1;
        let mut other = secret(1).session(&challenge, &other);
        assert_eq!(other.open(&sealed[0]), None);
    }

    #[test]
    fn secrets_come_from_files() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("secret");
        let (challenge, hello) = transcript();
        let key = [b'k'; MIN_SECRET_LEN];
        let proof = PeerSecret::new(&key)
            .unwrap()
            .dialer_proof(&challenge, &hello);
        for end in ["", "\n", "\r\n"] {
            std::fs::write(&path, [&key[..], end.as_bytes()].concat()).unwrap();
            let secret = PeerSecret::read(&path).unwrap();
            assert!(secret.is_dialer(&challenge, &hello, &proof));
            assert_eq!(format!("{secret:?}"), "PeerSecret(..)");
        }

        let padded = [&key[1..], &b"\n\n\n"[..]].concat();
        for bad in [padded, vec![b'k'; MAX_SECRET_LEN + 1], vec![]] {
            std::fs::write(&path, bad).unwrap();
            assert!(matches!(PeerSecret::read(&path), Err(SecretError::Length)));
        }
        let missing = PeerSecret::read(&dir.path().join("missing"));
        assert!(matches!(missing, Err(SecretError::Read { .. })));
    }
}
