//! Reading a node's `RAFT.STATUS` reply.
//!
//! The reply is a flat array of alternating field names and values, all bulk
//! strings, such as `role`, `leader`, `term`, `3`. Unknown fields are ignored
//! so that the server can add more.

use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;

use ferrokv_server::resp::Frame;
use serde::Serialize;
use thiserror::Error;

/// A node's Raft role.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    /// Follows a leader, or waits for one.
    Follower,
    /// Asking whether an election could succeed.
    PreCandidate,
    /// Standing for election.
    Candidate,
    /// Leads its term.
    Leader,
}

impl FromStr for Role {
    type Err = StatusError;

    fn from_str(text: &str) -> Result<Self, StatusError> {
        match text {
            "follower" => Ok(Self::Follower),
            "precandidate" => Ok(Self::PreCandidate),
            "candidate" => Ok(Self::Candidate),
            "leader" => Ok(Self::Leader),
            _ => Err(StatusError::Invalid("role")),
        }
    }
}

impl fmt::Display for Role {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Follower => "follower",
            Self::PreCandidate => "precandidate",
            Self::Candidate => "candidate",
            Self::Leader => "leader",
        })
    }
}

/// One node's view of the cluster.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct NodeStatus {
    /// The node that answered.
    pub node_id: u64,
    /// Its role.
    pub role: Role,
    /// Its current term.
    pub term: u64,
    /// The leader it knows of, if any.
    pub leader: Option<u64>,
    /// Highest log index known to be committed.
    pub commit_index: u64,
    /// Highest log index applied to the key-value state.
    pub applied_index: u64,
    /// Last index in its log.
    pub last_index: u64,
    /// Last index covered by its snapshot.
    pub snapshot_index: u64,
    /// Voting members.
    pub voters: Vec<u64>,
    /// Members that replicate but do not vote.
    pub learners: Vec<u64>,
}

/// A `RAFT.STATUS` reply does not have the agreed shape.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum StatusError {
    /// Not a flat array of name and value strings.
    #[error("RAFT.STATUS reply is not a list of name and value strings")]
    Shape,
    /// A field is absent.
    #[error("RAFT.STATUS reply lacks `{0}`")]
    Missing(&'static str),
    /// A field's value cannot be read.
    #[error("RAFT.STATUS field `{0}` is invalid")]
    Invalid(&'static str),
}

impl NodeStatus {
    /// Reads a reply frame.
    ///
    /// # Errors
    ///
    /// Returns a [`StatusError`] if the reply lacks a field or has a bad value.
    pub fn from_frame(frame: &Frame) -> Result<Self, StatusError> {
        let args = frame.command_args().ok_or(StatusError::Shape)?;
        let (pairs, rest) = args.as_chunks::<2>();
        if !rest.is_empty() {
            return Err(StatusError::Shape);
        }
        let mut fields = BTreeMap::new();
        for [name, value] in pairs {
            let name = std::str::from_utf8(name).map_err(|_| StatusError::Shape)?;
            let value = std::str::from_utf8(value).map_err(|_| StatusError::Shape)?;
            fields.insert(name, value);
        }
        let text = |name| fields.get(name).copied().ok_or(StatusError::Missing(name));
        let number = |name| {
            text(name)?
                .parse::<u64>()
                .map_err(|_| StatusError::Invalid(name))
        };
        let ids = |name| {
            text(name)?
                .split(',')
                .filter(|id| !id.is_empty())
                .map(|id| id.trim().parse().map_err(|_| StatusError::Invalid(name)))
                .collect::<Result<Vec<u64>, _>>()
        };
        Ok(Self {
            node_id: number("node_id")?,
            role: text("role")?.parse()?,
            term: number("term")?,
            leader: Some(number("leader")?).filter(|&id| id != 0),
            commit_index: number("commit_index")?,
            applied_index: number("applied_index")?,
            last_index: number("last_index")?,
            snapshot_index: number("snapshot_index")?,
            voters: ids("voters")?,
            learners: ids("learners")?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const FIELDS: [(&str, &str); 10] = [
        ("node_id", "2"),
        ("role", "leader"),
        ("term", "7"),
        ("leader", "2"),
        ("commit_index", "41"),
        ("applied_index", "40"),
        ("last_index", "42"),
        ("snapshot_index", "10"),
        ("voters", "1,2,3"),
        ("learners", ""),
    ];

    fn reply(change: Option<(&str, Option<&str>)>) -> Frame {
        let mut args: Vec<String> = Vec::new();
        for (name, value) in FIELDS {
            let value = match change {
                Some((changed, None)) if changed == name => continue,
                Some((changed, Some(new))) if changed == name => new,
                _ => value,
            };
            args.extend([name.to_owned(), value.to_owned()]);
        }
        Frame::command(args)
    }

    #[test]
    fn reads_every_field() {
        let status = NodeStatus::from_frame(&reply(None)).unwrap();
        assert_eq!(status.node_id, 2);
        assert_eq!(status.role, Role::Leader);
        assert_eq!((status.term, status.leader), (7, Some(2)));
        assert_eq!((status.commit_index, status.applied_index), (41, 40));
        assert_eq!((status.last_index, status.snapshot_index), (42, 10));
        assert_eq!(status.voters, [1, 2, 3]);
        assert!(status.learners.is_empty());
    }

    #[test]
    fn leader_zero_means_unknown() {
        let status = NodeStatus::from_frame(&reply(Some(("leader", Some("0"))))).unwrap();
        assert_eq!(status.leader, None);
    }

    #[test]
    fn rejects_missing_and_invalid_fields() {
        for (name, _) in FIELDS {
            assert_eq!(
                NodeStatus::from_frame(&reply(Some((name, None)))),
                Err(StatusError::Missing(name))
            );
            assert_eq!(
                NodeStatus::from_frame(&reply(Some((name, Some("x"))))),
                Err(StatusError::Invalid(name))
            );
        }
        for frame in [
            Frame::Null,
            Frame::Error("ERR unknown command".into()),
            Frame::command(["role"]),
        ] {
            assert_eq!(NodeStatus::from_frame(&frame), Err(StatusError::Shape));
        }
    }
}
