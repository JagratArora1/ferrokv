//! [`Control`] over a real cluster run by the chaos harness.

use ferrokv_chaos::cluster::{ChaosCluster, ClusterError, NodeView};
use ferrokv_chaos::links::LinkTable;
use ferrokv_chaos::process::{ProcessError, ProcessState};

use crate::control::{Control, ControlError, NodeSnapshot, PartitionRequest, Snapshot};

/// A [`ChaosCluster`] that the dashboard drives.
#[derive(Debug)]
pub struct ClusterControl(ChaosCluster);

impl ClusterControl {
    /// Takes over a running cluster.
    #[must_use]
    pub fn new(cluster: ChaosCluster) -> Self {
        Self(cluster)
    }

    /// Kills every node, for a clean exit even while pages are still
    /// connected.
    pub fn shut_down(&self) {
        for index in 0..self.0.len() {
            if let Err(error) = self.0.kill(index) {
                tracing::error!(%error, "node may still be running");
            }
        }
    }

    fn index(&self, id: u64) -> Result<usize, ControlError> {
        index_of(id, self.0.len())
    }
}

impl Control for ClusterControl {
    async fn snapshot(&self) -> Snapshot {
        let views = self.0.view().await;
        let nodes = views
            .into_iter()
            .zip(self.0.client_addrs())
            .map(|(view, addr)| describe(view, addr.to_string()))
            .collect();
        Snapshot {
            nodes,
            cuts: cuts(&self.0.links()),
        }
    }

    fn kill(&self, id: u64) -> Result<(), ControlError> {
        if self.0.kill(self.index(id)?).map_err(failed)? {
            Ok(())
        } else {
            Err(ControlError::Conflict(format!("node {id} is not running")))
        }
    }

    fn restart(&self, id: u64) -> Result<(), ControlError> {
        self.0.restart(self.index(id)?).map_err(failed)
    }

    fn partition(&self, request: &PartitionRequest) -> Result<(), ControlError> {
        let mut links = self.0.links();
        cut(&mut links, request)?;
        self.0.update_links(|current| *current = links);
        Ok(())
    }

    fn heal(&self) {
        self.0.update_links(LinkTable::heal);
    }
}

fn failed(error: ClusterError) -> ControlError {
    match error {
        ClusterError::Process(error @ ProcessError::AlreadyRunning { .. }) => {
            ControlError::Conflict(error.to_string())
        }
        error => ControlError::Failed(error.to_string()),
    }
}

/// Node ids start at 1, indexes at 0.
fn index_of(id: u64, nodes: usize) -> Result<usize, ControlError> {
    usize::try_from(id)
        .ok()
        .and_then(|id| id.checked_sub(1))
        .filter(|&index| index < nodes)
        .ok_or(ControlError::NoSuchNode(id))
}

/// Applies a partition request, or leaves `links` in an unspecified state and
/// returns why it is invalid.
fn cut(links: &mut LinkTable, request: &PartitionRequest) -> Result<(), ControlError> {
    let n = links.len();
    match request {
        PartitionRequest::Isolate(id) => links.isolate(index_of(*id, n)?),
        PartitionRequest::OneWay { from, to } => {
            if from == to {
                return Err(ControlError::Invalid("a node always reaches itself"));
            }
            links.set(index_of(*from, n)?, index_of(*to, n)?, false);
        }
        PartitionRequest::Groups(groups) => {
            let mut seen = vec![false; n];
            let mut indexes = Vec::with_capacity(groups.len());
            for group in groups {
                let mut members = Vec::with_capacity(group.len());
                for &id in group {
                    let index = index_of(id, n)?;
                    if std::mem::replace(&mut seen[index], true) {
                        return Err(ControlError::Invalid("a node may be in one group only"));
                    }
                    members.push(index);
                }
                indexes.push(members);
            }
            let groups: Vec<&[usize]> = indexes.iter().map(Vec::as_slice).collect();
            links.partition(&groups);
        }
    }
    Ok(())
}

fn cuts(links: &LinkTable) -> Vec<[u64; 2]> {
    let mut cuts = Vec::new();
    for (from, from_id) in (0..links.len()).zip(1u64..) {
        for (to, to_id) in (0..links.len()).zip(1u64..) {
            if !links.allows(from, to) {
                cuts.push([from_id, to_id]);
            }
        }
    }
    cuts
}

fn describe(view: NodeView, client_addr: String) -> NodeSnapshot {
    let base = NodeSnapshot {
        id: view.id,
        up: view.process == ProcessState::Up,
        crashed: matches!(view.process, ProcessState::Crashed(_)),
        client_addr,
        ..NodeSnapshot::default()
    };
    let Some(status) = view.status else {
        return base;
    };
    NodeSnapshot {
        role: Some(status.role.to_string()),
        term: Some(status.term),
        leader: status.leader,
        commit_index: Some(status.commit_index),
        applied_index: Some(status.applied_index),
        log_len: Some(status.last_index.saturating_sub(status.snapshot_index)),
        ..base
    }
}

#[cfg(test)]
mod tests {
    use ferrokv_chaos::status::{NodeStatus, Role};

    use super::*;

    #[test]
    fn requests_cut_the_right_links() {
        let mut links = LinkTable::new(3);
        cut(&mut links, &PartitionRequest::Isolate(3)).unwrap();
        assert_eq!(cuts(&links), [[1, 3], [2, 3], [3, 1], [3, 2]]);
        links.heal();
        cut(&mut links, &PartitionRequest::OneWay { from: 1, to: 2 }).unwrap();
        assert_eq!(cuts(&links), [[1, 2]]);
        let groups = PartitionRequest::Groups(vec![vec![1, 2], vec![3]]);
        cut(&mut links, &groups).unwrap();
        assert_eq!(cuts(&links), [[1, 3], [2, 3], [3, 1], [3, 2]]);
    }

    #[test]
    fn invalid_requests_are_refused() {
        let refused = |request| cut(&mut LinkTable::new(3), &request).unwrap_err();
        for id in [0, 4, u64::MAX] {
            let error = refused(PartitionRequest::Isolate(id));
            assert!(matches!(error, ControlError::NoSuchNode(_)));
        }
        for request in [
            PartitionRequest::OneWay { from: 2, to: 2 },
            PartitionRequest::Groups(vec![vec![1, 2], vec![2, 3]]),
        ] {
            assert!(matches!(refused(request), ControlError::Invalid(_)));
        }
    }

    #[test]
    fn log_length_excludes_the_snapshot() {
        let status = NodeStatus {
            node_id: 1,
            role: Role::Leader,
            term: 3,
            leader: Some(1),
            commit_index: 41,
            applied_index: 40,
            last_index: 42,
            snapshot_index: 30,
            voters: vec![1],
            learners: vec![],
        };
        let view = NodeView {
            id: 1,
            process: ProcessState::Up,
            status: Some(status),
        };
        let node = describe(view, "127.0.0.1:7001".into());
        assert_eq!(node.role.as_deref(), Some("leader"));
        assert_eq!((node.log_len, node.commit_index), (Some(12), Some(41)));
        assert!(node.up && !node.crashed);
    }
}
