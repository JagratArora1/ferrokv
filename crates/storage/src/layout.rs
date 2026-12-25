//! Paths inside a data directory.

use std::path::{Path, PathBuf};

use ferrokv_raft::LogIndex;

use crate::segment::SegmentName;

/// `<root>/{LOCK, hardstate, wal/, snapshots/}`.
#[derive(Debug)]
pub(crate) struct Layout {
    pub(crate) root: PathBuf,
    pub(crate) lock: PathBuf,
    pub(crate) hard_state: PathBuf,
    pub(crate) wal: PathBuf,
    pub(crate) snapshots: PathBuf,
}

impl Layout {
    pub(crate) fn new(root: &Path) -> Self {
        Self {
            root: root.to_owned(),
            lock: root.join("LOCK"),
            hard_state: root.join("hardstate"),
            wal: root.join("wal"),
            snapshots: root.join("snapshots"),
        }
    }

    pub(crate) fn hard_state_tmp(&self) -> PathBuf {
        self.root.join("hardstate.tmp")
    }

    pub(crate) fn segment(&self, first_index: LogIndex) -> PathBuf {
        self.wal.join(SegmentName::new(first_index).to_string())
    }
}
