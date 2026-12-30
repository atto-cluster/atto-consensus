//! Raft storage exposes only application checkpoints that have reached SQLite.
use super::*;
use raft::storage::{GetEntriesContext, RaftState};
use std::sync::{Arc, RwLock};

#[derive(Clone)]
pub(crate) struct Store {
    pub log: MemStorage,
    pub saved: Arc<RwLock<Snapshot>>,
}

impl Storage for Store {
    fn initial_state(&self) -> raft::Result<RaftState> {
        self.log.initial_state()
    }
    fn entries(
        &self, low: u64, high: u64, max: impl Into<Option<u64>>, ctx: GetEntriesContext,
    ) -> raft::Result<Vec<Entry>> {
        self.log.entries(low, high, max, ctx)
    }
    fn term(&self, index: u64) -> raft::Result<u64> {
        self.log.term(index)
    }
    fn first_index(&self) -> raft::Result<u64> {
        self.log.first_index()
    }
    fn last_index(&self) -> raft::Result<u64> {
        self.log.last_index()
    }
    fn snapshot(&self, min: u64, _to: u64) -> raft::Result<Snapshot> {
        let saved = self.saved.read().unwrap();
        if saved.is_empty() || saved.get_metadata().index < min {
            return Err(raft::Error::Store(raft::StorageError::SnapshotTemporarilyUnavailable));
        }
        Ok(saved.clone())
    }
}

pub type Validator = fn(u64, &[u8]) -> bool;

pub(crate) fn validate(s: &Snapshot, check: Option<Validator>) -> Result<()> {
    let m = s.get_metadata();
    let c = m.get_conf_state();
    if m.index == 0 || m.index >= i64::MAX as u64 || m.term == 0
        || c.voters != [1, 2, 3, 4, 5] || !c.learners.is_empty()
        || !c.voters_outgoing.is_empty() || !c.learners_next.is_empty() || c.auto_leave
        || s.data.is_empty() || s.data.len() > 65536
        || !check.is_some_and(|f| f(m.index, &s.data))
    {
        return Err("invalid checkpoint or unsupported membership".into());
    }
    Ok(())
}

pub(crate) fn persist(tx: &rusqlite::Transaction<'_>, snap: &Snapshot) -> Result<()> {
    tx.execute("INSERT OR REPLACE INTO checkpoint VALUES(1,?)", [snap.write_to_bytes()?])?;
    Ok(())
}

impl Voter {
    pub fn checkpoint_index(&self) -> u64 {
        self.node.raft.raft_log.store.saved.read().unwrap().get_metadata().index
    }

    pub fn checkpoint_data(&self) -> Result<(u64, Vec<u8>)> {
        if self.failed {
            return Err("voter needs recovery".into());
        }
        let s = self.node.raft.raft_log.store.saved.read().unwrap();
        Ok((s.get_metadata().index, s.data.to_vec()))
    }

    /// Supply the complete application image at the flushed commit index.
    /// Never discard a locally accepted but uncommitted suffix.
    pub fn checkpoint(&mut self, index: u64, image: Vec<u8>) -> Result<()> {
        let store = self.node.raft.raft_log.store.clone();
        let hs = store.log.rl().hard_state().clone();
        if self.failed || self.node.has_ready() || index != hs.commit || index <= self.checkpoint_index() {
            return Err("checkpoint must match the flushed commit".into());
        }
        let mut snap = store.log.snapshot(index, 0)?;
        snap.data = image.into();
        validate(&snap, self.validator)?;
        let mut tail = Vec::new();
        {
            let mut stmt = self.db.prepare("SELECT body FROM log WHERE idx>? ORDER BY idx")?;
            let mut rows = stmt.query([index])?;
            while let Some(row) = rows.next()? {
                tail.push(Entry::parse_from_bytes(&row.get::<_, Vec<u8>>(0)?)?);
            }
        }
        self.failed = true;
        let tx = self.db.transaction()?;
        persist(&tx, &snap)?;
        tx.execute("DELETE FROM log WHERE idx<=?", [index])?;
        tx.commit()?;
        {
            let mut core = store.log.wl();
            core.apply_snapshot(snap.clone())?;
            core.append(&tail)?;
            core.set_hardstate(hs);
        }
        *store.saved.write().unwrap() = snap;
        self.failed = false;
        Ok(())
    }

    pub fn report_transfer(&mut self, to: u64, success: bool) {
        use raft::SnapshotStatus;
        self.node.report_snapshot(to, if success { SnapshotStatus::Finish } else { SnapshotStatus::Failure });
    }
}
