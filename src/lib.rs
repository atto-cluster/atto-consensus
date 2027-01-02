//! Raft group of five voters, fixed unless opened with `open_members`. One local
//! database per voter. Transport must authenticate each source ID before step.
//! Application checkpoints are opt-in.
mod checkpoint;
mod members;
pub use members::{Members, MAX_VOTERS};
use checkpoint::{Store, Validator};
use raft::{Storage, prelude::Snapshot};
use rusqlite::OptionalExtension;
use protobuf::Message as Codec;
pub use raft::prelude::Message;
use raft::{
    prelude::{Entry, HardState},
    storage::MemStorage,
    Config, RawNode, StateRole,
};
use rusqlite::{params, Connection};
use std::path::Path;
pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
pub struct Voter {
    node: RawNode<Store>,
    validator: Option<Validator>,
    db: Connection,
    failed: bool,
    /// The group is voters 1 to 5 for good.
    fixed: bool,
    /// A term, and the calls of `steer` in it since a member that lacks the last
    /// change was heard.
    silent: (u64, u32),
    ticks: u64,
    /// The tick when this leader last knew that a member answers.
    heard: std::collections::BTreeMap<u64, u64>,
}
impl Voter {
    pub fn open(id: u64, path: &Path) -> Result<Self> {
        Self::open_with(id, path, None)
    }
    pub fn open_with(id: u64, path: &Path, validator: Option<Validator>) -> Result<Self> {
        Self::open_scoped(id, path, validator, None)
    }

    /// A paired store is permanently tagged. Do not reinterpret an existing
    /// single-group database as a shard, even if the voter number matches.
    pub fn open_scoped(id: u64, path: &Path, validator: Option<Validator>, group: Option<u16>) -> Result<Self> {
        Self::open_bound(id, path, validator, group, None, true)
    }

    /// A split deployment binds its database to the ordered public credentials
    /// of both groups. Addresses may change, identities may not.
    pub fn open_split(id: u64, path: &Path, validator: Option<Validator>, group: u16,
                      pins: &[Vec<u8>]) -> Result<Self> {
        // Two CAs, two sets of eight roles and five or ten export readers.
        if !matches!(pins.len(), 23 | 28) || pins.iter().enumerate().any(|(i, p)|
            p.is_empty() || p.len() > 16384 || pins[..i].contains(p)) {
            return Err("invalid split identity set".into());
        }
        let mut binding = Vec::new();
        for p in pins {
            binding.extend((p.len() as u32).to_be_bytes());
            binding.extend(p);
        }
        Self::open_bound(id, path, validator, Some(group), Some(binding), true)
    }

    /// A canonical database cannot be reopened as numeric, paired or split.
    pub fn open_keyed(id:u64,path:&Path,group:u8,fingerprint:[u8;32])->Result<Self> {
        let mut binding=vec![group];
        binding.extend(fingerprint);
        Self::open_bound(id,path,Some(|index,data| oaid::Book::restore(index,data).is_some()),
            None,Some(binding),true)
    }

    fn open_bound(id: u64, path: &Path, validator: Option<Validator>, group: Option<u16>,
                  binding: Option<Vec<u8>>, fixed: bool) -> Result<Self> {
        if group.is_some_and(|g| g > 1) { return Err("unknown group".into()); }
        if !members::FIRST.contains(&id) && (fixed || !(1..=i64::MAX as u64).contains(&id)) {
            return Err("invalid voter".into());
        }
        let db = Connection::open(path)?;
        // A vote must survive power loss. On macOS an ordinary fsync can leave it in
        // the drive cache; fullfsync flushes that too. Other systems ignore it.
        // With a write-ahead log, a commit takes one sync instead of several.
        db.execute_batch("PRAGMA locking_mode=EXCLUSIVE; PRAGMA fullfsync=ON;")?;
        let mode: String = db.query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))?;
        if mode != "wal" { return Err("this filesystem cannot hold a voter".into()); }
        db.execute_batch(
            "PRAGMA synchronous=FULL;
 CREATE TABLE IF NOT EXISTS routing(k INTEGER PRIMARY KEY CHECK(k=1),layout TEXT NOT NULL);
 CREATE TABLE IF NOT EXISTS local(id INTEGER PRIMARY KEY,hard BLOB NOT NULL);
 CREATE TABLE IF NOT EXISTS checkpoint(id INTEGER PRIMARY KEY CHECK(id=1),body BLOB NOT NULL);
 CREATE TABLE IF NOT EXISTS log(idx INTEGER PRIMARY KEY,body BLOB NOT NULL);",
        )?;
        let required = match group {
            None if binding.is_some() => "keyed:1".to_owned(),
            None => "single".to_owned(),
            Some(g) if binding.is_some() => format!("split:1:{g}"),
            Some(g) => format!("v1:4096:2:{g}"),
        };
        let layout: Option<String> = db.query_row("SELECT layout FROM routing WHERE k=1", [], |r| r.get(0)).optional()?;
        if let Some(saved) = layout {
            if saved != required && (fixed || saved != members::LAYOUT) { return Err("wrong durable shard".into()); }
        } else {
            let occupied: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM local)", [], |r| r.get(0))?;
            if occupied && (group.is_some() || binding.is_some()) { return Err("explicit migration required".into()); }
            let tx = db.unchecked_transaction()?;
            let first = members::FIRST.contains(&id);
            let layout = if first { required.as_str() } else { members::LAYOUT };
            tx.execute("INSERT INTO routing VALUES(1,?)", [layout])?;
            if let Some(bytes) = &binding {
                tx.execute_batch("CREATE TABLE split_identity(k INTEGER PRIMARY KEY CHECK(k=1), pins BLOB NOT NULL);")?;
                tx.execute("INSERT INTO split_identity VALUES(1,?)", [bytes])?;
            }
            tx.commit()?;
        }
        if let Some(expected) = binding {
            let saved: Vec<u8> = db.query_row("SELECT pins FROM split_identity WHERE k=1", [], |r| r.get(0))?;
            if saved != expected { return Err("wrong split identities".into()); }
        }
        db.execute(
            "INSERT INTO local SELECT ?,X'' WHERE NOT EXISTS(SELECT 1 FROM local)",
            [id],
        )?;
        let hard: Vec<u8> =
            db.query_row("SELECT hard FROM local WHERE id=?", [id], |r| r.get(0))?;
        let state = HardState::parse_from_bytes(&hard)?;
        let saved = db.query_row("SELECT body FROM checkpoint WHERE id=1", [], |r| r.get::<_, Vec<u8>>(0))
            .optional()?.map(|b| Snapshot::parse_from_bytes(&b)).transpose()?;
        let applied = saved.as_ref().map_or(0, |s| s.get_metadata().index);
        let storage = MemStorage::new_with_conf_state((members::FIRST.to_vec(), vec![]));
        {
            let mut core = storage.wl();
            if let Some(s) = &saved {
                checkpoint::validate(s, validator, fixed)?;
                if applied > state.commit || s.get_metadata().term > state.term {
                    return Err("checkpoint ahead of durable state".into());
                }
                core.apply_snapshot(s.clone())?;
            }
            let mut stmt = db.prepare("SELECT idx,body FROM log ORDER BY idx")?;
            let mut rows = stmt.query([])?;
            let mut last = applied;
            while let Some(row) = rows.next()? {
                let e = Entry::parse_from_bytes(&row.get::<_, Vec<u8>>(1)?)?;
                if e.index != last + 1 || row.get::<_, u64>(0)? != e.index {
                    return Err("invalid log sequence".into());
                }
                last = e.index;
                core.append(&[e])?;
            }
            if state.commit > last {
                return Err("missing committed log".into());
            }
            core.set_hardstate(state);
        }
        let storage = Store { log: storage, saved: std::sync::Arc::new(std::sync::RwLock::new(saved.unwrap_or_default())) };
        let cfg = Config {
            applied,
            id,
            election_tick: 10,
            heartbeat_tick: 1,
            check_quorum: true,
            pre_vote: true,
            max_size_per_msg: 65536,
            max_inflight_msgs: 64,
            max_uncommitted_size: 1048576,
            ..Default::default()
        };
        let logger = slog::Logger::root(slog::Discard, slog::o!());
        Ok(Self {
            node: RawNode::new(&cfg, storage, &logger)?,
            db,
            validator,
            failed: false,
            fixed,
            silent: (0, 0),
            ticks: 0,
            heard: Default::default(),
        })
    }
    pub fn can_checkpoint(&self) -> bool { !self.failed && !self.node.has_ready() }
    pub fn term(&self) -> u64 {
        self.node.raft.term
    }
    pub fn entry_term(&self, index: u64) -> Result<u64> {
        if self.failed { return Err("voter needs recovery".into()); }
        Ok(self.node.raft.raft_log.store.term(index)?)
    }
    pub fn last_index(&self) -> u64 {
        self.node.raft.raft_log.last_index()
    }
    pub fn unreachable(&mut self, peer: u64) {
        self.node.report_unreachable(peer);
    }
    pub fn tick(&mut self) {
        self.listen();
        self.node.tick();
    }
    pub fn leader(&self) -> bool {
        !self.failed && self.node.raft.state == StateRole::Leader
    }
    /// Starts a transfer, never an ownership grant. The destination must
    /// still win election and commit its own assignment.
    pub fn transfer(&mut self, epoch: u64, target: u64) -> bool {
        if !self.leader() || epoch != self.term() || target == self.node.raft.id
            || !self.node.raft.prs().conf().voters().contains(target) || self.node.raft.lead_transferee.is_some() {
            return false;
        }
        self.node.transfer_leader(target);
        true
    }
    pub fn draining(&self) -> bool { self.node.raft.lead_transferee.is_some() }

    pub fn campaign(&mut self) -> Result<()> {
        self.node.campaign()?;
        Ok(())
    }
    pub fn step(&mut self, from: u64, msg: Message) -> Result<()> {
        if self.failed
            || from != msg.from
            || from == self.node.raft.id
            || from == 0
            || (self.fixed && !members::FIRST.contains(&from))
            || msg.to != self.node.raft.id
            || msg.has_snapshot() != (msg.get_msg_type() == raft::prelude::MessageType::MsgSnapshot)
        {
            return Err("invalid peer or unsupported snapshot".into());
        }
        if msg.has_snapshot() {
            checkpoint::validate(msg.get_snapshot(), self.validator, self.fixed)?;
            if msg.get_snapshot().get_metadata().term > msg.term {
                return Err("snapshot term ahead of leader".into());
            }
        }
        match self.node.step(msg) {
            // A late answer from a member that has left.
            Err(raft::Error::StepPeerNotFound) if !self.fixed => Ok(()),
            result => Ok(result?),
        }
    }
    pub fn propose(&mut self, data: Vec<u8>) -> Result<()> {
        if !self.leader() || data.is_empty() || data.len() > 4096 {
            return Err("not leader or invalid command".into());
        }
        self.node.propose(vec![], data)?;
        Ok(())
    }
    /// Let writes wait for the next sync, or not. Only a commit index may wait:
    /// after a power loss the voter has an older one and learns it again from
    /// the leader. Later synced writes also save the ones that waited.
    fn lazy(&self, yes: bool) -> Result<()> {
        Ok(self.db.execute_batch(if yes {
            "PRAGMA synchronous=NORMAL;"
        } else {
            "PRAGMA synchronous=FULL;"
        })?)
    }
    /// Flush before releasing any network messages. On error discard this instance.
    pub fn flush(&mut self) -> Result<Vec<Message>> {
        if self.failed {
            return Err("voter needs recovery".into());
        }
        self.failed = true;
        let mut out = vec![];
        while self.node.has_ready() {
            let mut ready = self.node.ready();
            let installing = !ready.snapshot().is_empty();
            let storage = self.node.raft.raft_log.store.clone();
            // False only if nothing but the commit index changed.
            let wait = !ready.must_sync();
            if wait { self.lazy(true)?; }
            let tx = self.db.transaction()?;
            if installing {
                let snap = ready.snapshot();
                checkpoint::validate(snap, self.validator, self.fixed)?;
                if !ready.hs().is_some_and(|hs| hs.commit >= snap.get_metadata().index) {
                    return Err("missing snapshot commit".into());
                }
                checkpoint::persist(&tx, snap)?;
                tx.execute("DELETE FROM log", [])?;
            }
            let changed = ready.entries().iter().any(members::is_change)
                || (installing && !members::valid(ready.snapshot().get_metadata().get_conf_state(), true));
            if changed {
                if self.fixed { return Err("unsupported membership change".into()); }
                tx.execute("UPDATE routing SET layout=?", [members::LAYOUT])?;
            }
            if let Some(first) = ready.entries().first() {
                tx.execute("DELETE FROM log WHERE idx>=?", [first.index])?;
                for e in ready.entries() {
                    tx.execute(
                        "INSERT INTO log VALUES(?,?)",
                        params![e.index, e.write_to_bytes()?],
                    )?;
                }
            }
            if let Some(h) = ready.hs() {
                tx.execute("UPDATE local SET hard=?", [h.write_to_bytes()?])?;
            }
            tx.commit()?;
            if wait { self.lazy(false)?; }
            {
                let mut core = storage.log.wl();
                if installing {
                    core.apply_snapshot(ready.snapshot().clone())?;
                    *storage.saved.write().unwrap() = ready.snapshot().clone();
                }
                core.append(ready.entries())?;
                if let Some(h) = ready.hs() {
                    core.set_hardstate(h.clone());
                }
            }
            out.extend(ready.take_messages());
            out.extend(ready.take_persisted_messages());
            self.apply_changes(&ready.take_committed_entries())?;
            let mut light = self.node.advance(ready);
            if let Some(commit) = light.commit_index() {
                let mut core = storage.log.wl();
                let mut hs = core.hard_state().clone();
                hs.commit = commit;
                self.lazy(true)?;
                self.db
                    .execute("UPDATE local SET hard=?", [hs.write_to_bytes()?])?;
                self.lazy(false)?;
                core.set_hardstate(hs);
            }
            out.extend(light.take_messages());
            self.apply_changes(&light.take_committed_entries())?;
            self.node.advance_apply();
        }
        self.failed = false;
        Ok(out)
    }
    /// Consumers must checkpoint last applied index atomically with their effects.
    pub fn committed(&self, after: u64) -> Result<Vec<(u64, Vec<u8>)>> {
        if self.failed {
            return Err("voter needs recovery".into());
        }
        if after < self.checkpoint_index() {
            return Err("restore checkpoint before replay".into());
        }
        let end = self.node.raft.raft_log.store.log.rl().hard_state().commit;
        let mut stmt = self
            .db
            .prepare("SELECT body FROM log WHERE idx>? AND idx<=? ORDER BY idx LIMIT 256")?;
        let mut rows = stmt.query(params![after, end])?;
        let mut out = vec![];
        while let Some(r) = rows.next()? {
            let e = Entry::parse_from_bytes(&r.get::<_, Vec<u8>>(0)?)?;
            // A change of members is not a command.
            let data = if members::is_change(&e) { vec![] } else { e.data.to_vec() };
            out.push((e.index, data));
        }
        Ok(out)
    }
}

pub mod client;
pub mod oaid;
pub mod oaid_client;

#[test]
fn canonical_store_binds_scope_and_group() {
    let dir=tempfile::tempdir().unwrap();
    let file=dir.path().join("raft.db");
    drop(Voter::open_keyed(1,&file,0,[1;32]).unwrap());
    assert!(Voter::open_keyed(1,&file,1,[1;32]).is_err());
    assert!(Voter::open_keyed(1,&file,0,[2;32]).is_err());
    assert!(Voter::open(1,&file).is_err());
    drop(Voter::open_keyed(1,&file,0,[1;32]).unwrap());
}

#[test]
fn split_store_rejects_rebinding_and_mode_changes() {
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("raft.db");
    let mut pins: Vec<_> = (0u8..23).map(|n| vec![n]).collect();
    drop(Voter::open_split(1, &file, None, 0, &pins).unwrap());
    assert!(Voter::open_scoped(1, &file, None, Some(0)).is_err());
    assert!(Voter::open_split(1, &file, None, 1, &pins).is_err());
    pins.swap(1, 2);
    assert!(Voter::open_split(1, &file, None, 0, &pins).is_err());
    pins.swap(1, 2);
    drop(Voter::open_split(1, &file, None, 0, &pins).unwrap());
    let mut both = pins.clone();
    both.extend((23u8..28).map(|n| vec![n]));
    assert!(Voter::open_split(1, &file, None, 0, &both).is_err());
    let fresh = root.path().join("mobile.db");
    drop(Voter::open_split(1, &fresh, None, 0, &both).unwrap());
    assert!(Voter::open_split(1, &fresh, None, 0, &pins).is_err());
    both.swap(23,27);
    assert!(Voter::open_split(1, &fresh, None, 0, &both).is_err());
    pins[22] = pins[0].clone();
    assert!(Voter::open_split(1, &file, None, 0, &pins).is_err());
}

#[cfg(test)]
fn settings(voter: &Voter) -> (String, i64, i64) {
    let number = |name| voter.db.pragma_query_value(None, name, |r| r.get(0)).unwrap();
    let mode = voter.db.pragma_query_value(None, "journal_mode", |r| r.get(0)).unwrap();
    (mode, number("synchronous"), number("fullfsync"))
}

#[test]
fn a_voter_asks_for_a_full_disk_flush() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("1");
    // Files from before the write-ahead log are converted.
    rusqlite::Connection::open(&file).unwrap()
        .execute_batch("PRAGMA journal_mode=DELETE; CREATE TABLE old(x);").unwrap();
    let voter = Voter::open(1, &file).unwrap();
    assert_eq!(settings(&voter), ("wal".into(), 2, 1));
}

/// Votes and entries are synced, so only the commit index can be older after
/// a power loss. The group must then agree on the same log and go on.
#[test]
fn a_commit_index_lost_with_the_power_is_learned_again() {
    let dir = tempfile::tempdir().unwrap();
    let open = |id: u64| Voter::open(id, &dir.path().join(id.to_string())).unwrap();
    let mut voters: Vec<_> = (1..=5).map(open).collect();
    fn settle(voters: &mut [Voter]) {
        loop {
            let sent: Vec<_> = voters.iter_mut().flat_map(|v| v.flush().unwrap()).collect();
            for v in voters.iter() { assert_eq!(settings(v), ("wal".into(), 2, 1)); }
            if sent.is_empty() { return; }
            for m in sent { let _ = voters[m.to as usize - 1].step(m.from, m); }
        }
    }
    voters[0].campaign().unwrap();
    settle(&mut voters);
    for n in 1..=9 {
        voters[0].propose(vec![n]).unwrap();
        settle(&mut voters);
    }
    voters.iter_mut().for_each(Voter::tick);
    settle(&mut voters);
    let whole = voters[0].committed(0).unwrap();
    assert_eq!(whole.len(), 10);
    drop(voters);
    for id in 1..=5 {
        let db = rusqlite::Connection::open(dir.path().join(id.to_string())).unwrap();
        let hard: Vec<u8> = db.query_row("SELECT hard FROM local", [], |r| r.get(0)).unwrap();
        let mut hard = HardState::parse_from_bytes(&hard).unwrap();
        assert_eq!(hard.commit, 10);
        hard.commit = id - 1;
        db.execute("UPDATE local SET hard=?", [hard.write_to_bytes().unwrap()]).unwrap();
    }
    let mut voters: Vec<_> = (1..=5).map(open).collect();
    assert_eq!(voters[0].committed(0).unwrap().len(), 0);
    voters[4].campaign().unwrap();
    settle(&mut voters);
    voters[4].propose(vec![77]).unwrap();
    settle(&mut voters);
    voters.iter_mut().for_each(Voter::tick);
    settle(&mut voters);
    for v in &voters {
        let log = v.committed(0).unwrap();
        assert_eq!(log[..10], whole);
        assert_eq!(log.last().unwrap(), &(12, vec![77]));
    }
}
