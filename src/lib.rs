//! Fixed five-voter Raft group. One local database per voter. Transport must
//! authenticate each source ID before step. Retain the full log for replay.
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
    node: RawNode<MemStorage>,
    db: Connection,
    failed: bool,
}
impl Voter {
    pub fn open(id: u64, path: &Path) -> Result<Self> {
        if !(1..=5).contains(&id) {
            return Err("invalid voter".into());
        }
        let db = Connection::open(path)?;
        db.execute_batch(
            "PRAGMA locking_mode=EXCLUSIVE; PRAGMA synchronous=FULL;
 CREATE TABLE IF NOT EXISTS local(id INTEGER PRIMARY KEY,hard BLOB NOT NULL);
 CREATE TABLE IF NOT EXISTS log(idx INTEGER PRIMARY KEY,body BLOB NOT NULL);",
        )?;
        db.execute(
            "INSERT INTO local SELECT ?,X'' WHERE NOT EXISTS(SELECT 1 FROM local)",
            [id],
        )?;
        let hard: Vec<u8> =
            db.query_row("SELECT hard FROM local WHERE id=?", [id], |r| r.get(0))?;
        let state = HardState::parse_from_bytes(&hard)?;
        let storage = MemStorage::new_with_conf_state((vec![1, 2, 3, 4, 5], vec![]));
        {
            let mut core = storage.wl();
            let mut stmt = db.prepare("SELECT idx,body FROM log ORDER BY idx")?;
            let mut rows = stmt.query([])?;
            let mut last = 0;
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
        let cfg = Config {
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
            failed: false,
        })
    }
    pub fn term(&self) -> u64 {
        self.node.raft.term
    }
    pub fn last_index(&self) -> u64 {
        self.node.raft.raft_log.last_index()
    }
    pub fn unreachable(&mut self, peer: u64) {
        self.node.report_unreachable(peer);
    }
    pub fn tick(&mut self) {
        self.node.tick();
    }
    pub fn leader(&self) -> bool {
        !self.failed && self.node.raft.state == StateRole::Leader
    }
    pub fn campaign(&mut self) -> Result<()> {
        self.node.campaign()?;
        Ok(())
    }
    pub fn step(&mut self, from: u64, msg: Message) -> Result<()> {
        if self.failed
            || from != msg.from
            || from == self.node.raft.id
            || !(1..=5).contains(&from)
            || msg.to != self.node.raft.id
            || msg.has_snapshot()
        {
            return Err("invalid peer or unsupported snapshot".into());
        }
        self.node.step(msg)?;
        Ok(())
    }
    pub fn propose(&mut self, data: Vec<u8>) -> Result<()> {
        if !self.leader() || data.is_empty() || data.len() > 4096 {
            return Err("not leader or invalid command".into());
        }
        self.node.propose(vec![], data)?;
        Ok(())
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
            if !ready.snapshot().is_empty() {
                return Err("snapshot installation unsupported".into());
            }
            let storage = self.node.raft.raft_log.store.clone();
            let tx = self.db.transaction()?;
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
            {
                let mut core = storage.wl();
                core.append(ready.entries())?;
                if let Some(h) = ready.hs() {
                    core.set_hardstate(h.clone());
                }
            }
            out.extend(ready.take_messages());
            out.extend(ready.take_persisted_messages());
            let mut light = self.node.advance(ready);
            if let Some(commit) = light.commit_index() {
                let mut core = storage.wl();
                let mut hs = core.hard_state().clone();
                hs.commit = commit;
                self.db
                    .execute("UPDATE local SET hard=?", [hs.write_to_bytes()?])?;
                core.set_hardstate(hs);
            }
            out.extend(light.take_messages());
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
        let end = self.node.raft.raft_log.store.rl().hard_state().commit;
        let mut stmt = self
            .db
            .prepare("SELECT body FROM log WHERE idx>? AND idx<=? ORDER BY idx LIMIT 256")?;
        let mut rows = stmt.query(params![after, end])?;
        let mut out = vec![];
        while let Some(r) = rows.next()? {
            let e = Entry::parse_from_bytes(&r.get::<_, Vec<u8>>(0)?)?;
            out.push((e.index, e.data.to_vec()));
        }
        Ok(out)
    }
}

pub mod client;
