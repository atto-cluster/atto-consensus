//! Changing who votes. Opt-in: only `Voter::open_members` allows it.
//!
//! A new voter first joins as a learner, which gets the log but no vote. When it
//! has caught up, all changes of voters happen in one step through a joint
//! configuration, which needs a majority of the old group and of the new one.
//! Each step is an entry in the log, so any later leader can go on from there.
//!
//! Never give an ID to a second database. Its voter would have forgotten votes
//! and entries that the group counted on.
use super::*;
use raft::prelude::{
    ConfChangeSingle, ConfChangeTransition, ConfChangeType, ConfChangeV2, ConfState, EntryType,
};
use std::collections::BTreeSet;

pub(crate) const FIRST: [u64; 5] = [1, 2, 3, 4, 5];
pub const MAX_VOTERS: usize = 7;
/// Tag of a store whose log holds a change. Programs that do not know about
/// them refuse to open it, instead of counting votes in the wrong group.
pub(crate) const LAYOUT: &str = "members:1";
/// Calls of `steer` until a silent member no longer holds up the end of a change.
/// At one call per tick this is longer than Raft needs to hear from a live one.
/// Also the ticks until a leader no longer keeps its log for a silent member.
const SILENT: u32 = 25;
/// A learner this close to the commit index is ready to vote.
const CLOSE: u64 = 64;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Members {
    pub voters: BTreeSet<u64>,
    /// The voters before a change that is not finished. Empty otherwise.
    pub outgoing: BTreeSet<u64>,
    pub learners: BTreeSet<u64>,
}

impl Members {
    pub fn contains(&self, id: u64) -> bool {
        self.voters.contains(&id) || self.outgoing.contains(&id) || self.learners.contains(&id)
    }

    fn of(conf: &ConfState) -> Self {
        let set = |ids: &[u64]| ids.iter().copied().collect();
        Self {
            voters: set(&conf.voters),
            outgoing: set(&conf.voters_outgoing),
            learners: conf.learners.iter().chain(&conf.learners_next).copied().collect(),
        }
    }
}

/// Raft builds these from hash sets. One order makes equal states equal bytes.
pub(crate) fn sorted(mut conf: ConfState) -> ConfState {
    conf.voters.sort_unstable();
    conf.learners.sort_unstable();
    conf.voters_outgoing.sort_unstable();
    conf.learners_next.sort_unstable();
    conf
}

pub(crate) fn valid(conf: &ConfState, fixed: bool) -> bool {
    if fixed {
        return *conf == ConfState::from((FIRST.to_vec(), vec![]));
    }
    let rising = |ids: &[u64]| ids.windows(2).all(|w| w[0] < w[1]) && ids.first() != Some(&0);
    let overlap = |a: &[u64], b: &[u64]| a.iter().any(|id| b.contains(id));
    rising(&conf.voters)
        && rising(&conf.voters_outgoing)
        && rising(&conf.learners)
        && (1..=MAX_VOTERS).contains(&conf.voters.len())
        && conf.voters_outgoing.len() <= MAX_VOTERS
        && !overlap(&conf.learners, &conf.voters)
        && !overlap(&conf.learners, &conf.voters_outgoing)
        // `steer` never demotes a voter and always leaves by itself.
        && conf.learners_next.is_empty()
        && !conf.auto_leave
}

pub(crate) fn is_change(entry: &Entry) -> bool {
    entry.get_entry_type() != EntryType::EntryNormal
}

fn change(id: u64, kind: ConfChangeType) -> ConfChangeSingle {
    let mut one = ConfChangeSingle::default();
    one.node_id = id;
    one.set_change_type(kind);
    one
}

impl Voter {
    /// Like `open_with`, but the group can change with `steer`. Every group
    /// starts with voters 1 to 5. A later voter has a higher ID, an empty
    /// store, and no say until the group has added it.
    pub fn open_members(id: u64, path: &Path, validator: Option<Validator>) -> Result<Self> {
        Self::open_bound(id, path, validator, None, None, false)
    }

    /// Create the store of a first voter of a group that continues from `image`,
    /// for example after a backup was restored. Use `open_members` next.
    ///
    /// Do this for all of voters 1 to 5, with equal arguments, before any of them
    /// starts. One with an empty store would vote as if nothing had happened.
    /// `index` and `term` must be higher than any that the old group has reached.
    /// Then its voters, if one comes back, can neither lead this group nor
    /// bring old entries into it.
    ///
    /// A file that exists is refused and left alone. After any other error,
    /// delete the file.
    pub fn begin(id: u64, path: &Path, validator: Validator, index: u64, term: u64,
                 image: Vec<u8>) -> Result<()> {
        if !FIRST.contains(&id) || term > i64::MAX as u64 {
            return Err("invalid voter or term".into());
        }
        let mut snap = Snapshot::default();
        snap.data = image.into();
        let about = snap.mut_metadata();
        (about.index, about.term) = (index, term);
        *about.mut_conf_state() = ConfState::from((FIRST.to_vec(), vec![]));
        checkpoint::validate(&snap, Some(validator), true)?;
        // Never on top of votes that were given.
        std::fs::File::options().write(true).create_new(true).open(path)?;
        let mut voter = Self::open_members(id, path, Some(validator))?;
        let hard = HardState { term, commit: index, ..Default::default() };
        let tx = voter.db.transaction()?;
        checkpoint::persist(&tx, &snap)?;
        tx.execute("UPDATE local SET hard=?", [hard.write_to_bytes()?])?;
        tx.commit()?;
        Ok(())
    }

    /// The group as of the last change that this voter has applied.
    pub fn members(&self) -> Members {
        Members::of(&self.node.raft.prs().conf().to_conf_state())
    }

    /// True if the last checkpoint is of no use to some member, because it is
    /// older than that member. Take a new one, or a new voter never catches up.
    pub fn checkpoint_outdated(&self) -> bool {
        let saved = self.node.raft.raft_log.store.saved.read().unwrap();
        let conf = Members::of(saved.get_metadata().get_conf_state());
        let now = self.members();
        !saved.is_empty()
            && now.voters.iter().chain(&now.learners).any(|id| !conf.contains(*id))
    }

    /// As the leader, take the next step toward a group of exactly `wanted`.
    /// Call it once per tick, from any leader. `wanted` may change in between.
    ///
    /// True means that the change is complete: all members know it, except those
    /// that have been silent for long. Keep the removed ones running until then. A
    /// member that does not know it still asks the old group for votes, and
    /// if only such members were left, they could never elect a leader.
    ///
    /// A step is a proposal like any other, so `flush` and take any checkpoint
    /// before this, not after it. It never starts a step that leaves the group
    /// without a majority that is there and up to date.
    pub fn steer(&mut self, wanted: &BTreeSet<u64>) -> Result<bool> {
        if self.fixed || wanted.contains(&0) || !(3..=MAX_VOTERS).contains(&wanted.len()) {
            return Err("unsupported membership".into());
        }
        if !self.leader() {
            return Err("not leader".into());
        }
        // Raft takes one change at a time, and replaces others by empty entries.
        // A leader must also have committed something itself before it changes who
        // can commit.
        let raft = &self.node.raft;
        if raft.has_pending_conf() || !raft.commit_to_current_term() || self.draining() {
            return Ok(false);
        }
        let now = self.members();
        let mut next = ConfChangeV2::default();
        if !now.outgoing.is_empty() {
            // A leader that must go hands over now, so that there is no time
            // without one. Any of the old and new voters can win an election here.
            if !now.voters.contains(&self.node.raft.id) {
                if let Some(heir) = now.voters.iter().find(|id| self.close(**id)) {
                    self.node.transfer_leader(*heir);
                }
                return Ok(false);
            }
            // An empty change ends the joint configuration.
            return self.propose_change(next);
        }
        // A new voter may only know those that stay, so one of them should lead
        // before it has to catch up.
        if !wanted.contains(&self.node.raft.id) {
            let heir = now.voters.intersection(wanted).find(|id| self.close(**id));
            if let Some(heir) = heir {
                self.node.transfer_leader(*heir);
                return Ok(false);
            }
        }
        let joining: Vec<u64> = wanted.difference(&now.voters).copied().collect();
        if let Some(id) = joining.iter().find(|id| !now.learners.contains(id)) {
            next.mut_changes().push(change(*id, ConfChangeType::AddLearnerNode));
            return self.propose_change(next);
        }
        if let Some(id) = now.learners.difference(wanted).next() {
            next.mut_changes().push(change(*id, ConfChangeType::RemoveNode));
            return self.propose_change(next);
        }
        if now.voters == *wanted {
            return Ok(self.settled());
        }
        let ready: BTreeSet<u64> = wanted.iter().copied().filter(|id| self.close(*id)).collect();
        if joining.iter().any(|id| !ready.contains(id)) || ready.len() <= wanted.len() / 2 {
            return Ok(false);
        }
        next.set_transition(ConfChangeTransition::Explicit);
        for id in joining {
            next.mut_changes().push(change(id, ConfChangeType::AddNode));
        }
        for id in now.voters.difference(wanted) {
            next.mut_changes().push(change(*id, ConfChangeType::RemoveNode));
        }
        self.propose_change(next)
    }

    fn propose_change(&mut self, next: ConfChangeV2) -> Result<bool> {
        self.silent = (self.term(), 0);
        self.node.propose_conf_change(vec![], next)?;
        Ok(false)
    }

    fn settled(&mut self) -> bool {
        let raft = &self.node.raft;
        let (mut all, mut heard) = (true, false);
        for (id, member) in raft.prs().iter() {
            if *id != raft.id && member.committed_index < raft.pending_conf_index {
                all = false;
                heard |= member.recent_active;
            }
        }
        // What this voter counted when it led before says nothing about now.
        let now = self.term();
        let (term, calls) = self.silent;
        let calls = if heard || all || term != now { 0 } else { calls + 1 };
        self.silent = (now, calls);
        all || calls > SILENT
    }

    /// Whether a member that answers still needs this leader's log. A checkpoint
    /// drops the log. If members only ever get the next checkpoint, and it takes
    /// longer to use one than to write the next, they never catch up. So wait with
    /// it while this is true, but not for ever: the log is also in memory.
    pub fn catching_up(&self) -> bool {
        let raft = &self.node.raft;
        let checkpoint = self.checkpoint_index();
        self.leader()
            && raft.prs().iter().any(|(id, member)| {
                let behind = member.matched < checkpoint || member.matched + CLOSE < raft.raft_log.committed;
                let heard = self.heard.get(id).is_some_and(|at| at + u64::from(SILENT) >= self.ticks);
                *id != raft.id && heard && behind
            })
    }

    /// Call it before each tick. Raft forgets who answered once per election
    /// timeout, and for a moment all members look silent.
    pub(crate) fn listen(&mut self) {
        self.ticks += 1;
        if self.leader() {
            let active = self.node.raft.prs().iter().filter(|(_, member)| member.recent_active);
            let active: Vec<u64> = active.map(|(id, _)| *id).collect();
            self.heard.extend(active.into_iter().map(|id| (id, self.ticks)));
        } else {
            self.heard.clear();
        }
    }

    /// Whether this leader heard from a member a moment ago and it has almost
    /// everything that is committed.
    fn close(&self, id: u64) -> bool {
        let raft = &self.node.raft;
        id == raft.id
            || raft.prs().get(id).is_some_and(|p| {
                // Raft calls a new member active before it ever answered.
                p.matched > 0 && p.recent_active && p.matched + CLOSE >= raft.raft_log.committed
            })
    }

    /// Changes take effect when they commit. After a restart Raft delivers
    /// those after the checkpoint again.
    pub(crate) fn apply_changes(&mut self, committed: &[Entry]) -> Result<()> {
        let changes = || committed.iter().filter(|e| is_change(e));
        for entry in changes() {
            // This library only ever proposes the second form.
            if self.fixed || entry.get_entry_type() != EntryType::EntryConfChangeV2 {
                return Err("unsupported membership change".into());
            }
            let next = ConfChangeV2::parse_from_bytes(&entry.data)?;
            let conf = sorted(self.node.apply_conf_change(&next)?);
            if !valid(&conf, false) {
                return Err("invalid membership".into());
            }
            self.node.raft.raft_log.store.log.wl().set_conf_state(conf);
            // An earlier leader may have written the change that removes this one.
            // Raft does not step down by itself, and fails at the next commit.
            let raft = &self.node.raft;
            if raft.state == StateRole::Leader && !raft.prs().conf().voters().contains(raft.id) {
                let term = self.term();
                self.node.raft.become_follower(term, 0);
            }
        }
        // The commit index usually waits for a later sync. This one may not: a
        // group that lost the power and the removed voters could not learn it
        // again. The messages that tell others about it leave after this.
        if changes().next().is_some() {
            let (busy, written, copied): (i64, i64, i64) =
                self.db.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?))
                })?;
            if busy != 0 || written != copied {
                return Err("cannot sync a change of members".into());
            }
        }
        Ok(())
    }
}
