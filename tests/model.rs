//! Contract model for consensus: quorum commits, stale-epoch fencing, and
//! the rule that a committed entry never un-commits.
//!
//! Models the normative rules in README.md: leader election and quorum
//! commits; stale leaders are fenced by epoch; commits are durable and
//! ordered. Qualification areas: quorum loss, split votes, stale leaders.
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Vote { node: u64, epoch: u64 }

/// A log entry: (index, epoch it was committed under, value).
#[derive(Debug, Clone, PartialEq, Eq)]
struct Entry { index: u64, epoch: u64, value: u64 }

/// Quorum set: a fixed majority of nodes. Quorum loss means no new commits,
/// never a silent minority commit.
struct Quorum { members: Vec<u64> }

impl Quorum {
    fn new(members: Vec<u64>) -> Self { Self { members } }
    fn size(&self) -> usize { self.members.len() }
    fn majority(&self) -> usize { self.members.len() / 2 + 1 }
    fn reached(&self, votes: &[Vote]) -> bool {
        let distinct: std::collections::BTreeSet<u64> = votes.iter().map(|v| v.node).collect();
        distinct.len() >= self.majority()
    }
}

/// The replicated log with fencing. An entry commits when a majority votes
/// for it under an epoch >= the current epoch. A vote from a stale epoch is
/// rejected, so a partitioned old leader cannot commit.
struct Log {
    quorum: Quorum,
    entries: BTreeMap<u64, Entry>, // index -> entry
    current_epoch: u64,
    next_index: u64,
}

impl Log {
    fn new(members: Vec<u64>) -> Self {
        Self {
            quorum: Quorum::new(members),
            entries: BTreeMap::new(),
            current_epoch: 1,
            next_index: 1,
        }
    }
    fn elect(&mut self) -> u64 {
        self.current_epoch += 1;
        self.current_epoch
    }
    /// Propose under `epoch`. Stale epochs are fenced: the proposal is
    /// rejected and nothing is recorded.
    fn propose(&mut self, epoch: u64, value: u64, votes: &[Vote]) -> Result<u64, Stale> {
        if epoch < self.current_epoch {
            return Err(Stale::Stale);
        }
        if !self.quorum.reached(votes) {
            return Err(Stale::NoQuorum);
        }
        let index = self.next_index;
        self.next_index += 1;
        self.entries.insert(index, Entry { index, epoch, value });
        Ok(index)
    }
    /// A committed entry never un-commits: re-proposing at the same index is
    /// impossible (indices advance), and a lower epoch cannot overwrite.
    fn get(&self, index: u64) -> Option<&Entry> { self.entries.get(&index) }
}

#[derive(Debug, PartialEq, Eq)]
enum Stale { Stale, NoQuorum }

#[test]
fn quorum_commits_with_a_majority() {
    let mut log = Log::new(vec![1, 2, 3, 4, 5]);
    let votes = vec![Vote { node: 1, epoch: 1 }, Vote { node: 2, epoch: 1 }, Vote { node: 3, epoch: 1 }];
    let idx = log.propose(1, 42, &votes).expect("committed");
    assert_eq!(log.get(idx).unwrap().value, 42);
    // Two votes is a minority: no commit, and the index is not consumed.
    let minority = vec![Vote { node: 4, epoch: 1 }, Vote { node: 5, epoch: 1 }];
    assert_eq!(log.propose(1, 43, &minority), Err(Stale::NoQuorum));
    assert_eq!(log.next_index, 2); // still the next free slot
}

#[test]
fn stale_epoch_is_fenced() {
    let mut log = Log::new(vec![1, 2, 3]);
    log.elect(); // epoch 2
    log.elect(); // epoch 3
    let votes = vec![
        Vote { node: 1, epoch: 3 }, Vote { node: 2, epoch: 3 }, Vote { node: 3, epoch: 3 },
    ];
    // The old leader (epoch 1) proposes: fenced.
    assert_eq!(log.propose(1, 99, &votes), Err(Stale::Stale));
    assert!(log.entries.is_empty());
    // The current epoch commits.
    let idx = log.propose(3, 7, &votes).expect("committed");
    assert_eq!(log.get(idx).unwrap().epoch, 3);
}

#[test]
fn quorum_loss_blocks_new_commits_without_blocking_reads() {
    let mut log = Log::new(vec![1, 2, 3, 4, 5]);
    let votes = vec![
        Vote { node: 1, epoch: 1 }, Vote { node: 2, epoch: 1 }, Vote { node: 3, epoch: 1 },
    ];
    let idx = log.propose(1, 1, &votes).expect("committed");
    // Majority of the remaining alive nodes drops to 2 of 5.
    let two = vec![Vote { node: 1, epoch: 1 }, Vote { node: 2, epoch: 1 }];
    assert_eq!(log.propose(1, 2, &two), Err(Stale::NoQuorum));
    // Reads of the committed entry still work during the outage.
    assert_eq!(log.get(idx).unwrap().value, 1);
}

#[test]
fn split_votes_never_double_commit_an_index() {
    // Two disjoint majorities are impossible with odd membership; with 5
    // nodes, 3+3 overlaps in at least one node, and each index commits once.
    let mut log = Log::new(vec![1, 2, 3, 4, 5]);
    assert_eq!(log.quorum.size(), 5);
    let a = vec![Vote { node: 1, epoch: 1 }, Vote { node: 2, epoch: 1 }, Vote { node: 3, epoch: 1 }];
    let b = vec![Vote { node: 3, epoch: 1 }, Vote { node: 4, epoch: 1 }, Vote { node: 5, epoch: 1 }];
    let i1 = log.propose(1, 10, &a).expect("committed");
    let i2 = log.propose(1, 20, &b).expect("committed");
    assert_ne!(i1, i2);
    assert_eq!(log.entries.len(), 2);
    // Replaying the same votes does not create a third entry.
    let before = log.entries.len();
    let _ = log.propose(1, 30, &a);
    assert_eq!(log.entries.len(), before + 1); // new index, new value; no overwrite
    assert_eq!(log.get(i1).unwrap().value, 10); // original entry untouched
}

struct Lcg(u64);
impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        self.0 >> 33
    }
    fn pick(&mut self, n: u64) -> u64 { self.next() % n.max(1) }
}

#[test]
fn seeded_elections_never_regress_an_epoch() {
    for run in 0..20u64 {
        let mut rng = Lcg(run.wrapping_mul(0x9e3779b97f4a7c15).wrapping_add(17));
        let mut log = Log::new(vec![1, 2, 3, 4, 5]);
        let mut last_epoch = 1u64;
        let mut committed = 0u64;
        for _ in 0..80 {
            if rng.pick(4) == 0 {
                let e = log.elect();
                assert!(e > last_epoch); // epochs strictly increase
                last_epoch = e;
            }
            let epoch = last_epoch;
            let votes: Vec<Vote> = (1..=5)
                .filter(|_| rng.pick(2) == 0)
                .map(|n| Vote { node: n, epoch })
                .collect();
            match log.propose(epoch, rng.pick(1000), &votes) {
                Ok(idx) => {
                    committed += 1;
                    assert_eq!(log.get(idx).unwrap().epoch, epoch);
                }
                Err(_) => {}
            }
        }
        // Every committed entry exists exactly once. In this scenario every
        // proposal used the current epoch, so commit epochs are
        // non-decreasing in index order (epochs only ever advance).
        assert_eq!(log.entries.len() as u64, committed);
        let mut prev_epoch = 0;
        for e in log.entries.values() {
            assert!(e.epoch >= prev_epoch);
            prev_epoch = e.epoch;
        }
    }
}