//! Groups whose voters change, with real stores and simulated messages.
use atto_consensus::{Members, Message, Voter};
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

fn image(index: u64, sum: u64) -> Vec<u8> {
    [index.to_be_bytes(), sum.to_be_bytes()].concat()
}
fn check(index: u64, image: &[u8]) -> bool {
    image.len() == 16 && image[..8] == index.to_be_bytes()
}
fn fold(sum: u64, index: u64, data: &[u8]) -> u64 {
    let mut sum = (sum ^ index).wrapping_mul(0x100_0000_01b3);
    for byte in data {
        sum = (sum ^ u64::from(*byte)).wrapping_mul(0x100_0000_01b3);
    }
    sum
}

struct Random(u64);
impl Random {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

struct Node {
    voter: Voter,
    applied: u64,
    sum: u64,
}

struct Group {
    dir: tempfile::TempDir,
    nodes: BTreeMap<u64, Node>,
    net: Vec<Message>,
    cut: BTreeSet<u64>,
    /// These two do not accept each other's connections.
    strangers: Option<(u64, u64)>,
    /// What any node saw committed, and the state after it.
    log: BTreeMap<u64, (Vec<u8>, u64)>,
    leaders: BTreeMap<u64, u64>,
    wanted: BTreeSet<u64>,
    compact: bool,
}

impl Group {
    fn new() -> Self {
        let mut group = Self {
            dir: tempfile::tempdir().unwrap(),
            nodes: BTreeMap::new(),
            net: vec![],
            cut: BTreeSet::new(),
            strangers: None,
            log: BTreeMap::new(),
            leaders: BTreeMap::new(),
            wanted: (1..=5).collect(),
            compact: false,
        };
        (1..=5).for_each(|id| group.start(id));
        group
    }
    fn path(&self, id: u64) -> PathBuf {
        self.dir.path().join(id.to_string())
    }
    fn start(&mut self, id: u64) {
        let voter = Voter::open_members(id, &self.path(id), Some(check)).unwrap();
        let (mut applied, mut sum) = (0, 0);
        if voter.checkpoint_index() > 0 {
            let (index, image) = voter.checkpoint_data().unwrap();
            (applied, sum) = (index, u64::from_be_bytes(image[8..].try_into().unwrap()));
        }
        self.nodes.insert(id, Node { voter, applied, sum });
    }
    fn stop(&mut self, id: u64) {
        self.nodes.remove(&id);
    }
    fn leader(&self) -> Option<u64> {
        let leading = self.nodes.iter().filter(|(_, n)| n.voter.leader());
        leading.max_by_key(|(_, n)| n.voter.term()).map(|(id, _)| *id)
    }
    /// Save, send and apply everything one node has, and check it.
    fn settle(&mut self, id: u64) {
        let Some(node) = self.nodes.get_mut(&id) else { return };
        self.net.extend(node.voter.flush().unwrap());
        if node.voter.leader() {
            let first = *self.leaders.entry(node.voter.term()).or_insert(id);
            assert_eq!(first, id, "two leaders in term {}", node.voter.term());
        }
        if node.applied < node.voter.checkpoint_index() {
            let (index, image) = node.voter.checkpoint_data().unwrap();
            node.applied = index;
            node.sum = u64::from_be_bytes(image[8..].try_into().unwrap());
            if let Some((_, sum)) = self.log.get(&index) {
                assert_eq!(*sum, node.sum, "node {id} took a foreign checkpoint");
            }
        }
        // One call returns only so many entries.
        loop {
            let page = node.voter.committed(node.applied).unwrap();
            if page.is_empty() {
                break;
            }
            for (index, data) in page {
                assert_eq!(index, node.applied + 1);
                node.applied = index;
                node.sum = fold(node.sum, index, &data);
                let here = (data, node.sum);
                let first = self.log.entry(index).or_insert_with(|| here.clone());
                assert_eq!(*first, here, "node {id} committed something else at {index}");
            }
        }
        let held = node.applied - node.voter.checkpoint_index();
        if (self.compact && held > 30) || (held > 0 && node.voter.checkpoint_outdated()) {
            node.voter.checkpoint(node.applied, image(node.applied, node.sum)).unwrap();
        }
    }
    fn deliver(&mut self, message: Message) {
        let (from, to) = (message.from, message.to);
        let arrives = !self.cut.contains(&from)
            && !self.cut.contains(&to)
            && ![Some((from, to)), Some((to, from))].contains(&self.strangers);
        let snapshot = message.has_snapshot();
        let mut stored = false;
        if let (true, Some(node)) = (arrives, self.nodes.get_mut(&to)) {
            node.voter.step(from, message).unwrap();
            stored = true;
            self.settle(to);
        }
        if let Some(node) = self.nodes.get_mut(&from) {
            if snapshot {
                node.voter.report_transfer(to, stored);
            } else if !stored {
                node.voter.unreachable(to);
            }
        }
    }
    fn tick(&mut self, steer: bool) {
        for id in self.nodes.keys().copied().collect::<Vec<_>>() {
            let node = self.nodes.get_mut(&id).unwrap();
            node.voter.tick();
            if steer && node.voter.leader() {
                let _ = node.voter.steer(&self.wanted);
            }
            self.settle(id);
        }
    }
    /// One tick on a good network.
    fn round(&mut self, steer: bool) {
        self.tick(steer);
        self.deliver_all();
    }
    fn deliver_all(&mut self) {
        while !self.net.is_empty() {
            for message in std::mem::take(&mut self.net) {
                self.deliver(message);
            }
        }
    }
    fn until(&mut self, what: &str, steer: bool, done: impl Fn(&Self) -> bool) {
        for _ in 0..600 {
            if done(self) {
                return;
            }
            self.round(steer);
        }
        let seen: Vec<_> = self.nodes.iter().map(|(id, n)| {
            let m = n.voter.members();
            format!("{id}: applied {} term {} {:?} from {:?} learning {:?}", n.applied, n.voter.term(), m.voters, m.outgoing, m.learners)
        }).collect();
        panic!("never happened: {what}; wanted {:?}, leader {:?}\n{}", self.wanted, self.leader(), seen.join("\n"));
    }
    /// Steer a change until every node is in the joint configuration.
    fn until_joint(&mut self) {
        let joint = |n: &Node| !n.voter.members().outgoing.is_empty();
        for _ in 0..600 {
            if self.nodes.values().all(joint) {
                return;
            }
            let begun = self.nodes.values().any(joint);
            self.round(!begun);
        }
        panic!("never joint");
    }
    fn write(&mut self, count: u64) {
        self.until("a leader", false, |g| g.leader().is_some());
        for n in 0..count {
            let leader = self.leader().unwrap();
            let node = self.nodes.get_mut(&leader).unwrap();
            node.voter.propose(n.to_be_bytes().to_vec()).unwrap();
            self.settle(leader);
            self.round(false);
        }
    }
    fn complete(&self) -> bool {
        let members = Members { voters: self.wanted.clone(), ..Members::default() };
        let last = self.log.keys().last().copied().unwrap_or(0);
        self.wanted.iter().all(|id| {
            self.nodes.get(id).is_some_and(|n| n.applied == last && n.voter.members() == members)
        })
    }
    fn replace(&mut self, old: u64, new: u64) {
        assert!(self.wanted.remove(&old) && self.wanted.insert(new));
    }
}

#[test]
fn a_dead_voter_is_replaced_and_the_new_one_counts() {
    let mut g = Group::new();
    g.write(40);
    g.stop(3);
    g.replace(3, 6);
    g.start(6);
    g.until("complete", true, Group::complete);
    // Only three of the new five are left, and one of them is the new one.
    let leader = g.leader().unwrap();
    for id in [1, 2, 4, 5].into_iter().filter(|id| *id != leader).take(2) {
        g.stop(id);
    }
    let before = g.nodes[&6].applied;
    g.write(5);
    g.until("new entries", false, |g| g.nodes[&6].applied >= before + 5);
}

#[test]
fn once_a_change_is_complete_any_two_can_fail_at_once() {
    for (first, second) in [(1, 2), (1, 4), (2, 5), (4, 5), (1, 6), (5, 6)] {
        let mut g = Group::new();
        g.write(3);
        g.stop(3);
        g.replace(3, 6);
        g.start(6);
        let wanted = g.wanted.clone();
        // Look after every single message, not only when all have arrived.
        'done: loop {
            g.tick(false);
            for _ in 0..20 {
                if let Some(node) = g.nodes.values_mut().find(|n| n.voter.leader()) {
                    if node.voter.steer(&wanted).unwrap() {
                        break 'done;
                    }
                }
                for id in 1..=6 {
                    g.settle(id);
                }
                if !g.net.is_empty() {
                    let message = g.net.remove(0);
                    g.deliver(message);
                }
            }
        }
        g.net.clear();
        g.stop(first);
        g.stop(second);
        g.write(3);
    }
}

#[test]
fn a_leader_that_led_before_still_waits_for_the_members() {
    let mut g = Group::new();
    g.write(3);
    let first = g.leader().unwrap();
    let mut rest = (1..=5).filter(|id| *id != first);
    let [other, gone, late] = std::array::from_fn(|_| rest.next().unwrap());
    g.stop(gone);
    // It counts many calls in which no member that lacks a change is heard.
    for _ in 0..60 {
        g.round(true);
    }
    let lead = |g: &mut Group, from: u64, to: u64| {
        let voter = &mut g.nodes.get_mut(&from).unwrap().voter;
        assert!(voter.transfer(voter.term(), to));
        g.until("the other leads", false, |g| g.leader() == Some(to));
    };
    // Another leader makes the whole change, and one member misses the last step.
    lead(&mut g, first, other);
    g.replace(gone, 6);
    g.start(6);
    g.until_joint();
    g.cut.insert(late);
    g.until("the last step", true, |g| g.nodes[&first].voter.members().outgoing.is_empty());
    lead(&mut g, other, first);
    g.cut.clear();
    let wanted = g.wanted.clone();
    for _ in 0..200 {
        let steered = g.nodes.get_mut(&first).unwrap().voter.steer(&wanted);
        if steered.unwrap() {
            let members = g.nodes[&late].voter.members();
            assert!(members.outgoing.is_empty(), "{late} does not know: {members:?}");
            return;
        }
        g.round(false);
    }
    panic!("never complete");
}

#[test]
fn a_leader_knows_if_a_member_that_answers_needs_its_log() {
    let mut g = Group::new();
    g.write(3);
    let leader = g.leader().unwrap();
    let late = (1..=5).find(|id| *id != leader).unwrap();
    g.round(false);
    assert!(!g.nodes[&leader].voter.catching_up());
    // It does not wait for one that is away.
    g.cut.insert(late);
    g.write(100);
    assert!(!g.nodes[&leader].voter.catching_up());
    g.cut.clear();
    g.until("the late one has everything", false, |g| g.nodes[&late].applied == g.nodes[&leader].applied);
    // This one answers, but never gets the entries.
    g.cut.insert(late);
    g.write(100);
    g.cut.clear();
    for n in 0..200 {
        g.tick(false);
        // Before anyone answers. This is where a checkpoint would be taken.
        assert!(n < 5 || g.nodes[&leader].voter.catching_up(), "tick {n}");
        while let Some(message) = g.net.pop() {
            if message.to != late || message.entries.is_empty() {
                g.deliver(message);
            }
        }
    }
    g.until("the late one has everything", false, |g| g.nodes[&late].applied == g.nodes[&leader].applied);
    g.round(false);
    assert!(!g.nodes[&leader].voter.catching_up());
    assert!(!g.nodes[&late].voter.catching_up(), "only a leader knows");
}

#[test]
fn a_silent_member_does_not_hold_up_a_change_for_ever() {
    let mut g = Group::new();
    g.write(3);
    g.stop(3);
    g.stop(4);
    g.replace(3, 6);
    g.start(6);
    let wanted = g.wanted.clone();
    let mut rounds = 0;
    loop {
        g.round(false);
        let leader = g.nodes.values_mut().find(|n| n.voter.leader());
        if leader.is_some_and(|n| n.voter.steer(&wanted).unwrap()) {
            break;
        }
        rounds += 1;
        assert!(rounds < 300, "never complete");
    }
    g.start(4);
    g.until("complete", true, Group::complete);
}

#[test]
fn a_new_voter_gets_a_checkpoint_that_names_it() {
    let mut g = Group::new();
    g.compact = true;
    g.write(100);
    assert!(g.nodes.values().all(|n| n.voter.checkpoint_index() > 0));
    // From now on only an outdated checkpoint causes a new one.
    g.compact = false;
    g.stop(2);
    g.replace(2, 6);
    g.start(6);
    g.until("complete", true, Group::complete);
    assert!(g.nodes[&6].voter.checkpoint_index() > 0);
}

#[test]
fn a_leader_that_is_replaced_hands_over_first() {
    let mut g = Group::new();
    g.write(10);
    let old = g.leader().unwrap();
    g.replace(old, 6);
    g.start(6);
    let mut without = 0;
    while !g.complete() {
        g.round(true);
        without += g.leader().is_none() as u32;
        assert!(without < 5, "an election had to time out");
    }
    assert_ne!(g.leader(), Some(old));
    // The old one may not know that it is out. It must not disturb the rest.
    let term = g.nodes[&g.leader().unwrap()].voter.term();
    for _ in 0..100 {
        g.round(true);
    }
    assert_eq!(g.nodes[&g.leader().unwrap()].voter.term(), term);
}

#[test]
fn a_new_voter_needs_to_know_only_those_that_stay() {
    let mut g = Group::new();
    g.write(10);
    let old = g.leader().unwrap();
    g.replace(old, 6);
    g.strangers = Some((old, 6));
    g.start(6);
    g.until("complete", true, Group::complete);
}

#[test]
fn another_leader_finishes_a_change() {
    let mut g = Group::new();
    g.write(10);
    g.stop(5);
    g.replace(5, 6);
    g.start(6);
    g.until_joint();
    let old = g.leader().unwrap();
    g.stop(old);
    g.until("another leader", false, |g| g.leader().is_some());
    g.start(old);
    g.until("complete", true, Group::complete);
}

#[test]
fn a_voter_on_its_way_out_can_lead_in_between() {
    let mut g = Group::new();
    g.write(10);
    let old = (1..=5).find(|id| Some(*id) != g.leader()).unwrap();
    g.replace(old, 6);
    g.start(6);
    g.until_joint();
    let voter = &mut g.nodes.get_mut(&g.leader().unwrap()).unwrap().voter;
    assert!(voter.transfer(voter.term(), old));
    g.until("the old one leads", false, |g| g.leader() == Some(old));
    g.until("complete", true, Group::complete);
    g.write(5);
}

#[test]
fn a_leader_that_finds_itself_removed_steps_down() {
    let mut g = Group::new();
    g.write(10);
    let leader = g.leader().unwrap();
    let old = (1..=5).find(|id| *id != leader).unwrap();
    g.replace(old, 6);
    g.start(6);
    g.until_joint();
    // The leader writes the last step of the change, and only the voter that
    // it removes gets it. Then that one is the only one with a full log.
    let wanted = g.wanted.clone();
    g.net.clear();
    let voter = &mut g.nodes.get_mut(&leader).unwrap().voter;
    assert!(!voter.steer(&wanted).unwrap());
    g.settle(leader);
    for message in std::mem::take(&mut g.net) {
        if message.to == old {
            g.deliver(message);
        }
    }
    g.net.clear();
    g.stop(leader);
    // Let the others forget their leader, then hold an election without delay.
    for _ in 0..10 {
        g.tick(false);
        g.net.clear();
    }
    g.nodes.get_mut(&old).unwrap().voter.campaign().unwrap();
    g.settle(old);
    g.deliver_all();
    assert!(g.leaders.values().any(|id| *id == old), "it never led");
    g.until("another leader", false, |g| g.leader().is_some_and(|id| id != old));
    g.start(leader);
    g.until("complete", true, Group::complete);
    g.write(5);
}

#[test]
fn a_voter_that_never_comes_changes_nothing_and_can_be_given_up() {
    let mut g = Group::new();
    g.write(10);
    g.replace(4, 6);
    for _ in 0..100 {
        g.round(true);
    }
    let members = g.nodes[&1].voter.members();
    assert_eq!(members.voters, (1..=5).collect());
    assert_eq!(members.learners, [6].into());
    // Two may still fail, because the missing one is not counted yet.
    let leader = g.leader().unwrap();
    for id in (1..=5).filter(|id| *id != leader).take(2) {
        g.stop(id);
    }
    let last = *g.log.keys().last().unwrap();
    g.write(3);
    assert!(*g.log.keys().last().unwrap() >= last + 3);
    for id in 1..=5 {
        if !g.nodes.contains_key(&id) {
            g.start(id);
        }
    }
    g.wanted = [1, 2, 3, 5, 7].into();
    g.start(7);
    g.until("complete", true, Group::complete);
}

#[test]
fn a_group_grows_to_seven_and_shrinks_to_three() {
    let mut g = Group::new();
    g.write(5);
    g.wanted = (1..=7).collect();
    g.start(6);
    g.start(7);
    g.until("seven", true, Group::complete);
    g.wanted = [3, 6, 7].into();
    g.until("three", true, Group::complete);
    for id in [1, 2, 4, 5] {
        g.stop(id);
    }
    g.write(5);
    let leader = g.leader().unwrap();
    let voter = &mut g.nodes.get_mut(&leader).unwrap().voter;
    for bad in [vec![3, 6], (1..=8).collect(), vec![0, 3, 6]] {
        assert!(voter.steer(&bad.into_iter().collect()).is_err());
    }
}

#[test]
fn a_whole_group_is_replaced_at_once() {
    let mut g = Group::new();
    g.write(5);
    g.wanted = (6..=10).collect();
    (6..=10).for_each(|id| g.start(id));
    g.until("complete", true, Group::complete);
    (1..=5).for_each(|id| g.stop(id));
    g.write(5);
}

#[test]
fn fixed_programs_refuse_a_store_with_changes() {
    let mut g = Group::new();
    g.write(3);
    let refused = |g: &Group, id| Voter::open_with(id, &g.path(id), Some(check)).is_err();
    for id in 1..=5 {
        g.stop(id);
        assert!(!refused(&g, id), "nothing has changed yet");
        g.start(id);
    }
    assert!(Voter::open(6, &g.path(9)).is_err());
    g.replace(1, 6);
    g.start(6);
    g.until("complete", true, Group::complete);
    for id in 2..=6 {
        g.stop(id);
        assert!(refused(&g, id), "{id}");
        g.start(id);
    }
    g.until("complete again", true, Group::complete);
}

/// Lose, repeat and reorder messages, cut and crash nodes, and change the group
/// all the time. `settle` checks every node after every message.
fn chaos(seed: u64, steps: u64) -> (u64, usize, usize) {
    let mut r = Random(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let mut g = Group::new();
    g.compact = true;
    let (mut newest, mut changes) = (5, 0);
    let mut groups = BTreeSet::new();
    for step in 0..steps {
        if let Some(id) = g.leader() {
            let now = g.nodes[&id].voter.members();
            if now.outgoing.is_empty() {
                groups.insert(now.voters);
            }
        }
        match r.below(1000) {
            0..=1 => {
                let id = *g.wanted.iter().nth(r.below(g.wanted.len() as u64) as usize).unwrap();
                match g.nodes.contains_key(&id) {
                    true => g.stop(id),
                    false => g.start(id),
                }
            }
            2 => {
                let id = 1 + r.below(newest);
                if !g.cut.remove(&id) {
                    g.cut.insert(id);
                }
            }
            3..=7 => g.cut.clear(),
            8..=11 => (1..=newest).for_each(|id| {
                if !g.nodes.contains_key(&id) && g.path(id).exists() {
                    g.start(id)
                }
            }),
            12 => {
                // Also while the last change is still going on.
                let old = *g.wanted.iter().nth(r.below(g.wanted.len() as u64) as usize).unwrap();
                let grow = g.wanted.len() < 7 && r.below(3) == 0;
                let shrink = g.wanted.len() > 3 && r.below(3) == 0;
                if !shrink {
                    newest += 1;
                    g.wanted.insert(newest);
                    g.start(newest);
                }
                if shrink || !grow {
                    g.wanted.remove(&old);
                }
                changes += 1;
            }
            13..=54 => g.tick(true),
            55..=99 => {
                if let Some(id) = g.leader() {
                    let node = g.nodes.get_mut(&id).unwrap();
                    let _ = node.voter.propose(step.to_be_bytes().to_vec());
                    g.settle(id);
                }
            }
            _ => {
                if !g.net.is_empty() {
                    // Mostly in order, as on a real connection.
                    let near = match r.below(4) {
                        0 => g.net.len() as u64,
                        _ => 1,
                    };
                    let message = g.net.remove(r.below(near) as usize);
                    match r.below(50) {
                        0 => g.deliver_lost(message),
                        1 => {
                            g.net.push(message.clone());
                            g.deliver(message);
                        }
                        _ => g.deliver(message),
                    }
                }
            }
        }
    }
    g.cut.clear();
    for id in 1..=newest {
        if !g.nodes.contains_key(&id) {
            g.start(id);
        }
    }
    g.until("complete after chaos", true, Group::complete);
    g.write(3);
    (changes, groups.len() - 1, g.log.len())
}

impl Group {
    fn deliver_lost(&mut self, message: Message) {
        if let Some(node) = self.nodes.get_mut(&message.from) {
            match message.has_snapshot() {
                true => node.voter.report_transfer(message.to, false),
                false => node.voter.unreachable(message.to),
            }
        }
    }
}

#[test]
fn groups_change_while_everything_fails() {
    let number = |name, default| std::env::var(name).map_or(default, |v| v.parse().unwrap());
    let (first, seeds, steps) =
        (number("ATTO_SEED", 1), number("ATTO_SEEDS", 6), number("ATTO_STEPS", 8000));
    let runs: Vec<_> = (first..first + seeds)
        .map(|seed| (seed, std::thread::spawn(move || chaos(seed, steps))))
        .collect();
    for (seed, run) in runs {
        let (asked, done, entries) = run.join().unwrap_or_else(|_| panic!("seed {seed}"));
        println!("seed {seed}: {asked} changes asked, {done} made under fire, {entries} entries");
    }
}

/// Five stores that continue at the last state of the group, far ahead of it.
fn begin_again(g: &mut Group) -> u64 {
    const FAR: u64 = 1 << 44;
    let sum = g.nodes.values().max_by_key(|n| n.applied).unwrap().sum;
    (1..=5).for_each(|id| g.stop(id));
    for id in 1..=5 {
        let old = g.path(id).with_extension("old");
        std::fs::create_dir(&old).unwrap();
        for end in ["", "-wal", "-shm"] {
            let name = format!("{id}{end}");
            let _ = std::fs::rename(g.path(id).with_file_name(&name), old.join(name));
        }
        Voter::begin(id, &g.path(id), check, FAR, FAR, image(FAR, sum)).unwrap();
    }
    g.net.clear();
    FAR
}

#[test]
fn a_group_goes_on_from_a_checkpoint_that_it_is_given() {
    let mut g = Group::new();
    g.write(40);
    let far = begin_again(&mut g);
    (1..=5).for_each(|id| g.start(id));
    g.write(40);
    assert!(g.leaders.keys().any(|term| *term > far));
    // A restart finds the same state, and members can change as in any group.
    g.stop(2);
    g.start(2);
    g.stop(3);
    g.replace(3, 6);
    g.start(6);
    g.until("complete", true, Group::complete);
    assert!(g.nodes.values().all(|n| n.applied > far + 40));
}

#[test]
fn a_voter_of_the_old_group_cannot_lead_or_bring_anything_back() {
    let mut g = Group::new();
    g.write(3);
    // It has entries and a term that no backup knows.
    g.cut.extend([1, 2]);
    g.write(30);
    let far = begin_again(&mut g);
    g.cut.clear();
    // The operator starts two with their old stores.
    for id in [4, 5] {
        for end in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(g.path(id).with_file_name(format!("{id}{end}")));
        }
        std::fs::rename(g.path(id).with_extension("old").join(id.to_string()), g.path(id)).unwrap();
    }
    for id in [4, 5] {
        g.start(id);
        let n = g.nodes.get_mut(&id).unwrap();
        // They try first, and go on trying.
        n.voter.campaign().unwrap();
        g.settle(id);
    }
    (1..=3).for_each(|id| g.start(id));
    for _ in 0..200 {
        g.round(false);
        assert!(g.leader().is_none_or(|id| g.nodes[&id].voter.term() > far));
    }
    g.write(5);
    assert!(g.nodes[&g.leader().unwrap()].voter.term() > far);
    assert!((1..=3).all(|id| g.nodes[&id].applied > far));
}

#[test]
fn a_store_begins_only_once_and_only_with_a_good_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let begin = |id, index, term, image| {
        let path = dir.path().join("v");
        Voter::begin(id, &path, check, index, term, image).map(|()| path)
    };
    assert!(begin(6, 9, 9, image(9, 1)).is_err());
    assert!(begin(0, 9, 9, image(9, 1)).is_err());
    assert!(begin(1, 0, 9, image(0, 1)).is_err());
    assert!(begin(1, 9, 0, image(9, 1)).is_err());
    assert!(begin(1, 9, u64::MAX, image(9, 1)).is_err());
    assert!(begin(1, 9, 9, image(8, 1)).is_err());
    assert!(!dir.path().join("v").exists());
    let path = begin(1, 9, 9, image(9, 1)).unwrap();
    let before = std::fs::read(&path).unwrap();
    assert!(begin(1, 20, 20, image(20, 1)).is_err());
    assert!(before == std::fs::read(&path).unwrap());
    let voter = Voter::open_members(1, &path, Some(check)).unwrap();
    assert_eq!((voter.term(), voter.last_index()), (9, 9));
    assert_eq!(voter.checkpoint_data().unwrap(), (9, image(9, 1)));
}
