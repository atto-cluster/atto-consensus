//! Real SQLite-backed voters with deterministic in-process message delivery.
//! The test supplies authenticated source identity and command framing.
use atto_consensus::Voter;
use atto_node::{guest::{Program, Reducer}, mobile::Mobile, Outcome};
use atto_registry::{balance::{plan, Sample}, layout::Layout, migration::Fence};
use std::path::Path;

struct Fold;
impl Program for Fold {
    const SCHEMA: u64 = 701;
    const SOURCE: &'static str = include_str!("../guests/fold.atto");
}
type Key = Mobile<Reducer<Fold>>;

struct Group {
    side: u16,
    voters: Vec<Voter>,
}
impl Group {
    fn open(root: &Path, side: u16) -> Self {
        let voters = (1..=5).map(|id| Voter::open_scoped(id,
            &root.join(format!("{side}-{id}.db")), None, Some(side)).unwrap()).collect();
        let mut group = Self { side, voters };
        group.drain();
        group.voters[0].campaign().unwrap();
        group.drain();
        assert!(group.voters[0].leader());
        group
    }

    fn drain(&mut self) {
        for _ in 0..100 {
            let mut messages = Vec::new();
            for v in &mut self.voters { messages.extend(v.flush().unwrap()); }
            if messages.is_empty() { return; }
            for m in messages {
                self.voters[m.to as usize - 1].step(m.from, m).unwrap();
            }
        }
        panic!("Raft failed to quiesce");
    }

    fn replay(&self) -> (Key, bool) {
        let mut images = Vec::new();
        let mut last = None;
        for voter in &self.voters {
            let mut actor = Key::new(8,0,self.side).unwrap();
            let mut accepted = false;
            for (_, data) in voter.committed(0).unwrap() {
                let Some((&tag, body)) = data.split_first() else { continue };
                accepted = match (tag,body) {
                    (1,[epoch,seq,value]) => actor.deliver(*epoch as u64,*seq as u64,*value as u64)
                        == Outcome::Applied,
                    (2,[epoch]) => actor.freeze(*epoch as u64),
                    (3, image) => actor.install(self.side ^ 1, image),
                    _ => panic!("invalid command"),
                };
            }
            images.push((actor.image(), accepted));
            last = Some((actor, accepted));
        }
        assert!(images.windows(2).all(|pair| pair[0] == pair[1]));
        last.unwrap()
    }

    fn commit(&mut self, data: Vec<u8>, expected: bool) -> Key {
        let before = self.voters[0].last_index();
        self.voters[0].propose(data.clone()).unwrap();
        self.drain();
        for v in &self.voters {
            assert_eq!(v.committed(before).unwrap(), vec![(before+1,data.clone())]);
        }
        let (actor, changed) = self.replay();
        assert_eq!(changed, expected);
        actor
    }
}

#[test]
fn repeated_move_two_durable_quorums_restart_and_reject_replays() {
    let root = tempfile::tempdir().unwrap();
    let open = || [Group::open(root.path(),0), Group::open(root.path(),1)];
    let mut groups = open();
    let mut delayed = Vec::new();
    let mut value = 0u64;
    let bucket = Layout::paired().shard(8).unwrap();
    for epoch in 1u8..=4 {
        let src = (epoch as usize - 1) % 2;
        let dst = 1-src;
        let route = Fence { bucket, group: src as u16, generation: epoch as u64 };
        let samples = [
            Sample { source: route, weight: 3, movable_after: 0 },
            Sample { source: Fence {bucket: bucket ^ 2, ..route}, weight: 7, movable_after: 20 },
        ];
        let proposal = plan(&samples,10,10,1,1,false).unwrap().unwrap();
        assert_eq!(proposal.source,route);
        assert_eq!(proposal.target as usize,dst);
        let actor = groups[src].commit(vec![1,epoch,epoch,epoch],true);
        value = 2*value + epoch as u64;
        assert_eq!(actor.state().unwrap(),value.to_be_bytes());
        let frozen = groups[src].commit(vec![2,proposal.source.generation as u8],true);
        assert!(!frozen.active());
        groups[src].commit(vec![1,epoch,epoch+1,99],false);
        drop(groups);
        groups = open();
        let image = groups[src].replay().0.export().unwrap();
        assert_eq!(image,frozen.export().unwrap());
        assert!(!groups[dst].replay().0.active());
        if epoch >= 3 {
            let stale: &Vec<u8> = &delayed[epoch as usize - 3];
            groups[dst].commit(stale.clone(),false);
        }
        let mut install = vec![3];
        install.extend(image);
        let installed = groups[dst].commit(install.clone(),true);
        assert_eq!(installed.state().unwrap(),value.to_be_bytes());
        groups[dst].commit(install.clone(),false);
        groups[dst].commit(vec![1,epoch+1,epoch,epoch],false);
        delayed.push(install);
    }
    drop(groups);
    let final_pair = open();
    assert_eq!(final_pair[0].replay().0.state().unwrap(),26u64.to_be_bytes());
    assert!(!final_pair[1].replay().0.active());
    println!("repeated_move four moves, five full restarts, ten durable voters");
}
