use atto_consensus::Voter;
use std::collections::VecDeque;

fn valid(i: u64, data: &[u8]) -> bool {
    data == i.to_be_bytes()
}

fn pump(nodes: &mut [Voter]) -> usize {
    let mut count = 0;
    let mut messages = VecDeque::new();
    for _ in 0..500 {
        for v in nodes.iter_mut() {
            messages.extend(v.flush().unwrap());
        }
        let Some(m) = messages.pop_front() else { return count };
        if m.to > nodes.len() as u64 {
            nodes[m.from as usize - 1].unreachable(m.to);
            continue;
        }
        if m.has_snapshot() {
            let mut corrupt = m.clone();
            corrupt.mut_snapshot().data = vec![0].into();
            assert!(nodes[m.to as usize - 1].step(m.from, corrupt).is_err());
            nodes[m.from as usize - 1].report_transfer(m.to, true);
            count += 1;
        }
        nodes[m.to as usize - 1].step(m.from, m).unwrap();
    }
    panic!("raft failed to settle")
}

#[test]
fn compact_install_restart_and_continue() {
    let root = tempfile::tempdir().unwrap();
    let open = |id: u64| Voter::open_with(id, &root.path().join(id.to_string()), Some(valid)).unwrap();
    let mut nodes: Vec<_> = (1..=4).map(open).collect();
    nodes[0].campaign().unwrap();
    pump(&mut nodes);
    assert!(nodes[0].leader());
    for i in 1..=20 {
        nodes[0].propose(vec![i]).unwrap();
        pump(&mut nodes);
    }
    let index = nodes[0].committed(0).unwrap().last().unwrap().0;
    assert_eq!(index, 21);
    for v in &mut nodes {
        assert!(v.checkpoint(index + 1, vec![0]).is_err());
        assert!(v.checkpoint(index, vec![0]).is_err());
        v.checkpoint(index, index.to_be_bytes().to_vec()).unwrap();
        assert!(v.committed(0).is_err());
    }
    nodes.push(open(5));
    let mut transfers = 0;
    for _ in 0..8 {
        nodes[0].tick();
        transfers += pump(&mut nodes);
        if nodes[4].checkpoint_index() == index { break; }
    }
    assert!(transfers > 0);
    assert_eq!(nodes[4].checkpoint_index(), index);
    nodes[0].propose(vec![99]).unwrap();
    pump(&mut nodes);
    drop(nodes);
    for id in 1..=5 {
        let v = open(id);
        assert_eq!(v.checkpoint_data().unwrap(), (index, index.to_be_bytes().to_vec()));
        assert_eq!(v.committed(index).unwrap(), vec![(index + 1, vec![99])]);
        drop(v);
        let db = rusqlite::Connection::open(root.path().join(id.to_string())).unwrap();
        let n: u64 = db.query_row("SELECT count(*) FROM log", [], |r| r.get(0)).unwrap();
        assert_eq!(n, 1);
    }
    println!("five durable checkpoints at {index}, {transfers} transfers, one suffix entry each");
}

#[test]
fn abort_after_image_write_leaves_old_prefix_recoverable() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("1");
    let mut nodes: Vec<_> = (1..=5).map(|id| {
        Voter::open_with(id, &dir.path().join(id.to_string()), Some(valid)).unwrap()
    }).collect();
    nodes[0].campaign().unwrap();
    pump(&mut nodes);
    nodes[0].propose(vec![42]).unwrap();
    pump(&mut nodes);
    let original = nodes[0].committed(0).unwrap();
    let end = original.last().unwrap().0;
    drop(nodes);
    {
        let db = rusqlite::Connection::open(&path).unwrap();
        db.execute_batch("CREATE TRIGGER simulated_failure BEFORE DELETE ON log
            BEGIN SELECT RAISE(ABORT, 'fail between image and compaction'); END;").unwrap();
    }
    {
        let mut v = Voter::open_with(1, &path, Some(valid)).unwrap();
        v.flush().unwrap();
        assert!(v.checkpoint(end, end.to_be_bytes().to_vec()).is_err());
        assert!(v.committed(0).is_err());
    }
    let v = Voter::open_with(1, &path, Some(valid)).unwrap();
    assert_eq!(v.checkpoint_index(), 0);
    assert_eq!(v.committed(0).unwrap(), original);
}

#[test]
fn two_groups_move_one_owner_without_changing_the_other() {
    let root = tempfile::tempdir().unwrap();
    let open = |group| (1..=5).map(|id| {
        Voter::open_scoped(id, &root.path().join(format!("{group}-{id}")), None, Some(group)).unwrap()
    }).collect::<Vec<_>>();
    let mut a = open(0);
    let mut b = open(1);
    a[0].campaign().unwrap();
    b[1].campaign().unwrap();
    pump(&mut a);
    pump(&mut b);
    let ta = a[0].term();
    let tb = b[1].term();
    assert!(!a[0].transfer(ta - 1, 3));
    assert!(!a[0].transfer(ta, 1));
    assert!(!a[0].transfer(ta, 6));
    assert!(a[0].transfer(ta, 3));
    assert!(a[0].draining());
    b[1].propose(vec![9]).unwrap();
    pump(&mut b);
    pump(&mut a);
    assert!(a[2].leader() && a[2].term() > ta);
    assert!(b[1].leader() && b[1].term() == tb);
    assert_eq!(b[3].committed(0).unwrap().last().unwrap().1, vec![9]);
    drop(a);
    let path = root.path().join("0-1");
    assert!(Voter::open_scoped(1, &path, None, Some(1)).is_err());
    assert!(Voter::open(1, &path).is_err());
    assert!(Voter::open_scoped(1, &path, None, Some(0)).is_ok());
    let legacy = root.path().join("single");
    drop(Voter::open(1, &legacy).unwrap());
    assert!(Voter::open_scoped(1, &legacy, None, Some(0)).is_err());
}
