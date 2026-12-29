use atto_consensus::Voter;
fn pump(nodes: &mut [Voter], cut: bool) {
    for _ in 0..100 {
        let mut messages = vec![];
        for node in nodes.iter_mut() {
            messages.extend(node.flush().unwrap());
        }
        if messages.is_empty() {
            return;
        }
        for m in messages {
            if !cut || (m.from <= 2) == (m.to <= 2) {
                nodes[m.to as usize - 1].step(m.from, m).unwrap()
            }
        }
    }
    panic!("failed to quiesce")
}
#[test]
fn partition_overwrite_and_restart() {
    for _ in 0..32 {
        schedule();
    }
}
fn schedule() {
    let dir = tempfile::tempdir().unwrap();
    let open = || {
        (1..=5)
            .map(|i| Voter::open(i, &dir.path().join(i.to_string())).unwrap())
            .collect::<Vec<_>>()
    };
    let mut n = open();
    n[0].campaign().unwrap();
    pump(&mut n, false);
    assert!(n[0].leader());
    n[0].propose(vec![1]).unwrap();
    pump(&mut n, false);
    n[0].propose(vec![2]).unwrap();
    pump(&mut n, true);
    let values = |v: &Voter| {
        v.committed(0)
            .unwrap()
            .into_iter()
            .flat_map(|(_, v)| v)
            .collect::<Vec<_>>()
    };
    assert_eq!(values(&n[0]), [1]);
    for _ in 0..150 {
        if n[2..].iter().any(Voter::leader) {
            break;
        }
        for v in &mut n[2..] {
            v.tick()
        }
        pump(&mut n, true);
    }
    let i = (2..5).find(|&i| n[i].leader()).unwrap();
    n[i].propose(vec![3]).unwrap();
    pump(&mut n, true);
    assert_eq!(values(&n[i]), [1, 3]);
    for _ in 0..5 {
        n[i].tick();
        pump(&mut n, false)
    }
    for v in &n {
        assert_eq!(values(v), [1, 3]);
    }
    drop(n);
    for v in open() {
        assert_eq!(values(&v), [1, 3]);
    }
}
