#[path = "support/process.rs"]
mod process;
use process::{native, start, wait};
use atto_consensus::client::{ActorProxy, PairedProxy};
use atto_transport::{connect, proxy::{ActorPool, Identity}};
use std::{fs, io::{Read, Write}, net::{SocketAddr, TcpListener}, path::Path, time::Duration};

/// Containers and their addresses have fixed names, so one test runs at a time.
static NODES: std::sync::Mutex<()> = std::sync::Mutex::new(());

struct Group {
    peers: [SocketAddr; 5],
    ca: Vec<u8>,
    ids: Vec<(Vec<u8>, Vec<u8>)>,
}

impl Group {
    fn new(root: &Path, group: usize, held: &mut Vec<TcpListener>) -> Self {
        Self::provision(root, group, held, false)
    }
    fn provision(root: &Path, group: usize, held: &mut Vec<TcpListener>, split: bool) -> Self {
        use rcgen::*;
        let mut p = CertificateParams::default();
        p.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let key = KeyPair::generate().unwrap();
        let ca = p.self_signed(&key).unwrap();
        let ids: Vec<_> = (1..=if split { 13 } else { 8 }).map(|id| {
            let k = KeyPair::generate().unwrap();
            let name = format!("voter-{id}.test");
            let mut p = CertificateParams::new(vec![name.clone()]).unwrap();
            p.distinguished_name.push(DnType::CommonName, name);
            (p.signed_by(&k, &ca, &key).unwrap().der().to_vec(), k.serialize_der())
        }).collect();
        let peers: [SocketAddr; 5] = std::array::from_fn(|i| {
            if std::env::var_os("ATTO_BRIDGE").is_some() {
                if native(i+1) {
                    format!("172.29.156.1:{}", 17601 + i + group*10).parse().unwrap()
                } else {
                    format!("172.29.156.{}:{}", i+11 + if split { 10*group } else { 0 }, 7500 + group).parse().unwrap()
                }
            } else {
                let socket = TcpListener::bind("127.0.0.1:0").unwrap();
                let addr = socket.local_addr().unwrap();
                held.push(socket);
                addr
            }
        });
        for i in 0..5 {
            let dir = root.join(i.to_string()).join(format!("group-{group}"));
            fs::create_dir_all(&dir).unwrap();
            fs::write(dir.join("ca.der"), ca.der()).unwrap();
            fs::write(dir.join("key.der"), &ids[i].1).unwrap();
            for (j, (cert, _)) in ids.iter().enumerate() {
                fs::write(dir.join(format!("{}.der", j+1)), cert).unwrap();
            }
            fs::write(dir.join("peers"), peers.iter().enumerate().map(|(slot, addr)| {
                if slot != i && addr.ip().is_loopback() {
                    format!("localhost:{}", addr.port())
                } else { addr.to_string() }
            }).collect::<Vec<_>>().join("\n")).unwrap();
        }
        Self { peers, ca: ca.der().to_vec(), ids }
    }

    fn identity(&self, role: usize) -> Identity {
        Identity { ca: self.ca.clone(), leaf: self.ids[role-1].0.clone(), key: self.ids[role-1].1.clone() }
    }

    fn proxy(&self) -> ActorProxy {
        ActorProxy::new(self.peers, self.identity(6), self.identity(7))
    }

    fn status(&self, i: usize) -> Option<[u64; 10]> {
        let m = self.identity(6);
        let mut io = connect(self.peers[i], format!("voter-{}.test", i+1), m.ca, m.leaf, m.key).ok()?;
        let mut result = [0; 10];
        for v in &mut result {
            let mut buf = [0; 8];
            io.read_exact(&mut buf).ok()?;
            *v = u64::from_be_bytes(buf);
        }
        Some(result)
    }

    fn move_key(&self, route: atto_consensus::client::MobileRoute, key:u64) -> bool {
        let m = self.identity(8);
        let mut io = connect(self.peers[route.owner as usize-1],format!("voter-{}.test",route.owner),
            m.ca,m.leaf,m.key).unwrap();
        for word in [0,u64::from_be_bytes(*b"ATTOMOV2"),route.term,key,route.generation] {
            io.write_all(&word.to_be_bytes()).unwrap();
        }
        let mut ack = [0];
        io.read_exact(&mut ack).unwrap();
        ack == [1]
    }

    fn roam_status(&self, i:usize) -> Option<(u64,u64)> {
        let m = self.identity(6);
        let mut io = connect(self.peers[i],format!("voter-{}.test",i+1),m.ca,m.leaf,m.key).ok()?;
        let mut data = [0;352];
        io.read_exact(&mut data).ok()?;
        Some((u64::from_be_bytes(data[96..104].try_into().ok()?),
            u64::from_be_bytes(data[104..112].try_into().ok()?)))
    }

    fn freeze(&self, leader: u64, term: u64, actor: u64) -> bool {
        let m = self.identity(8);
        let mut io = connect(self.peers[leader as usize-1], format!("voter-{leader}.test"), m.ca, m.leaf, m.key).unwrap();
        io.write_all(&0u64.to_be_bytes()).unwrap();
        io.write_all(b"ATTOMOV1").unwrap();
        io.write_all(&term.to_be_bytes()).unwrap();
        io.write_all(&actor.to_be_bytes()).unwrap();
        io.flush().unwrap();
        let mut ack = [0];
        io.read_exact(&mut ack).unwrap();
        ack == [1]
    }

    fn transfer(&self, leader: u64, term: u64, target: u64) -> bool {
        let m = self.identity(8);
        let mut io = connect(self.peers[leader as usize-1], format!("voter-{leader}.test"), m.ca, m.leaf, m.key).unwrap();
        io.write_all(&term.to_be_bytes()).unwrap();
        io.write_all(&target.to_be_bytes()).unwrap();
        io.flush().unwrap();
        let mut ack = [0];
        io.read_exact(&mut ack).unwrap();
        ack == [1]
    }
}

#[test]
fn paired_groups_move_and_recover_independently() {
    let _turn = NODES.lock().unwrap_or_else(|failed| failed.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let mut held = vec![];
    let a = Group::new(dir.path(), 0, &mut held);
    let b = Group::new(dir.path(), 1, &mut held);
    drop(held);
    let launch = |i: usize| Some(start(&dir.path().join(i.to_string()), i+1, a.peers[i], true));
    let mut nodes: Vec<_> = (0..5).map(launch).collect();
    let mut proxy = PairedProxy::new([a.proxy(), b.proxy()]);
    let budget = Duration::from_secs(25);
    let (old, epoch) = proxy.send(6, 1, 10, budget).unwrap();
    let stable = proxy.send(7, 1, 10, budget).unwrap();
    wait("all voters ready before transfer", || {
        (0..5).all(|i| a.status(i).is_some_and(|s| s[6] == 10)
            && b.status(i).is_some_and(|s| s[7] == 10)).then_some(())
    });
    // Even with the right server CA a client from the other domain cannot
    // obtain the monitor response.
    let mut route = proxy.send_roaming(264,1,11,budget).unwrap();
    let deliveries: Vec<_> = (264..280).rev().map(|key| (key,1,11)).collect();
    assert!(proxy.send_mobile_batch(&[(264,1,11),(264,1,12)],budget).is_err());
    assert!(proxy.send_mobile_batch(&[(263,1,11)],budget).is_err());
    assert_eq!(proxy.mobile_stats(),Default::default());
    let first = proxy.send_mobile_batch(&deliveries,budget).unwrap();
    for (receipt,item) in first.iter().zip(&deliveries) {
        let r = receipt.as_ref().unwrap();
        assert_eq!((r.side,r.generation),((item.0%2) as u16,1));
    }
    let before = proxy.mobile_stats();
    assert_eq!(proxy.send_mobile_batch(&deliveries,budget).unwrap(), first);
    let after = proxy.mobile_stats();
    assert_eq!(after.refreshes,before.refreshes);
    assert_eq!(after.sessions,before.sessions);
    assert_eq!(after.flights,before.flights+2);
    println!("generation_batch: 16 actors, warm replay on two sessions, {after:?}");
    for (seq,value) in [(2,3),(3,7),(4,2),(5,1)] {
        let previous = route;
        let src = [&a,&b][route.side as usize];
        assert!(src.move_key(route,264));
        route = wait("new committed generation", || proxy.mobile_route(264)
            .filter(|r| r.generation == previous.generation+1 && r.side != previous.side));
        if route.generation >= 3 {
            let stale = atto_consensus::client::MobileRoute { generation: route.generation-2, ..route };
            assert_eq!(proxy.send_at_generation(stale,264,seq,99,u64::MAX), Ok(Receipt::Stale));
            assert!(![&a,&b][route.side as usize].move_key(stale,264));
        }
        // The cache still points at the pre-move owner. Preserve successes
        // from both groups while retrying only the stale entry.
        let applied = proxy.send_mobile_batch(&[(265,seq,1),(264,seq,value),(266,seq,2)],budget).unwrap();
        assert_eq!(applied[1],Ok(route));
        for i in [0,2] { assert_eq!(applied[i].as_ref().unwrap().generation,1); }
    }
    let check_roam = |expected| wait("roaming actor convergence", || {
        (0..5).all(|i| a.roam_status(i) == Some((5,expected)) &&
            b.roam_status(i) == Some((0,0))).then_some(())
    });
    check_roam(233);
    println!("roaming key 264 crossed four live barriers, stale generations rejected");
    let wrong = b.identity(6);
    if let Ok(mut stream) = connect(a.peers[old as usize - 1], format!("voter-{old}.test"),
        a.ca.clone(), wrong.leaf, wrong.key) {
        assert!(stream.read_exact(&mut [0u8; 8]).is_err());
    }
    use atto_transport::pipeline::{Pipeline, Kind as Receipt};
    for (group, route, first) in [(&a, (old, epoch), 8u64), (&b, stable, 9u64)] {
        let mut pipe = Pipeline::open(group.peers[route.0 as usize - 1],
            group.identity(7), route.0, route.1).unwrap();
        for base in (first..=263).step_by(32) {
            let batch: Vec<_> = (0..16).map(|i| {
                let id = base + 2*i;
                (id, 1, id)
            }).collect();
            assert_eq!(pipe.send(&batch, u64::MAX).unwrap(), vec![Receipt::Processed; 16]);
        }
        assert_eq!(pipe.send(&[(first, 1, first), (first+1, 1, first+1)], u64::MAX).unwrap(),
            vec![Receipt::Processed, Receipt::Stale]);
    }
    println!("flight delivery verified for 256 keys across two groups");
    use atto_transport::proxy::Failure;
    assert_eq!(proxy.send_batch(&[(8, 2, 90), (8, 2, 91)], budget), Err(Failure::Invalid));
    let replay = [(9, 1, 9), (8, 1, 8)];
    assert_eq!(proxy.send_batch(&replay, budget).unwrap(), vec![Ok(stable), Ok((old, epoch))]);
    // Outlive the daemon's five-second idle read timeout. Reopening the
    // pipeline must work even while the sequential pool has the same term.
    std::thread::sleep(Duration::from_secs(6));
    assert_eq!(proxy.send_batch(&replay, budget).unwrap(), vec![Ok(stable), Ok((old, epoch))]);
    println!("batch proxy reconnected both idle sessions at unchanged terms");
    let target = (1..=5).find(|&n| n != old && n != stable.0).unwrap();
    let mut misrouted = ActorPool::new(vec![7], 2, 3, a.identity(7)).unwrap();
    assert!(misrouted.install(epoch, old, vec![(a.peers[old as usize-1], format!("voter-{old}.test"))]));
    assert_eq!(misrouted.send(7, 1, 99, u64::MAX), Ok(wire_legacy::Kind::Stale));
    assert!(!a.transfer(old, epoch - 1, target));
    assert!(a.transfer(old, epoch, target));
    assert_eq!(proxy.send(7, 2, 3, budget).unwrap(), stable);
    let moved = proxy.send(6, 1, 10, budget).unwrap();
    assert_eq!(moved.0, target);
    assert!(moved.1 > epoch);
    assert_eq!(proxy.send(6, 2, 5, budget).unwrap(), moved);
    println!("transferred group 0 {old}/{epoch} -> {moved:?}, group 1 stayed {stable:?}");
    let lost = target as usize - 1;
    assert_eq!(proxy.send_batch(&replay, budget).unwrap(), vec![Ok(stable), Ok(moved)]);
    nodes[lost] = None;
    assert_eq!(proxy.send(7, 3, 8, budget).unwrap(), stable);
    let elected = proxy.send(6, 2, 5, budget).unwrap();
    assert_eq!(proxy.send_batch(&replay, budget).unwrap(), vec![Ok(stable), Ok(elected)]);
    assert_ne!(elected.0, target);
    assert!(elected.1 > moved.1);
    for seq in 3..=72 { proxy.send(6, seq, 1, budget).unwrap(); }
    nodes[lost] = launch(lost);
    let converge = |sum, fold| wait("independent actor states", || {
        (0..5).all(|i| a.status(i).is_some_and(|s| s[6] == sum && s[7] == 0)
            && b.status(i).is_some_and(|s| s[6] == 0 && s[7] == fold)).then_some(())
    });
    converge(85, 54);
    let check_keys = |factor: u64, extra: u64| {
        for (group, group_ref) in [&a, &b].into_iter().enumerate() {
            let total: u64 = (8..=263).filter(|key| key % 2 == group as u64)
                .map(|key| key*factor + extra).sum();
            wait("virtual actor state", || {
                (0..5).all(|i| group_ref.status(i).is_some_and(|v|
                    v[8] == 128 && v[9] == total)).then_some(())
            });
        }
    };
    check_keys(1, 0);
    drop(nodes);
    let mut cold: Vec<_> = (0..5).map(launch).collect();
    proxy.send(6, 72, 1, budget).unwrap();
    proxy.send(7, 3, 8, budget).unwrap();
    proxy.send(6, 73, 2, budget).unwrap();
    proxy.send(7, 4, 12, budget).unwrap();
    converge(87, 120);
    check_keys(1, 0);
    for id in (8..=263).rev() {
        proxy.send(id, 1, id, budget).unwrap();
    }
    for first in (8u64..=263).step_by(16) {
        let batch: Vec<_> = (first..first+16).rev().map(|id| (id, 2, 3)).collect();
        let replies = proxy.send_batch(&batch, budget).unwrap();
        assert_eq!(replies.len(), batch.len());
        assert!(replies.iter().all(Result::is_ok));
    }
    println!("batch proxy recovered across transfer, leader death and cold restart");
    check_keys(2, 3);
    println!("virtual keys 256 restored across two groups, replayed and advanced");
    println!("paired groups recovered sum 87 and fold 120 after controlled transfer, owner death and full restart");

    let leader = |g: &Group| wait("serving leader", || (0..5).find_map(|i| {
        let s = g.status(i)?;
        (s[0] == 1).then_some((i as u64 + 1, s[1]))
    }));
    let (owner, term) = leader(&a);
    let (other, other_term) = leader(&b);
    assert!(!a.freeze(owner, term - 1, 8));
    assert!(!b.freeze(other, other_term, 8));
    assert!(!a.freeze(owner, term, 9));
    let mut dest = Pipeline::open(b.peers[other as usize-1], b.identity(7), other, other_term).unwrap();
    assert_eq!(dest.send(&[(8,3,7)], u64::MAX).unwrap(), vec![Receipt::Stale]);
    let down: Vec<_> = (0..5).filter(|&i| i+1 != owner as usize && i+1 != other as usize).take(2).collect();
    for &i in &down { cold[i] = None; }
    assert!(a.freeze(owner, term, 8));
    wait("source barrier on quorum", || {
        (0..5).filter(|i| !down.contains(i)).all(|i| a.status(i).is_some_and(|s| s[8] == 127)).then_some(())
    });
    let mut old_session = Pipeline::open(a.peers[owner as usize-1], a.identity(7), owner, term).unwrap();
    assert_eq!(old_session.send(&[(8,3,99)], u64::MAX).unwrap(), vec![Receipt::Stale]);
    cold[owner as usize-1] = None;
    assert!(proxy.send(8, 3, 7, Duration::from_secs(1)).is_err());
    // Restore all voters. The original proxy still has the old placement.
    for i in 0..5 { if cold[i].is_none() { cold[i] = launch(i); } }
    let receipts = proxy.send_batch(&[(8,3,7), (9,2,3), (10,2,3)], budget).unwrap();
    assert_eq!(receipts.len(), 3);
    assert!(receipts.iter().all(Result::is_ok), "{receipts:?}");
    let verify = |expected: u64| {
        let left: u64 = (10..=262).step_by(2).map(|n| 2*n + 3).sum();
        let right: u64 = (9..=263).step_by(2).map(|n| 2*n + 3).sum();
        wait("handoff converged on every replica", || {
            (0..5).all(|i| a.status(i).is_some_and(|s| s[8] == 127 && s[9] == left)
                && b.status(i).is_some_and(|s| s[8] == 129 && s[9] == right + expected)).then_some(())
        });
    };
    verify(45);
    drop(cold);
    let _restored: Vec<_> = (0..5).map(launch).collect();
    let mut fresh = PairedProxy::new([a.proxy(), b.proxy()]);
    fresh.send(8, 3, 7, budget).unwrap();
    fresh.send(8, 4, 2, budget).unwrap();
    verify(92);
    println!("live move 8: fenced source, minority denied, recovered 19 -> 45 -> 92");

    check_roam(233);
    fresh.send(264,5,1,budget).unwrap();
    fresh.send(264,6,4,budget).unwrap();
    check_roam(470);
    println!("roaming key 264 recovered generation 5 after checkpoints and restart");
    drop(_restored);
    qualify_empty_pair();
    disjoint_groups();
}

fn qualify_empty_pair() {
    let dir = tempfile::tempdir().unwrap();
    let mut held = vec![];
    let groups = [Group::new(dir.path(), 0, &mut held), Group::new(dir.path(), 1, &mut held)];
    let client = dir.path().join("client");
    for (i, group) in groups.iter().enumerate() {
        let path = client.join(format!("group-{i}"));
        fs::create_dir_all(&path).unwrap();
        fs::write(path.join("ca.der"), &group.ca).unwrap();
        fs::write(path.join("peers"), group.peers.iter().map(ToString::to_string)
            .collect::<Vec<_>>().join("\n")).unwrap();
        for role in 6..=if i == 0 { 8 } else { 7 } {
            let m = group.identity(role);
            fs::write(path.join(format!("{role}.der")), m.leaf).unwrap();
            fs::write(path.join(format!("{role}.key.der")), m.key).unwrap();
        }
    }
    drop(held);
    let _nodes: Vec<_> = (0..5).map(|i| start(&dir.path().join(i.to_string()),
        i+1, groups[0].peers[i], true)).collect();
    let check = |mode| std::process::Command::new(env!("CARGO_BIN_EXE_atto-qualify"))
        .arg(mode).arg(&client).status().unwrap().success();
    let distinct = std::env::var_os("ATTO_BRIDGE").is_some() && !process::mixed();
    if distinct {
        assert!(check("--move-on-empty-cluster"));
    } else {
        assert!(!check("--move-on-empty-cluster"));
        assert!(check("--local-fixture"));
    }
}

fn disjoint_groups() {
    let dir = tempfile::tempdir().unwrap();
    let mut held = vec![];
    let source = Group::provision(dir.path(), 0, &mut held, true);
    let target = Group::provision(dir.path(), 1, &mut held, true);
    let path = |i: usize, g: usize| dir.path().join(i.to_string()).join(format!("group-{g}"));
    for i in 0..5 {
        for side in 0..2 {
            let here = path(i, side);
            let other = if side == 0 { &target } else { &source };
            let peer = here.join("remote");
            fs::create_dir(&peer).unwrap();
            fs::write(peer.join("ca.der"), &other.ca).unwrap();
            fs::write(peer.join("peers"), other.peers.iter().map(ToString::to_string)
                .collect::<Vec<_>>().join("\n")).unwrap();
            for j in 1..=8 {
                fs::write(peer.join(format!("{j}.der")), &other.ids[j-1].0).unwrap();
            }
            fs::create_dir(here.join("readers")).unwrap();
            for j in 1..=5 {
                fs::write(here.join(format!("readers/{j}.der")), &source.ids[7+j].0).unwrap();
            }
            fs::create_dir(here.join("reverse")).unwrap();
            for j in 1..=5 {
                fs::write(here.join(format!("reverse/{j}.der")), &target.ids[7+j].0).unwrap();
            }
            if side == 1 { fs::write(here.join("reader.key.der"), &source.ids[8+i].1).unwrap(); }
            else { fs::write(here.join("reverse.key.der"), &target.ids[8+i].1).unwrap(); }
        }
    }
    drop(held);
    let start_group = |side: usize| {
        let (group, mode) = if side == 0 { (&source, "--source") } else { (&target, "--destination") };
        (0..5).map(|i| process::spawn_voter(&path(i, side), i+1, group.peers[i], Some(mode)))
            .collect::<Vec<_>>()
    };
    let src = start_group(0);
    let dst = start_group(1);
    let budget = Duration::from_secs(35);
    let new_proxy = || PairedProxy::new([source.proxy(), target.proxy()]);
    let mut proxy = new_proxy();
    let (leader, term) = proxy.send(8, 1, 11, budget).unwrap();
    proxy.send(262, 1, 5, budget).unwrap();
    proxy.send(9, 1, 4, budget).unwrap();
    let agree = |group: &Group, count, total| wait("disjoint group convergence", || {
        (0..5).all(|i| group.status(i).is_some_and(|s| s[8] == count && s[9] == total)).then_some(())
    });
    agree(&source, 2, 16);
    agree(&target, 1, 4);
    use atto_transport::pipeline::Kind;
    let mut route = proxy.send_roaming(264,1,11,budget).unwrap();
    for (seq,value) in [(2,3),(3,7)] {
        let old = route;
        assert!([&source,&target][old.side as usize].move_key(old,264));
        route = wait("independent group install", || proxy.mobile_route(264)
            .filter(|r| r.generation == old.generation+1 && r.side != old.side));
        assert_eq!(proxy.send_at_generation(old,264,seq,99,u64::MAX), Ok(Kind::Stale));
        proxy.send(264,seq,value,budget).unwrap();
    }
    let verify_mobile = |generation, state| wait("independent move replicated", || {
        (0..5).all(|i| source.roam_status(i) == Some((generation,state)) &&
            target.roam_status(i) == Some((0,0))).then_some(())
    });
    verify_mobile(3,57);
    println!("independent move: 264 crossed both ways, two stale writes rejected, state 57");
    // No destination quorum exists at the time of either source barrier.
    drop(dst);
    assert!(source.freeze(leader, term, 8));
    assert!(source.freeze(leader, term, 262));
    agree(&source, 0, 0);
    assert!(source.move_key(route,264));
    wait("irreversible freeze with destination offline", || {
        (0..5).all(|i| source.roam_status(i) == Some((0,0))).then_some(())
    });
    drop(src);
    let src = start_group(0);
    let dst = start_group(1);
    agree(&target, 3, 20);
    wait("frozen export reconstructed after restart", || {
        (0..5).all(|i| target.roam_status(i) == Some((4,57))).then_some(())
    });
    drop(src);
    let batch = proxy.send_batch(&[(8,1,11), (9,2,3), (262,2,1), (10,1,99)], Duration::from_secs(15)).unwrap();
    assert_eq!(batch.len(), 4);
    assert!(batch[..3].iter().all(Result::is_ok), "{batch:?}");
    assert!(batch[3].is_err());
    println!("disjoint batch: moved and local keys acknowledged, offline unmoved key refused");
    agree(&target, 3, 33);
    drop(dst);
    let _dst = start_group(1);
    let mut fresh = new_proxy();
    // Measure the delivery budget after cold startup and leader election.
    // The fresh Proxy still has no route or connection to either group.
    wait("cold destination elected after restart", || {
        (0..5).any(|i| target.status(i).is_some_and(|s| s[0] == 1 && s[1] != 0)).then_some(())
    });
    assert_eq!(fresh.mobile_stats(),Default::default());
    let partial = fresh.send_mobile_batch(&[(264,3,7),(268,1,17)],Duration::from_secs(3)).unwrap();
    assert_eq!(partial[0].as_ref().unwrap().generation,4);
    assert_eq!(partial[1],Err(atto_transport::proxy::Failure::Unavailable));
    fresh.send(264,4,2,budget).unwrap();
    wait("generation survives cold destination", || {
        (0..5).all(|i| target.roam_status(i) == Some((4,116))).then_some(())
    });
    println!("independent move: generation 4, cold destination, duplicate replay, state 116");
    fresh.send(8, 1, 11, budget).unwrap();
    fresh.send(8, 2, 3, budget).unwrap();
    fresh.send(262, 2, 1, budget).unwrap();
    agree(&target, 3, 47);
    println!("disjoint groups: 10 voters, two transferred keys, source offline, cold destination and fresh Proxy");
}

#[test]
fn a_transfer_lands_on_its_target_after_links_went_idle() {
    let _turn = NODES.lock().unwrap_or_else(|failed| failed.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let mut held = vec![];
    let a = Group::new(dir.path(), 0, &mut held);
    let _b = Group::new(dir.path(), 1, &mut held);
    drop(held);
    let _nodes: Vec<_> = (0..5).map(|i| start(&dir.path().join(i.to_string()), i+1, a.peers[i], true)).collect();
    let mut proxy = a.proxy();
    let budget = Duration::from_secs(25);
    let mut seq = 1;
    let mut owner = proxy.send(6, seq, 1, budget).unwrap();
    // Every node leads once, so that each one has a connection to each other one.
    // Followers do not talk to each other afterwards, and a node closes a
    // connection that was silent for five seconds.
    for round in 0..2 {
        if round == 1 { std::thread::sleep(Duration::from_secs(7)); }
        for _ in 0..5 {
            let target = owner.0 % 5 + 1;
            wait("the target has everything", || a.status(target as usize - 1)
                .is_some_and(|s| s[6] == seq).then_some(()));
            assert!(a.transfer(owner.0, owner.1, target));
            seq += 1;
            let next = proxy.send(6, seq, 1, budget).unwrap();
            if round == 1 { assert_eq!(next, (target, owner.1 + 1), "transfer from {owner:?}"); }
            owner = next;
        }
    }
}
