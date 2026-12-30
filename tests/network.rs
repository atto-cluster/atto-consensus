use atto_transport::{connect, proxy::Identity};

use std::{
    fs,
    io::Read,
    net::{SocketAddr, TcpListener},
    path::Path,
    process::{Child, Command},
    thread,
    time::{Duration, Instant},
};
struct Node {
    child: Child,
    container: Option<String>,
}
impl Drop for Node {
    fn drop(&mut self) {
        if let Some(name) = &self.container {
            let _ = Command::new("docker").args(["rm", "-f", name]).status();
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
fn mixed() -> bool {
    std::env::var_os("ATTO_MIXED").is_some()
}
fn native(id: usize) -> bool {
    mixed() && id <= 2
}
fn start(dir: &Path, id: usize, addr: SocketAddr) -> Node {
    let mut container = None;
    let mut cmd = if let Some(net) = std::env::var("ATTO_BRIDGE").ok().filter(|_| !native(id)) {
        let name = format!("{net}-{id}");
        let mut c = Command::new("docker");
        #[cfg(unix)]
        let user = {
            use std::os::unix::fs::MetadataExt;
            let m = dir.metadata().unwrap();
            format!("{}:{}", m.uid(), m.gid())
        };
        #[cfg(not(unix))]
        let user = "65532:65532".to_string();
        c.args([
            "run",
            "--rm",
            "--read-only",
            "--cap-drop=ALL",
            "--security-opt=no-new-privileges",
            "--user",
            &user,
            "--name",
            &name,
            "--network",
            &net,
            "--ip",
            &addr.ip().to_string(),
            "-v",
            &format!("{}:/data", dir.display()),
            "-w",
            "/data",
            "atto-quorum:ci",
        ]);
        container = Some(name);
        c
    } else {
        Command::new(env!("CARGO_BIN_EXE_atto-quorum"))
    };
    let child = cmd.arg(id.to_string()).current_dir(dir).spawn().unwrap();
    println!(
        "voter={id} addr={addr} pid={} container={container:?}",
        child.id()
    );
    Node { child, container }
}
fn wait<T>(reason: &str, mut check: impl FnMut() -> Option<T>) -> T {
    let t = Instant::now();
    loop {
        if let Some(x) = check() {
            return x;
        }
        assert!(t.elapsed() < Duration::from_secs(25), "timeout: {reason}");
        thread::sleep(Duration::from_millis(100));
    }
}
#[test]
fn quorum_restart() {
    use rcgen::*;
    let mut p = CertificateParams::default();
    p.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let root = KeyPair::generate().unwrap();
    let ca = p.self_signed(&root).unwrap();
    let leaf = |name: &str| {
        let k = KeyPair::generate().unwrap();
        let mut p = CertificateParams::new(vec![name.to_string()]).unwrap();
        p.distinguished_name.push(DnType::CommonName, name);
        let cert = p.signed_by(&k, &ca, &root).unwrap();
        (cert.der().to_vec(), k.serialize_der())
    };

    if mixed() {
        assert!(std::env::var_os("ATTO_BRIDGE").is_some());
    }
    let ids: Vec<_> = (1..=7).map(|i| leaf(&format!("voter-{i}.test"))).collect();
    let root = tempfile::tempdir().unwrap();
    let held: Vec<_> = (0..5)
        .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let peers: Vec<SocketAddr> = held
        .iter()
        .enumerate()
        .map(|(i, l)| {
            if std::env::var_os("ATTO_BRIDGE").is_some() {
                if native(i + 1) {
                    format!("172.29.156.1:{}", 17401 + i).parse().unwrap()
                } else {
                    format!("172.29.156.{}:7400", 11 + i).parse().unwrap()
                }
            } else {
                l.local_addr().unwrap()
            }
        })
        .collect();
    let path = |i: usize| root.path().join(i.to_string());
    for i in 0..5 {
        let dir = path(i);
        fs::create_dir(&dir).unwrap();
        fs::write(dir.join("ca.der"), ca.der()).unwrap();
        fs::write(dir.join("key.der"), &ids[i].1).unwrap();
        for (j, (cert, _)) in ids.iter().enumerate() {
            fs::write(dir.join(format!("{}.der", j + 1)), cert).unwrap();
        }
        fs::write(
            dir.join("peers"),
            peers
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join("\n"),
        )
        .unwrap();
    }
    drop(held);
    let launch = |i: usize| Some(start(&path(i), i + 1, peers[i]));
    let mut nodes: Vec<_> = (0..5).map(launch).collect();
    let status = |i: usize| -> Option<[u64; 8]> {
        let mut conn = connect(
            peers[i],
            format!("voter-{}.test", i + 1),
            ca.der().to_vec(),
            ids[5].0.clone(),
            ids[5].1.clone(),
        )
        .ok()?;
        let mut data = [0u64; 8];
        for v in &mut data {
            let mut b = [0; 8];
            conn.read_exact(&mut b).ok()?;
            *v = u64::from_be_bytes(b)
        }
        Some(data)
    };
    let mut proxy = atto_consensus::client::CounterProxy::with_credits(
        peers.clone().try_into().unwrap(),
        Identity {
            ca: ca.der().to_vec(),
            leaf: ids[5].0.clone(),
            key: ids[5].1.clone(),
        },
        Identity {
            ca: ca.der().to_vec(),
            leaf: ids[6].0.clone(),
            key: ids[6].1.clone(),
        },
    );
    let all = |expected| {
        wait("convergence", || {
            (0..5)
                .all(|i| status(i).is_some_and(|s| s[3] == expected))
                .then_some(())
        })
    };
    let mut actors = atto_consensus::client::ActorProxy::new(
        peers.clone().try_into().unwrap(),
        Identity { ca: ca.der().to_vec(), leaf: ids[5].0.clone(), key: ids[5].1.clone() },
        Identity { ca: ca.der().to_vec(), leaf: ids[6].0.clone(), key: ids[6].1.clone() },
    );
    let verify_actors = |expected: [u64; 4]| {
        wait("durable actor convergence", || {
            (0..5).all(|i| status(i).is_some_and(|s| s[4..] == expected)).then_some(())
        });
    };
    let budget = Duration::from_secs(20);
    let delta = producer();
    assert_eq!(delta, 10);
    let (first, t) = proxy.increment(1, delta, Duration::from_secs(20)).unwrap();
    let first = first as usize - 1;
    all(10);
    for id in 4..=7 {
        assert_eq!(actors.send(id, 1, delta, budget).unwrap(), (first as u64 + 1, t));
    }
    verify_actors([10,10,10,10]);
    use atto_wire::{v2::{Offer, Request}, Frame, Kind};
    use std::time::{SystemTime, UNIX_EPOCH};
    let open = |i: usize| {
        connect(peers[i], format!("voter-{}.test", i + 1), ca.der().to_vec(),
            ids[6].0.clone(), ids[6].1.clone()).unwrap()
    };
    let session = |i: usize| {
        let mut io = open(i);
        let hello = Offer { min: 2, max: 2, schema: 1 };
        hello.write(&mut io).unwrap();
        assert_eq!(Offer::read(&mut io).unwrap(), hello);
        io
    };
    let deadline = || SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64 + 10000;
    let reserve = |correlation| Request {
        cancel: false,
        deadline_ms: deadline(),
        frame: Frame {
            kind: Kind::Send, actor: 3, sender: 2, schema: 1, correlation,
            epoch: t, incarnation: first as u64 + 1, payload: Vec::new(),
        },
    };
    let mut held = Vec::new();
    for id in 101..117 {
        let mut io = session(first);
        let req = reserve(id);
        req.write(1, &mut io).unwrap();
        assert_eq!(Frame::read(&mut io).unwrap().kind, Kind::Admitted);
        held.push((io, req));
    }
    let mut legacy = open(first);
    let mut old = reserve(200).frame;
    old.payload = 99u64.to_be_bytes().to_vec();
    old.write(&mut legacy).unwrap();
    assert_eq!(Frame::read(&mut legacy).unwrap().kind, Kind::Full);
    let mut waiting = session(first);
    let mut extra = reserve(117);
    extra.write(1, &mut waiting).unwrap();
    let (mut connection, mut cancel) = held.pop().unwrap();
    cancel.cancel = true;
    cancel.write(1, &mut connection).unwrap();
    assert_eq!(Frame::read(&mut waiting).unwrap().kind, Kind::Admitted);
    extra.frame.payload = delta.to_be_bytes().to_vec();
    // A sender cannot change the reservation identity to a committed delivery.
    extra.frame.correlation = 1;
    extra.write(1, &mut waiting).unwrap();
    assert!(Frame::read(&mut waiting).is_err());
    // Fill the sixteenth slot, then leave its stream open beyond the deadline.
    let mut idle = session(first);
    let mut silent = reserve(210);
    silent.deadline_ms = deadline() - 9000;
    silent.write(1, &mut idle).unwrap();
    assert_eq!(Frame::read(&mut idle).unwrap().kind, Kind::Admitted);
    old.write(&mut legacy).unwrap();
    assert_eq!(Frame::read(&mut legacy).unwrap().kind, Kind::Full);
    let mut replacement = session(first);
    let next = reserve(211);
    next.write(1, &mut replacement).unwrap();
    assert_eq!(Frame::read(&mut replacement).unwrap().kind, Kind::Admitted);
    assert!(deadline() - 10000 >= silent.deadline_ms);
    silent.frame.payload = 99u64.to_be_bytes().to_vec();
    silent.write(1, &mut idle).unwrap();
    assert_eq!(Frame::read(&mut idle).unwrap().kind, Kind::Full);
    old.write(&mut legacy).unwrap();
    assert_eq!(Frame::read(&mut legacy).unwrap().kind, Kind::Full);
    println!("idle grant reclaimed before socket close and late body rejected");
    drop(replacement);
    let mut expired = reserve(300);
    expired.deadline_ms = 1;
    expired.frame.payload = 99u64.to_be_bytes().to_vec();
    let mut late = session(first);
    expired.write(1, &mut late).unwrap();
    assert_eq!(Frame::read(&mut late).unwrap().kind, Kind::Full);
    let (_, mut abandoned) = held.pop().unwrap();
    abandoned.frame.payload = 99u64.to_be_bytes().to_vec();
    println!("16 shared credits, legacy Full, cancellation, identity and expiry checked");
    nodes[first] = None;
    drop(held);
    let (second, t2) = proxy.increment(1, delta, Duration::from_secs(20)).unwrap();
    let second = second as usize - 1;
    assert_ne!(first, second);
    assert!(t2 > t);
    for id in 4..=7 {
        assert_eq!(actors.send(id, 1, delta, budget).unwrap(), (second as u64 + 1, t2));
        actors.send(id, 2, 3, budget).unwrap();
    }
    let mut owner = session(second);
    abandoned.write(1, &mut owner).unwrap();
    assert_eq!(Frame::read(&mut owner).unwrap().kind, Kind::Stale);
    abandoned.frame.epoch = t;
    abandoned.frame.incarnation = second as u64 + 1;
    abandoned.deadline_ms = deadline();
    abandoned.write(1, &mut owner).unwrap();
    assert_eq!(Frame::read(&mut owner).unwrap().kind, Kind::Stale);
    let mut live = reserve(2);
    live.frame.epoch = t2;
    live.frame.incarnation = second as u64 + 1;
    live.write(1, &mut owner).unwrap();
    assert_eq!(Frame::read(&mut owner).unwrap().kind, Kind::Admitted);
    live.frame.payload = 20u64.to_be_bytes().to_vec();
    live.write(1, &mut owner).unwrap();
    assert_eq!(Frame::read(&mut owner).unwrap().kind, Kind::Processed);
    live.write(1, &mut owner).unwrap();
    assert_eq!(Frame::read(&mut owner).unwrap().kind, Kind::Processed);
    proxy.increment(2, 20, Duration::from_secs(15)).unwrap();
    let mut v1 = open(second);
    old.correlation = 2;
    old.payload = 20u64.to_be_bytes().to_vec();
    old.epoch = t2;
    old.incarnation = second as u64 + 1;
    old.write(&mut v1).unwrap();
    assert_eq!(Frame::read(&mut v1).unwrap().kind, Kind::Processed);
    // Keep the previous leader offline across two automatic checkpoints.
    for id in 5..=140 {
        proxy.increment(id, 0, Duration::from_secs(15)).unwrap();
    }
    let committed = status(second).unwrap()[2];
    nodes[first] = launch(first);
    wait("checkpoint and suffix on previous leader", || {
        status(first).filter(|s| s[2] >= committed && s[3] == 30)
    });
    println!("previous leader recovered through checkpoint and suffix at {committed}");
    all(30);
    verify_actors([3,10,13,23]);
    println!(
        "leader {} -> {}, term {t} -> {t2}, all five recovered 30",
        first + 1,
        second + 1
    );
    // Keep only two live. A timeout can leave an uncommitted suffix, but
    // no minority acknowledgement or visible application is permitted.
    let cut: Vec<_> = (0..5).filter(|i| *i != second).take(3).collect();
    for &i in &cut {
        nodes[i] = None;
    }
    assert!(proxy.increment(3, 40, Duration::from_secs(3)).is_err());
    for i in 0..5 {
        if nodes[i].is_some() {
            assert_eq!(status(i).unwrap()[3], 30)
        }
    }
    drop(nodes);
    // A previously uncertain increment may commit after healing. Retry with the same ID.
    let _restarted: Vec<_> = (0..5).map(launch).collect();
    let (_, t3) = proxy.increment(3, 40, Duration::from_secs(20)).unwrap();
    assert!(t3 > t2);
    all(70);
    verify_actors([3,10,13,23]);
    for id in 4..=7 {
        actors.send(id, 2, 3, budget).unwrap();
        actors.send(id, 3, 8, budget).unwrap();
    }
    verify_actors([8,10,21,54]);
    consume(status(0).unwrap()[3]);
    if mixed() {
        let net = std::env::var("ATTO_BRIDGE").unwrap();
        let (leader, _) = proxy.increment(3, 40, Duration::from_secs(20)).unwrap();
        let isolated: Vec<_> = (2..5)
            .filter(|&i| i + 1 != leader as usize)
            .take(2)
            .collect();
        assert_eq!(isolated.len(), 2);
        let container = |i: usize| {
            _restarted[i]
                .as_ref()
                .unwrap()
                .container
                .as_deref()
                .unwrap()
        };
        for &i in &isolated {
            assert!(Command::new("docker")
                .args(["network", "disconnect", &net, container(i)])
                .status()
                .unwrap()
                .success());
        }
        proxy.increment(4, 11, Duration::from_secs(20)).unwrap();
        for &i in &isolated {
            assert!(Command::new("docker")
                .args([
                    "network",
                    "connect",
                    "--ip",
                    &peers[i].ip().to_string(),
                    &net,
                    container(i)
                ])
                .status()
                .unwrap()
                .success());
        }
        all(81);
        println!("two live OCI followers disconnected, three voters committed, five replicas converged at 81");
    }
    if !mixed() {
        println!("full restart, all replicas converged at 70");
    }
    // 100,000 distinct delivery IDs in 782 replicated batches. No per-ID
    // network throughput claim. Stop the leader halfway through the run.
    let baseline = if mixed() { 81u64 } else { 70u64 };
    let mut expected = baseline;
    let mut batches = 0;
    let mut next_id = 141u64;
    let mut cluster = _restarted;
    let (mut leader, mut epoch) = proxy.increment(140, 0, Duration::from_secs(20)).unwrap();
    let mut previous = None;
    for half in 0..2 {
        let mut io = open(leader as usize - 1);
        let hello = Offer { min: 2, max: 2, schema: 2 };
        hello.write(&mut io).unwrap();
        assert_eq!(Offer::read(&mut io).unwrap(), hello);
        let stop = next_id + 50000;
        while next_id < stop {
            let end = (next_id + 128).min(stop);
            let mut req = reserve(next_id);
            req.frame.schema = 2;
            req.frame.incarnation = leader;
            req.frame.epoch = epoch;
            for id in next_id..end {
                let delta = id * 17 + 1;
                req.frame.payload.extend(delta.to_be_bytes());
                expected += delta;
            }
            req.write(2, &mut io).unwrap();
            let mut receipt = req.frame.clone();
            receipt.payload.clear();
            receipt.kind = Kind::Processed;
            assert_eq!(Frame::read(&mut io).unwrap(), receipt);
            next_id = end;
            batches += 1;
        }
        if half == 0 {
            all(expected);
            let old = leader as usize - 1;
            cluster[old] = None;
            previous = Some(old);
            let last = next_id - 1;
            let route = proxy.increment(last, last * 17 + 1, Duration::from_secs(20)).unwrap();
            assert_ne!(leader, route.0);
            assert!(epoch < route.1);
            (leader, epoch) = route;
        }
    }
    let old = previous.unwrap();
    cluster[old] = launch(old);
    all(expected);
    assert_eq!(next_id, 100141);
    assert_eq!(batches, 782);
    drop(cluster);
    let mut max_bytes = 0;
    for i in 0..5 {
        let file = path(i).join("raft.db");
        let db = rusqlite::Connection::open(&file).unwrap();
        let tail: u64 = db.query_row("SELECT count(*) FROM log", [], |r| r.get(0)).unwrap();
        let size: u64 = db.query_row("SELECT length(body) FROM checkpoint", [], |r| r.get(0)).unwrap();
        assert!(tail < 64, "suffix {tail}");
        assert!((16428..=17000).contains(&size), "checkpoint {size}");
        max_bytes = max_bytes.max(file.metadata().unwrap().len());
    }
    assert!(max_bytes <= 2 * 1024 * 1024, "unexpected DB growth {max_bytes}");
    let _cold: Vec<_> = (0..5).map(launch).collect();
    let last = next_id - 1;
    proxy.increment(last, last * 17 + 1, Duration::from_secs(25)).unwrap();
    all(expected);
    verify_actors([8,10,21,54]);
    for id in 4..=7 {
        actors.send(id, 3, 8, budget).unwrap();
        actors.send(id, 4, 12, budget).unwrap();
    }
    verify_actors([12,12,33,120]);
    #[cfg(feature = "guest-check")]
    {
        let mut prior = 0u64;
        for (value, expected_fold) in [(delta, 10), (3, 23), (8, 54), (12, 120)] {
            let r = Command::new("cranelift/target/debug/attoc-cranelift")
                .args(["run", "guests/fold.atto", &prior.to_string(), &value.to_string()])
                .output().unwrap();
            assert!(r.status.success(), "{}", String::from_utf8_lossy(&r.stderr));
            prior = String::from_utf8(r.stdout).unwrap().trim().parse().unwrap();
            assert_eq!(prior, expected_fold);
        }
        assert_eq!(prior, status(0).unwrap()[7]);
        println!("durable_guest Cranelift independently reproduced replicated Atto state {prior}");
    }
    println!("actors recovered across both restarts and leadership changes: register=12 peak=12 sum=33 fold=120");
    println!("100000 increments, {batches} batches, recovered total {expected}, maximum SQLite bytes {max_bytes}");
}

#[cfg(not(feature = "guest-check"))]
fn producer() -> u64 {
    10
}
#[cfg(not(feature = "guest-check"))]
fn consume(v: u64) {
    assert_eq!(v, 70)
}
#[cfg(feature = "guest-check")]
fn producer() -> u64 {
    let dir = tempfile::tempdir().unwrap();
    let output = dir.path().join("guest");
    assert!(Command::new("rust/target/debug/attoc-rust")
        .args(["compile", "guests/initial.atto", "-o"])
        .arg(&output)
        .status()
        .unwrap()
        .success());
    let r = Command::new(output).output().unwrap();
    assert!(r.status.success());
    u64::from_le_bytes(r.stdout.try_into().unwrap())
}
#[cfg(feature = "guest-check")]
fn consume(total: u64) {
    let r = Command::new("cranelift/target/debug/attoc-cranelift")
        .args(["run", "guests/resume.atto", &total.to_string()])
        .output()
        .unwrap();
    assert!(r.status.success(), "{}", String::from_utf8_lossy(&r.stderr));
    assert_eq!(String::from_utf8(r.stdout).unwrap().trim(), "71");
    println!("native Atto AOT -> replicated counter -> recovered {total} -> Cranelift 71");
}
