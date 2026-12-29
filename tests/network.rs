use atto_transport::{
    connect,
    proxy::{Identity, Proxy},
};
use atto_wire::Kind;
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
fn start(dir: &Path, id: usize, addr: SocketAddr) -> Node {
    let mut container = None;
    let mut cmd = if let Ok(net) = std::env::var("ATTO_BRIDGE") {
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
                format!("172.29.156.{}:7400", 11 + i).parse().unwrap()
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
    let status = |i: usize| -> Option<[u64; 4]> {
        let mut conn = connect(
            peers[i],
            format!("voter-{}.test", i + 1),
            ca.der().to_vec(),
            ids[5].0.clone(),
            ids[5].1.clone(),
        )
        .ok()?;
        let mut data = [0u64; 4];
        for v in &mut data {
            let mut b = [0; 8];
            conn.read_exact(&mut b).ok()?;
            *v = u64::from_be_bytes(b)
        }
        Some(data)
    };
    let leader = |nodes: &[Option<Node>], term: u64| {
        wait("election", || {
            (0..5).filter(|&i| nodes[i].is_some()).find_map(|i| {
                let s = status(i)?;
                (s[0] == 1 && s[1] > term).then_some((i, s[1]))
            })
        })
    };
    let mut proxy = Proxy::new(
        3,
        2,
        Identity {
            ca: ca.der().to_vec(),
            leaf: ids[6].0.clone(),
            key: ids[6].1.clone(),
        },
    );
    let install = |p: &mut Proxy, i: usize, t: u64| {
        assert!(p.install(
            t,
            i as u64 + 1,
            vec![(peers[i], format!("voter-{}.test", i + 1))]
        ))
    };
    let all = |expected| {
        wait("convergence", || {
            (0..5)
                .all(|i| status(i).is_some_and(|s| s[3] == expected))
                .then_some(())
        })
    };
    let (first, t) = leader(&nodes, 0);
    install(&mut proxy, first, t);
    assert_eq!(
        proxy.send(1, 1, 10u64.to_be_bytes().to_vec()),
        Ok(Kind::Processed)
    );
    all(10);
    nodes[first] = None;
    let (second, t2) = leader(&nodes, t);
    install(&mut proxy, second, t2);
    assert_eq!(
        proxy.send(1, 1, 10u64.to_be_bytes().to_vec()),
        Ok(Kind::Processed)
    );
    assert_eq!(
        proxy.send(1, 2, 20u64.to_be_bytes().to_vec()),
        Ok(Kind::Processed)
    );
    nodes[first] = launch(first);
    all(30);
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
    assert_ne!(
        proxy.send(1, 3, 40u64.to_be_bytes().to_vec()),
        Ok(Kind::Processed)
    );
    for i in 0..5 {
        if nodes[i].is_some() {
            assert_eq!(status(i).unwrap()[3], 30)
        }
    }
    drop(nodes);
    // A previously uncertain increment may commit after healing. Retry with the same ID.
    let nodes: Vec<_> = (0..5).map(launch).collect();
    let (last, t3) = leader(&nodes, t2);
    install(&mut proxy, last, t3);
    assert_eq!(
        proxy.send(1, 3, 40u64.to_be_bytes().to_vec()),
        Ok(Kind::Processed)
    );
    all(70);
    println!("full restart, all replicas converged at 70");
}
