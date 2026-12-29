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
    let mut proxy = atto_consensus::client::CounterProxy::new(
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
    let delta = producer();
    assert_eq!(delta, 10);
    let (first, t) = proxy.increment(1, delta, Duration::from_secs(20)).unwrap();
    let first = first as usize - 1;
    all(10);
    nodes[first] = None;
    let (second, t2) = proxy.increment(1, delta, Duration::from_secs(20)).unwrap();
    let second = second as usize - 1;
    assert_ne!(first, second);
    assert!(t2 > t);
    proxy.increment(2, 20, Duration::from_secs(15)).unwrap();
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
