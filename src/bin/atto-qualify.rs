//! Destructive qualification of a dedicated, empty paired test cluster.
//! No voter private keys are needed. Do not run on a production cluster.
use atto_consensus::client::{ActorProxy, PairedProxy};
use atto_transport::{connect, proxy::Identity};
use std::{
    collections::HashSet, fs, io::{Read, Write}, net::SocketAddr,
    path::{Path, PathBuf}, thread, time::{Duration, Instant},
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
const BUDGET: Duration = Duration::from_secs(45);

struct Group {
    dir: PathBuf,
    peers: [SocketAddr; 5],
    ca: Vec<u8>,
}

impl Group {
    fn open(dir: PathBuf, local: bool) -> Result<Self> {
        let list = fs::read_to_string(dir.join("peers"))?;
        let peers: [SocketAddr; 5] = list.lines().map(str::parse)
            .collect::<std::result::Result<Vec<_>, _>>()?.try_into()
            .map_err(|_| "need five numeric endpoints")?;
        let ips: HashSet<_> = peers.iter().map(|p| p.ip().to_canonical()).collect();
        if peers.iter().any(|p| p.port() == 0) ||
            ips.iter().any(|ip| ip.is_unspecified() || ip.is_multicast()) ||
            (!local && (ips.len() != 5 || ips.iter().any(|ip| ip.is_loopback()))) {
            return Err("expected five distinct non-loopback voter addresses".into());
        }
        let ca = fs::read(dir.join("ca.der"))?;
        Ok(Self { dir, peers, ca })
    }

    fn role(&self, id: usize) -> Result<Identity> {
        Ok(Identity {
            ca: self.ca.clone(),
            leaf: fs::read(self.dir.join(format!("{id}.der")))?,
            key: fs::read(self.dir.join(format!("{id}.key.der")))?,
        })
    }

    fn proxy(&self) -> Result<ActorProxy> {
        Ok(ActorProxy::new(self.peers, self.role(6)?, self.role(7)?))
    }

    fn observe(&self, slot: usize) -> Result<[u64; 12]> {
        let m = self.role(6)?;
        let mut io = connect(self.peers[slot], format!("voter-{}.test", slot+1), m.ca, m.leaf, m.key)?;
        let mut state = [0; 12];
        for n in &mut state {
            let mut buf = [0; 8];
            io.read_exact(&mut buf)?;
            *n = u64::from_be_bytes(buf);
        }
        Ok(state)
    }

    // Read every voter, even after finding a leader. Refuse a partial result.
    fn converge(&self, expected: [u64; 4]) -> Result<(usize, u64)> {
        let start = Instant::now();
        while start.elapsed() < BUDGET {
            let mut leaders = Vec::new();
            let mut good = true;
            for slot in 0..5 {
                match self.observe(slot) {
                    Ok(s) if s[8..12] == expected => {
                        if s[0] == 1 { leaders.push((slot, s[1])); }
                    }
                    _ => { good = false; break; }
                }
            }
            if good && leaders.len() == 1 {
                println!("five voters agree {expected:?}, leader {} term {}", leaders[0].0+1, leaders[0].1);
                return Ok(leaders[0]);
            }
            thread::sleep(Duration::from_millis(200));
        }
        Err(format!("no convergence for {expected:?}").into())
    }

    fn freeze(&self, slot: usize, term: u64) -> Result<()> {
        let m = self.role(8)?;
        let mut io = connect(self.peers[slot], format!("voter-{}.test", slot+1), m.ca, m.leaf, m.key)?;
        io.write_all(&0u64.to_be_bytes())?;
        io.write_all(b"ATTOMOV1")?;
        io.write_all(&term.to_be_bytes())?;
        io.write_all(&8u64.to_be_bytes())?;
        io.flush()?;
        let mut ack = [0];
        io.read_exact(&mut ack)?;
        if ack != [1] { return Err("freeze refused".into()); }
        Ok(())
    }
}

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().collect();
    if args.len() != 3 || !matches!(args[1].as_str(), "--local-fixture" | "--move-on-empty-cluster") {
        return Err("usage: atto-qualify --move-on-empty-cluster CLIENT_DIRECTORY".into());
    }
    let local = args[1] == "--local-fixture";
    let root = Path::new(&args[2]);
    let a = Group::open(root.join("group-0"), local)?;
    let b = Group::open(root.join("group-1"), local)?;
    let unique: HashSet<_> = a.peers.iter().chain(b.peers.iter()).collect();
    if a.ca == b.ca || unique.len() != 10 { return Err("ambiguous group configuration".into()); }
    a.role(8)?;
    let mut proxy = PairedProxy::new([a.proxy()?, b.proxy()?]);
    a.converge([0;4])?;
    b.converge([0;4])?;
    let send = |p: &mut PairedProxy, seq, msg| p.send(8, seq, msg, BUDGET)
        .map_err(|e| format!("delivery {seq}: {e:?}"));
    send(&mut proxy, 1, 11)?;
    let (leader, term) = a.converge([1,11,0,0])?;
    a.freeze(leader, term)?;
    a.converge([0,0,1,0])?;
    send(&mut proxy, 1, 11)?;
    send(&mut proxy, 2, 3)?;
    b.converge([1,25,1,0])?;
    let mut fresh = PairedProxy::new([a.proxy()?, b.proxy()?]);
    send(&mut fresh, 2, 3)?;
    send(&mut fresh, 3, 7)?;
    a.converge([0,0,1,0])?;
    b.converge([1,57,1,0])?;
    println!("live move verified for actor 8, state 11 -> 25 -> 57, local fixture={local}");
    Ok(())
}
