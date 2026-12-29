//! Five fixed voting identities. Counter state is reconstructed exclusively
//! from committed entries in the local persistent Raft log.
use atto_consensus::{Message, Result, Voter};
use atto_transport::{connect, Listener};
use atto_wire::{Frame, Kind};
use protobuf::Message as Codec;
use std::{
    collections::BTreeMap,
    fs,
    io::{self, Read, Write},
    net::{SocketAddr, TcpListener},
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc::{self, SyncSender},
        Arc,
    },
    thread,
    time::{Duration, Instant},
};
const TICK: Duration = Duration::from_millis(100);
const MAX_PACKET: usize = 131072;
const STATUS: u64 = 6;
const CLIENT: u64 = 7;
enum Event {
    Peer(u64, Box<Message>),
    Inspect(SyncSender<[u64; 4]>),
    Request(Frame, SyncSender<Kind>),
}
fn handle(peer: u64, mut io: impl Read + Write, tx: SyncSender<Event>) -> io::Result<()> {
    let invalid = || io::Error::from(io::ErrorKind::InvalidData);
    match peer {
        STATUS => {
            let (reply, rx) = mpsc::sync_channel(1);
            tx.try_send(Event::Inspect(reply)).map_err(|_| invalid())?;
            for n in rx
                .recv_timeout(Duration::from_secs(2))
                .map_err(|_| invalid())?
            {
                io.write_all(&n.to_be_bytes())?;
            }
            io.flush()
        }
        CLIENT => loop {
            let mut f = Frame::read(&mut io)?;
            if f.kind != Kind::Send
                || f.schema != 1
                || f.sender != 2
                || f.actor != 3
                || f.payload.len() != 8
            {
                return Err(invalid());
            }
            let (reply, rx) = mpsc::sync_channel(1);
            f.kind = match tx.try_send(Event::Request(f.clone(), reply)) {
                Ok(()) => rx
                    .recv_timeout(Duration::from_secs(4))
                    .map_err(|_| invalid())?,
                Err(mpsc::TrySendError::Full(_)) => Kind::Full,
                Err(_) => return Err(invalid()),
            };
            f.payload.clear();
            f.write(&mut io)?;
        },
        _ => loop {
            let mut len = [0; 4];
            io.read_exact(&mut len)?;
            let size = u32::from_be_bytes(len) as usize;
            if !(1..=MAX_PACKET).contains(&size) {
                return Err(invalid());
            }
            let mut bytes = vec![0; size];
            io.read_exact(&mut bytes)?;
            let msg = Message::parse_from_bytes(&bytes).map_err(|_| invalid())?;
            if msg.from != peer || msg.has_snapshot() {
                return Err(invalid());
            }
            tx.try_send(Event::Peer(peer, Box::new(msg)))
                .map_err(|_| invalid())?;
            io.write_all(&[1])?;
            io.flush()?;
        },
    }
}
struct Link {
    tx: SyncSender<Vec<u8>>,
    down: Arc<AtomicBool>,
}
fn exchange(io: &mut (impl Read + Write), packet: &[u8]) -> io::Result<()> {
    io.write_all(&(packet.len() as u32).to_be_bytes())?;
    io.write_all(packet)?;
    io.flush()?;
    let mut ack = [0];
    io.read_exact(&mut ack)?;
    if ack != [1] {
        return Err(io::ErrorKind::InvalidData.into());
    }
    Ok(())
}
fn link(to: u64, addr: SocketAddr, ca: Vec<u8>, cert: Vec<u8>, key: Vec<u8>, pin: Vec<u8>) -> Link {
    let (tx, rx) = mpsc::sync_channel::<Vec<u8>>(32);
    let down = Arc::new(AtomicBool::new(false));
    let signal = down.clone();
    thread::spawn(move || {
        let mut session = None;
        for packet in rx {
            if session.is_none() {
                session = connect(
                    addr,
                    format!("voter-{to}.test"),
                    ca.clone(),
                    cert.clone(),
                    key.clone(),
                )
                .ok()
                .filter(|s| {
                    s.conn
                        .peer_certificates()
                        .and_then(|c| c.first())
                        .is_some_and(|leaf| leaf.as_ref() == pin.as_slice())
                });
            }
            if !session
                .as_mut()
                .is_some_and(|s| exchange(s, &packet).is_ok())
            {
                session = None;
                signal.store(true, Ordering::Release);
                thread::sleep(TICK);
            }
        }
    });
    Link { tx, down }
}
#[derive(Default)]
struct Counter {
    applied: u64,
    total: u64,
    seen: BTreeMap<u64, u64>,
}
struct Pending {
    term: u64,
    id: u64,
    value: u64,
    reply: SyncSender<Kind>,
    until: Instant,
}
impl Counter {
    fn replay(&mut self, v: &Voter, pending: &mut BTreeMap<u64, Pending>) -> Result<()> {
        loop {
            let page = v.committed(self.applied)?;
            if page.is_empty() {
                return Ok(());
            }
            for (idx, data) in page {
                if idx != self.applied + 1 {
                    return Err("committed index gap".into());
                }
                self.applied = idx;
                if data.is_empty() {
                    continue;
                }
                if data.len() != 16 {
                    return Err("unexpected counter command".into());
                }
                let id = u64::from_be_bytes(data[..8].try_into()?);
                let value = u64::from_be_bytes(data[8..].try_into()?);
                if let std::collections::btree_map::Entry::Vacant(e) = self.seen.entry(id) {
                    let Some(sum) = self.total.checked_add(value) else {
                        pending.remove(&idx);
                        continue;
                    };
                    self.total = sum;
                    e.insert(value);
                }
                if let Some(p) = pending.remove(&idx) {
                    if p.term == v.term()
                        && p.id == id
                        && p.value == value
                        && self.seen.get(&id) == Some(&value)
                    {
                        let _ = p.reply.try_send(Kind::Processed);
                    }
                }
            }
        }
    }
}
fn main() -> Result<()> {
    let id: u64 = std::env::args()
        .nth(1)
        .ok_or("expected voter ID")?
        .parse()?;
    let peers: Vec<SocketAddr> = fs::read_to_string("peers")?
        .lines()
        .map(str::parse)
        .collect::<std::result::Result<_, _>>()?;
    if !(1..=5).contains(&id) || peers.len() != 5 {
        return Err("expected five peers".into());
    }
    let certs = (1..=7)
        .map(|i| fs::read(format!("{i}.der")))
        .collect::<io::Result<Vec<_>>>()?;
    let ca = fs::read("ca.der")?;
    let key = fs::read("key.der")?;
    let cert = certs[id as usize - 1].clone();
    let pins = certs
        .iter()
        .enumerate()
        .map(|(i, c)| (i as u64 + 1, c.clone()))
        .collect();
    let tls = Arc::new(
        Listener::with_peers(ca.clone(), cert.clone(), key.clone(), pins)
            .map_err(|e| e.to_string())?,
    );
    let socket = TcpListener::bind(peers[id as usize - 1])?;
    let mut v = Voter::open(id, "raft.db".as_ref())?;
    let mut pending = BTreeMap::new();
    let mut actor = Counter::default();
    actor.replay(&v, &mut pending)?;
    let mut links = BTreeMap::new();
    for (i, addr) in peers.into_iter().enumerate() {
        let to = i as u64 + 1;
        if to != id {
            links.insert(
                to,
                link(
                    to,
                    addr,
                    ca.clone(),
                    cert.clone(),
                    key.clone(),
                    certs[i].clone(),
                ),
            );
        }
    }
    let (tx, rx) = mpsc::sync_channel(128);
    thread::spawn(move || {
        let mut tasks: Vec<thread::JoinHandle<()>> = vec![];
        for sock in socket.incoming().flatten() {
            tasks.retain(|t| !t.is_finished());
            if tasks.len() >= 64 {
                continue;
            }
            let (tls, tx) = (tls.clone(), tx.clone());
            tasks.push(thread::spawn(move || {
                if let Ok((peer, stream)) = tls.identify(sock) {
                    if peer != id {
                        let _ = handle(peer, stream, tx);
                    }
                }
            }));
        }
    });
    let mut next = Instant::now() + TICK;
    loop {
        if Instant::now() >= next {
            v.tick();
            next = Instant::now() + TICK;
            for (&to, l) in &links {
                if l.down.swap(false, Ordering::AcqRel) {
                    v.unreachable(to)
                }
            }
        }
        pending.retain(|_, p| p.term == v.term() && v.leader() && p.until > Instant::now());
        for m in v.flush()? {
            if let Some(l) = links.get(&m.to) {
                let bytes = m.write_to_bytes()?;
                if bytes.len() > MAX_PACKET || l.tx.try_send(bytes).is_err() {
                    v.unreachable(m.to)
                }
            }
        }
        actor.replay(&v, &mut pending)?;
        match rx.recv_timeout(next.saturating_duration_since(Instant::now())) {
            Ok(Event::Peer(peer, msg)) => {
                let _ = v.step(peer, *msg);
            }
            Ok(Event::Inspect(reply)) => {
                let _ =
                    reply.try_send([u64::from(v.leader()), v.term(), actor.applied, actor.total]);
            }
            Ok(Event::Request(f, reply)) => {
                if !v.leader() || f.epoch != v.term() || f.incarnation != id {
                    let _ = reply.try_send(Kind::Stale);
                    continue;
                }
                if pending.len() >= 16 {
                    let _ = reply.try_send(Kind::Full);
                    continue;
                }
                let mut data = f.correlation.to_be_bytes().to_vec();
                data.extend(&f.payload);
                let before = v.last_index();
                v.propose(data)?;
                if v.last_index() > before {
                    pending.insert(
                        v.last_index(),
                        Pending {
                            term: v.term(),
                            id: f.correlation,
                            value: u64::from_be_bytes(f.payload[..].try_into()?),
                            reply,
                            until: Instant::now() + Duration::from_secs(3),
                        },
                    );
                }
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(_) => return Err("listener stopped".into()),
        }
    }
}
