//! Five fixed voting identities. Counter state is reconstructed exclusively
//! from committed entries in the local persistent Raft log.
#[path = "../decision.rs"]
mod decision;
#[path = "../counter.rs"]
mod counter;
#[path = "../actors.rs"]
mod actors;
use counter::Counter;
#[path = "../admission.rs"]
mod admission;
#[path = "../split.rs"]
mod split;
use atto_messaging::credits::{Credits, Grants, Permit};
use atto_consensus::{Message, Result, Voter};
use atto_transport::{connect, Listener};
use atto_wire::{Frame, Kind};
use protobuf::Message as Codec;
use std::{
    collections::BTreeMap,
    fs,
    io::{self, Read, Write},
    net::TcpListener,
    sync::{
        atomic::{AtomicBool, AtomicU8, Ordering},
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
// Rebuild immutable committed images from source replay or a pinned source reader.
type Bridge = Arc<std::sync::Mutex<BTreeMap<u64, Vec<u8>>>>;
enum Event {
    Freeze(u64, u64, SyncSender<bool>),
    Transfer(u64, u64, SyncSender<bool>),
    Peer(u64, Box<Message>),
    Inspect(SyncSender<[u64; 12]>),
    Request(Frame, SyncSender<Kind>, Permit, u64),
}
fn handle(group: Option<u16>, id: u64, grants: Arc<Grants>, credits: Arc<Credits>, peer: u64, mut io: impl Read + Write, tx: SyncSender<Event>) -> io::Result<()> {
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
        CLIENT => admission::serve(group, id, io, tx, credits, grants),
        8 if group.is_some() => {
            let mut body = [0; 16];
            io.read_exact(&mut body)?;
            let term = u64::from_be_bytes(body[..8].try_into().unwrap());
            let target = u64::from_be_bytes(body[8..].try_into().unwrap());
            let (reply, rx) = mpsc::sync_channel(1);
            let action = if term == 0 && target.to_be_bytes() == *b"ATTOMOV1" {
                io.read_exact(&mut body)?;
                Event::Freeze(u64::from_be_bytes(body[..8].try_into().unwrap()),
                    u64::from_be_bytes(body[8..].try_into().unwrap()), reply)
            } else { Event::Transfer(term, target, reply) };
            tx.try_send(action).map_err(|_| invalid())?;
            let accepted = rx.recv_timeout(Duration::from_secs(2)).map_err(|_| invalid())?;
            io.write_all(&[u8::from(accepted)])?;
            io.flush()
        }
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
            if msg.from != peer {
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
    tx: SyncSender<(Vec<u8>, bool)>,
    snapshot: Arc<AtomicU8>,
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
fn link(to: u64, seed: atto_discovery::seeds::Seed, ca: Vec<u8>, cert: Vec<u8>, key: Vec<u8>, pin: Vec<u8>) -> Link {
    let (tx, rx) = mpsc::sync_channel::<(Vec<u8>, bool)>(32);
    let snapshot = Arc::new(AtomicU8::new(0));
    let completion = snapshot.clone();
    let down = Arc::new(AtomicBool::new(false));
    let signal = down.clone();
    thread::spawn(move || {
        let mut session = None;
        for (packet, transferring) in rx {
            if session.is_none() {
                session = seed.select(|addr| connect(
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
                }));
            }
            let success = session
                .as_mut()
                .is_some_and(|s| exchange(s, &packet).is_ok());
            if transferring {
                completion.store(if success { 1 } else { 2 }, Ordering::Release);
            }
            if !success {
                session = None;
                signal.store(true, Ordering::Release);
                thread::sleep(TICK);
            }
        }
    });
    Link { tx, down, snapshot }
}
struct Pending {
    _permit: Permit,
    term: u64,
    id: u64,
    command: Vec<u8>,
    reply: SyncSender<Kind>,
    until: Instant,
}
impl Counter {
    fn replay(&mut self, v: &mut Voter, pending: &mut BTreeMap<u64, Pending>) -> Result<()> {
        if self.applied < v.checkpoint_index() {
            let (index, data) = v.checkpoint_data()?;
            *self = Counter::decode(index, &data).ok_or("bad counter checkpoint")?;
            pending.clear();
            eprintln!("restored checkpoint at {index}");
        }
        loop {
            let page = v.committed(self.applied)?;
            if page.is_empty() {
                if self.bounded && self.applied - v.checkpoint_index() >= 64 {
                    v.checkpoint(self.applied, self.image())?;
                }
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
                let result = self.committed(v.entry_term(idx)?, &data)?;
                if let Some(p) = pending.remove(&idx) {
                    if p.command != data { continue; }
                    let id = u64::from_be_bytes(data[18..26].try_into()?);
                    let expected = u64::from_be_bytes(p.command[26..34].try_into()?);
                    if decision::confirm(
                        result, (p.term, p.id, expected),
                        (v.term(), id, u64::from_be_bytes(data[26..34].try_into()?)),
                    ) {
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
    match std::env::args().nth(2).as_deref() {
        None => run(id, None, ".".as_ref(), Bridge::default(), false),
        Some(mode @ ("--source" | "--destination")) if std::env::args().len() == 3 => {
            let group = u16::from(mode == "--destination");
            run(id, Some(group), ".".as_ref(), Bridge::default(), true)
        }
        Some("--paired") if std::env::args().len() == 3 => {
            if std::path::Path::new("raft.db").exists() {
                return Err("do not split an existing single-group store".into());
            }
            for file in ["ca.der", "1.der", "2.der", "3.der", "4.der", "5.der", "6.der", "7.der", "8.der"] {
                if fs::read(format!("group-0/{file}"))? == fs::read(format!("group-1/{file}"))? {
                    return Err("paired groups require distinct credentials".into());
                }
            }
            let bridge = Bridge::default();
            let source = bridge.clone();
            thread::spawn(move || {
                if let Err(e) = run(id, Some(0), "group-0".as_ref(), source, false) {
                    eprintln!("group 0 stopped: {e}");
                }
                std::process::exit(1);
            });
            run(id, Some(1), "group-1".as_ref(), bridge, false)
        }
        _ => Err("expected voter ID and optional --paired, --source or --destination".into()),
    }
}

fn run(id: u64, group: Option<u16>, dir: &std::path::Path, bridge: Bridge, split_mode: bool) -> Result<()> {
    let peers = atto_discovery::seeds::voters(&fs::read_to_string(dir.join("peers"))?)?;
    if !(1..=5).contains(&id) || peers.len() != 5 {
        return Err("expected five peers".into());
    }
    let certs = (1..=if group.is_some() { 8 } else { 7 })
        .map(|i| fs::read(dir.join(format!("{i}.der"))))
        .collect::<io::Result<Vec<_>>>()?;
    let ca = fs::read(dir.join("ca.der"))?;
    let key = fs::read(dir.join("key.der"))?;
    let cert = certs[id as usize - 1].clone();
    let split_config = if split_mode {
        Some(split::Config::read(dir, group.ok_or("missing group")?)?)
    } else { None };
    let mut pins: Vec<_> = certs
        .iter()
        .enumerate()
        .map(|(i, c)| (i as u64 + 1, c.clone()))
        .collect();
    if let Some(cfg) = &split_config {
        if group == Some(0) {
            pins.extend(cfg.pins[18..].iter().enumerate().map(|(i, c)| (9+i as u64, c.clone())));
        }
    }
    let tls = Arc::new(
        Listener::with_peers(ca.clone(), cert.clone(), key.clone(), pins)
            .map_err(|e| e.to_string())?,
    );
    let socket = TcpListener::bind(peers[id as usize - 1].resolve()?.as_slice())?;
    let mut v = if let Some(cfg) = split_config {
        let voter = Voter::open_split(id, &dir.join("raft.db"), Some(Counter::valid),
            group.ok_or("missing group")?, &cfg.pins)?;
        cfg.pull(id as usize, bridge.clone());
        voter
    } else { Voter::open_scoped(id, &dir.join("raft.db"), Some(Counter::valid), group)? };
    let mut pending: BTreeMap<u64, Pending> = BTreeMap::new();
    let mut actor = Counter::default();
    // Flush startup Ready before replay or local checkpointing. The event
    // loop always replays the durable prefix before servicing any requests.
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
    let credits = Credits::new(16, 1024);
    let pool = credits.clone();
    let grants = Arc::new(Grants::default());
    let sessions = grants.clone();
    let exports = bridge.clone();
    thread::spawn(move || {
        let mut tasks: Vec<thread::JoinHandle<()>> = vec![];
        for sock in socket.incoming().flatten() {
            tasks.retain(|t| !t.is_finished());
            if tasks.len() >= 64 {
                continue;
            }
            let (tls, tx, pool) = (tls.clone(), tx.clone(), pool.clone());
            let sessions = sessions.clone();
            let exports = exports.clone();
            tasks.push(thread::spawn(move || {
                if let Ok((peer, stream)) = tls.identify(sock) {
                    if (9..=13).contains(&peer) {
                        if split_mode && group == Some(0) { let _ = split::serve(stream, &exports); }
                    } else if peer != id {
                        let _ = handle(group, id, sessions, pool, peer, stream, tx);
                    }
                }
            }));
        }
    });
    let mut exported = [0u64; 2];
    let mut install_at = 0;
    let mut install_term = 0;
    let mut announced = 0;
    let mut next = Instant::now() + TICK;
    loop {
        if Instant::now() >= next {
            v.tick();
            grants.reap(actor.owner.permits(v.leader(), id, v.term()).then_some(v.term()), Instant::now());
            next = Instant::now() + TICK;
            for (&to, l) in &links {
                let sent = l.snapshot.swap(0, Ordering::AcqRel);
                if sent != 0 {
                    v.report_transfer(to, sent == 1);
                }
                if l.down.swap(false, Ordering::AcqRel) {
                    v.unreachable(to)
                }
            }
        }
        pending.retain(|_, p| p.term == v.term() && v.leader() && p.until > Instant::now());
        for m in v.flush()? {
            if let Some(l) = links.get(&m.to) {
                let bytes = m.write_to_bytes()?;
                let snapshot = m.has_snapshot();
                if bytes.len() > MAX_PACKET || l.tx.try_send((bytes, snapshot)).is_err() {
                    if snapshot { v.report_transfer(m.to, false); }
                    v.unreachable(m.to)
                }
            }
        }
        actor.replay(&mut v, &mut pending)?;
        let authorized = !v.draining() && actor.owner.permits(v.leader(), id, v.term());
        if actor.side.is_some() && actor.side != group { return Err("wrong migration side".into()); }
        if group == Some(0) && exported != actor.moved {
            let mut cache = bridge.lock().map_err(|_| "source bridge poisoned")?;
            for key in (8..=262).step_by(2).filter(|&k| actor.migrated(k)) {
                if !cache.contains_key(&key) {
                    let image = actor.keyed.export_one(key).ok_or("missing frozen key")?;
                    cache.insert(key, image);
                }
            }
            exported = actor.moved;
        }
        if group == Some(1) && authorized && (install_term != v.term() || actor.applied >= install_at) {
            let image = bridge.lock().map_err(|_| "target bridge poisoned")?.iter()
                .find(|(k, _)| !actor.migrated(**k)).map(|(&k, bytes)| (k, bytes.clone()));
            if let Some((key, bytes)) = image {
                let term = v.term();
                v.propose(counter::barrier(id, term, key, Some(&bytes)))?;
                install_at = v.last_index();
                install_term = term;
            }
        }
        credits.publish(authorized.then_some(v.term()));
        if v.leader() && !v.draining() && !authorized && announced != v.term() {
            let term = v.term();
            let before = v.last_index();
            v.propose(counter::assignment(id, term))?;
            if v.last_index() > before {
                announced = term;
                continue;
            }
        }
        match rx.recv_timeout(next.saturating_duration_since(Instant::now())) {
            Ok(Event::Freeze(term, key, reply)) => {
                // The administrative acknowledgement means proposed only.
                // Never let it authorize an install or a client write.
                let mut accepted = false;
                if group == Some(0) && authorized && term == v.term() &&
                    counter::movable(key) && actor.keyed.state(key).is_some() {
                    accepted = actor.migrated(key);
                    if !accepted {
                        let before = v.last_index();
                        v.propose(counter::barrier(id, term, key, None))?;
                        accepted = v.last_index() > before;
                    }
                }
                let _ = reply.try_send(accepted);
            }
            Ok(Event::Transfer(term, target, reply)) => {
                let started = group.is_some() && authorized && pending.is_empty()
                    && v.transfer(term, target);
                if started {
                    credits.publish(None);
                    grants.reap(None, Instant::now());
                }
                let _ = reply.try_send(started);
            }
            Ok(Event::Peer(peer, msg)) => {
                let _ = v.step(peer, *msg);
            }
            Ok(Event::Inspect(reply)) => {
                let [mut keys, mut checksum] = actors::aggregate(&actor.keyed);
                if group == Some(0) {
                    for key in actor.keyed.ids().filter(|&k| actor.migrated(k)) {
                        keys -= 1;
                        checksum = checksum.wrapping_sub(u64::from_be_bytes(
                            actor.keyed.state(key).unwrap().try_into().unwrap()));
                    }
                }
                let [register, peak, sum, fold] = actors::values(&actor.actors);
                let _ = reply.try_send([
                    u64::from(authorized), v.term(), actor.applied, actor.total,
                    register, peak, sum, fold, keys, checksum, actor.moved[0], actor.moved[1],
                ]);
            }
            Ok(Event::Request(f, reply, permit, deadline)) => {
                if !actor.serves(group, f.actor) || !authorized || f.epoch != v.term() || f.incarnation != id {
                    let _ = reply.try_send(Kind::Stale);
                    continue;
                }
                if admission::now() >= deadline || pending.len() >= 16 {
                    let _ = reply.try_send(Kind::Full);
                    continue;
                }
                let mut data = counter::fenced(id, v.term(), f.correlation, &f.payload);
                if f.schema == 3 {
                    data[0] = 4;
                    data[17] = 3;
                    data.extend(f.actor.to_be_bytes());
                }
                let before = v.last_index();
                v.propose(data.clone())?;
                if v.last_index() > before {
                    pending.insert(
                        v.last_index(),
                        Pending {
                            _permit: permit,
                            term: v.term(),
                            id: f.correlation,
                            command: data,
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
