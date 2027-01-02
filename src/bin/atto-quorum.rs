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
#[path = "../keyed_run.rs"]
mod keyed_run;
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
type Exchange = Arc<std::sync::Mutex<BTreeMap<(u16,u64),(u64,Vec<u8>)>>>;
enum Event {
    Canonical(wire_key::keyed::Call,SyncSender<wire_key::keyed::Reply>),
    Move(u64,u64,u64,SyncSender<bool>),
    Freeze(u64, u64, SyncSender<bool>),
    Transfer(u64, u64, SyncSender<bool>),
    Peer(u64, Box<Message>),
    Inspect(SyncSender<[u64; 44]>),
    Request(Frame, SyncSender<Kind>, Permit, u64),
}
fn handle(group: Option<u16>, id: u64, grants: Arc<Grants>, credits: Arc<Credits>, peer: u64, mut io: impl Read + Write, tx: SyncSender<Event>) -> io::Result<()> {
    let invalid = || io::Error::from(io::ErrorKind::InvalidData);
    match peer {
        STATUS => {
            let (reply, rx) = mpsc::sync_channel(1);
            tx.try_send(Event::Inspect(reply)).map_err(|_| invalid())?;
            let words = rx.recv_timeout(Duration::from_secs(2)).map_err(|_| invalid())?;
            let bytes: Vec<_> = words.into_iter().flat_map(u64::to_be_bytes).collect();
            io.write_all(&bytes)?;
            io.flush()
        }
        CLIENT => admission::serve(group, id, io, tx, credits, grants),
        8 if group.is_some() => {
            let mut body = [0; 16];
            io.read_exact(&mut body)?;
            let term = u64::from_be_bytes(body[..8].try_into().unwrap());
            let target = u64::from_be_bytes(body[8..].try_into().unwrap());
            let (reply, rx) = mpsc::sync_channel(1);
            let action = if term == 0 && target.to_be_bytes() == *b"ATTOMOV2" {
                let mut words = [0u64;3];
                for word in &mut words { let mut b = [0;8]; io.read_exact(&mut b)?; *word = u64::from_be_bytes(b); }
                Event::Move(words[0],words[1],words[2],reply)
            } else if term == 0 && target.to_be_bytes() == *b"ATTOMOV1" {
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
fn link(to: u64, seed: atto_discovery::seeds::Seed, ca: Vec<u8>, cert: Vec<u8>, key: Vec<u8>, pin: Vec<u8>, domain: Option<[u8;32]>) -> Link {
    let (tx, rx) = mpsc::sync_channel::<(Vec<u8>, bool)>(32);
    let snapshot = Arc::new(AtomicU8::new(0));
    let completion = snapshot.clone();
    let down = Arc::new(AtomicBool::new(false));
    let signal = down.clone();
    thread::spawn(move || {
        let mut session = None;
        let open = || seed.select(|addr| connect(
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
        }).and_then(|mut stream| {
            if let Some(tag)=domain {
                stream.write_all(&tag).ok()?;
                stream.flush().ok()?;
            }
            Some(stream)
        }));
        for (packet, transferring) in rx {
            let reused = session.is_some();
            let mut send = || {
                if session.is_none() { session = open(); }
                let sent = session.as_mut().is_some_and(|s| exchange(s, &packet).is_ok());
                if !sent { session = None; }
                sent
            };
            // The peer closes a silent connection, which shows only when it is
            // used again. Without another try, that loses the votes of a node
            // that has not sent anything for a while. Raft accepts duplicates.
            // It repeats a failed snapshot by itself.
            let success = send() || (reused && !transferring && send());
            if transferring {
                completion.store(if success { 1 } else { 2 }, Ordering::Release);
            }
            if !success {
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
        Some(flag) if flag.starts_with("--keyed=") && std::env::args().len()==3 =>
            keyed_run::run(id, flag[8..].parse()?),
        None => run(id, None, ".".as_ref(), Bridge::default(), false, None),
        Some(mode @ ("--source" | "--destination")) if std::env::args().len() == 3 => {
            let group = u16::from(mode == "--destination");
            run(id, Some(group), ".".as_ref(), Bridge::default(), true, None)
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
            let exchange = Exchange::default();
            let left = exchange.clone();
            thread::spawn(move || {
                if let Err(e) = run(id, Some(0), "group-0".as_ref(), source, false, Some(left)) {
                    eprintln!("group 0 stopped: {e}");
                }
                std::process::exit(1);
            });
            run(id, Some(1), "group-1".as_ref(), bridge, false, Some(exchange))
        }
        _ => Err("expected voter ID and optional --paired, --source or --destination".into()),
    }
}

fn run(id: u64, group: Option<u16>, dir: &std::path::Path, bridge: Bridge, split_mode: bool, exchange: Option<Exchange>) -> Result<()> {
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
    let exchange = if split_config.as_ref().is_some_and(split::Config::roaming) {
        Some(Exchange::default())
    } else { exchange };
    let mut pins: Vec<_> = certs
        .iter()
        .enumerate()
        .map(|(i, c)| (i as u64 + 1, c.clone()))
        .collect();
    if let Some(cfg) = &split_config {
        pins.extend(cfg.readers().iter().enumerate().map(|(i, c)| (9+i as u64, c.clone())));
    }
    let tls = Arc::new(
        Listener::with_peers(ca.clone(), cert.clone(), key.clone(), pins)
            .map_err(|e| e.to_string())?,
    );
    let socket = TcpListener::bind(peers[id as usize - 1].resolve()?.as_slice())?;
    let mut v = if let Some(cfg) = split_config {
        let voter = Voter::open_split(id, &dir.join("raft.db"), Some(Counter::valid),
            group.ok_or("missing group")?, &cfg.pins)?;
        cfg.pull(id as usize, bridge.clone(), exchange.clone());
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
                    certs[i].clone(), None,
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
    let frozen = exchange.clone();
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
            let frozen = frozen.clone();
            tasks.push(thread::spawn(move || {
                if let Ok((peer, stream)) = tls.identify(sock) {
                    if (9..=13).contains(&peer) {
                        if let (true,Some(side)) = (split_mode,group) {
                            let _ = split::serve(stream, &exports, side, frozen.as_ref());
                        }
                    } else if peer != id {
                        let _ = handle(group, id, sessions, pool, peer, stream, tx);
                    }
                }
            }));
        }
    });
    let mut outbound = [0u64;16];
    let mut mobile_pending = (0,0);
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
        if actor.realm.is_some() && (actor.realm != group || exchange.is_none()) {
            return Err("wrong roaming store".into());
        }
        if let (Some(side), Some(bus)) = (group, &exchange) {
            let mut cache = bus.lock().map_err(|_| "roaming exchange poisoned")?;
            for (&key, slot) in &actor.roam {
                let mark = &mut outbound[(key-264) as usize];
                if !slot.active() && *mark < slot.generation() {
                    if let Some(bytes) = slot.export() {
                        cache.insert((side,key),(slot.generation(),bytes));
                        *mark = slot.generation();
                    }
                }
            }
            if authorized && (mobile_pending.0 != v.term() || actor.applied >= mobile_pending.1) {
                let record = cache.iter().find_map(|(&(from,key),(generation,bytes))| {
                    let current = actor.roam.get(&key).map_or(1,|s| s.generation());
                    (from != side && current.checked_add(1) == Some(*generation))
                        .then(|| counter::roaming_command(id,v.term(),side,key,*generation,Some(bytes)))
                });
                drop(cache);
                if let Some(data) = record {
                    v.propose(data)?;
                    mobile_pending = (v.term(), v.last_index());
                }
            }
        }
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
            Ok(Event::Canonical(..)) => return Err("wrong protocol".into()),
            Ok(Event::Move(term,key,generation,reply)) => {
                let mut ok = false;
                if authorized && exchange.is_some() && v.term() == term &&
                    actor.roam.get(&key).is_some_and(|s| s.active() && s.generation() == generation) {
                    let before = v.last_index();
                    v.propose(counter::roaming_command(id,term,group.unwrap(),key,generation,None))?;
                    ok = v.last_index() > before;
                }
                let _ = reply.try_send(ok);
            }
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
                let mut status = [0u64;44];
                status[..12].copy_from_slice(&[
                    u64::from(authorized), v.term(), actor.applied, actor.total,
                    register, peak, sum, fold, keys, checksum, actor.moved[0], actor.moved[1],
                ]);
                if exchange.is_some() {
                    for key in 264..280 {
                        let i = 12 + (key-264) as usize * 2;
                        if let Some(slot) = actor.roam.get(&key) {
                            if let Some(bytes) = slot.state() {
                                status[i] = slot.generation();
                                status[i+1] = u64::from_be_bytes(bytes.try_into()?);
                            }
                        } else if Some((key%2) as u16) == group { status[i] = 1; }
                    }
                }
                let _ = reply.try_send(status);
            }
            Ok(Event::Request(f, reply, permit, deadline)) => {
                let serves = if f.schema == 5 && exchange.is_some() {
                    let generation = u64::from_be_bytes(f.payload[8..].try_into()?);
                    actor.roam.get(&f.actor).map_or(generation == 1 && Some((f.actor%2) as u16) == group,
                        |s| s.active() && s.generation() == generation)
                } else { f.schema != 5 && actor.serves(group, f.actor) };
                if !serves || !authorized || f.epoch != v.term() || f.incarnation != id {
                    let _ = reply.try_send(Kind::Stale);
                    continue;
                }
                if admission::now() >= deadline || pending.len() >= 16 {
                    let _ = reply.try_send(Kind::Full);
                    continue;
                }
                let mut data = counter::fenced(id, v.term(), f.correlation, &f.payload);
                if f.schema == 5 {
                    data[0] = 7;
                    data[17] = group.unwrap() as u8;
                    data.truncate(34);
                    data.extend(f.actor.to_be_bytes());
                    data.extend(&f.payload[8..]);
                } else if f.schema == 3 {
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
