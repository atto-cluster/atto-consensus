use super::{Event, Frame, Kind, Permit};
use atto_messaging::{credits::{Credits, Grants}, Error};
use atto_wire::v2::{Offer, Request};
use std::{
    io::{self, Read, Write},
    sync::{mpsc::{self, SyncSender}, Arc},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

fn invalid() -> io::Error {
    io::ErrorKind::InvalidData.into()
}

pub fn now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH)
        .map_or(u64::MAX, |d| d.as_millis() as u64)
}

fn reply(io: &mut impl Write, frame: &Frame, kind: Kind) -> io::Result<()> {
    if frame.schema == 6 {
        // Bind every receipt (including stale/full) to the submitted generation.
        let generation = frame.payload.get(8..16).ok_or_else(invalid)?;
        io.write_all(generation)?;
    }
    let mut response = frame.clone();
    response.kind = kind;
    response.payload.clear();
    response.write(io)
}

fn submit(
    io: &mut impl Write,
    tx: &SyncSender<Event>,
    f: Frame,
    permit: Permit,
    deadline: u64,
) -> io::Result<()> {
    let (reply_tx, rx) = mpsc::sync_channel(1);
    let kind = match tx.try_send(Event::Request(f.clone(), reply_tx, permit, deadline)) {
        Ok(()) => rx.recv_timeout(Duration::from_secs(4)).map_err(|_| invalid())?,
        Err(mpsc::TrySendError::Full(_)) => Kind::Full,
        Err(_) => return Err(invalid()),
    };
    reply(io, &f, kind)
}

pub fn serve(
    group: Option<u16>,
    id: u64,
    mut io: impl Read + Write,
    tx: SyncSender<Event>,
    credits: Arc<Credits>,
    grants: Arc<Grants>,
) -> io::Result<()> {
    // Legacy bounded lengths always begin with zero. Never downgrade a failed offer.
    let mut tag = [0];
    io.read_exact(&mut tag)?;
    let mut schema = 1;
    let v2 = match tag[0] {
        b'A' => {
            let offered = Offer::read(tag.as_slice().chain(&mut io))?;
            schema = offered.schema;
            if !matches!(schema, 1 | 2 | 3 | 4 | 5 | 6) { return Err(invalid()); }
            let local = Offer { min: 2, max: 2, schema };
            local.negotiate(offered)?;
            local.write(&mut io)?;
            true
        }
        0 => false,
        _ => return Err(invalid()),
    };
    if matches!(schema, 4 | 6) { return flights(group, id, schema, io, tx, credits); }
    let mut first = true;
    loop {
        let (mut f, deadline) = if v2 {
            let request = Request::read(schema, &mut io)?;
            if request.cancel {
                return Err(invalid());
            }
            (request.frame, request.deadline_ms)
        } else if first {
            first = false;
            (Frame::read(tag.as_slice().chain(&mut io))?, u64::MAX)
        } else {
            (Frame::read(&mut io)?, u64::MAX)
        };
        let reserve = v2 && schema == 1 && f.payload.is_empty();
        let bytes = f.payload.len();
        let inline = match schema {
            5 => bytes == 16,
            1 | 3 => bytes == 8,
            2 => (8..=1024).contains(&bytes) && bytes % 8 == 0
                && f.correlation.checked_add((bytes / 8 - 1) as u64).is_some(),
            _ => false,
        };
        let binding = if schema == 5 { super::counter::roaming(f.actor) } else if schema == 3 { super::actors::schema(f.actor).is_some() } else { f.actor == 3 };
        if f.kind != Kind::Send || f.schema != schema || f.sender != 2 || !binding
            || (!reserve && !inline)
        {
            return Err(invalid());
        }
        if schema != 5 && !super::counter::movable(f.actor) && group.is_some() && atto_registry::layout::Layout::paired().group(f.actor) != group {
            reply(&mut io, &f, Kind::Stale)?;
            continue;
        }
        if f.incarnation != id {
            reply(&mut io, &f, Kind::Stale)?;
            continue;
        }
        let wait = v2.then(|| {
            Instant::now() + Duration::from_millis(deadline.saturating_sub(now()).min(3000))
        });
        let permit = match credits.acquire(f.epoch, bytes.max(8), wait) {
            Ok(p) => p,
            Err(Error::Stale) => {
                reply(&mut io, &f, Kind::Stale)?;
                continue;
            }
            Err(_) => {
                reply(&mut io, &f, Kind::Full)?;
                continue;
            }
        };
        let permit = if reserve {
            let remaining = deadline.saturating_sub(now()).min(3000);
            if remaining == 0 {
                drop(permit);
                reply(&mut io, &f, Kind::Full)?;
                continue;
            }
            let expires = Instant::now() + Duration::from_millis(remaining);
            let grant = grants.hold(f.epoch, expires, permit);
            reply(&mut io, &f, Kind::Admitted)?;
            let next = Request::read(1, &mut io)?;
            let mut identity = next.frame.clone();
            identity.payload.clear();
            if identity != f || next.deadline_ms != deadline {
                return Err(invalid());
            }
            if next.cancel {
                drop(grant);
                // No proposal. EOF ends this cancelled session.
                return Ok(());
            }
            if next.frame.payload.len() != 8 {
                return Err(invalid());
            }
            f = next.frame;
            let Some(claimed) = grant.claim(Instant::now()) else {
                reply(&mut io, &f, Kind::Full)?;
                continue;
            };
            claimed
        } else {
            permit
        };
        submit(&mut io, &tx, f, permit, deadline)?;
    }
}

// Read and validate the entire flight before submitting anything. At most
// one outstanding command per actor, all charged to the shared credit pool.
fn flights(
    group: Option<u16>, id: u64, schema: u64, mut io: impl Read + Write,
    tx: SyncSender<Event>, credits: Arc<Credits>,
) -> io::Result<()> {
    loop {
        let mut count = [0];
        io.read_exact(&mut count)?;
        if !(1..=16).contains(&count[0]) { return Err(invalid()); }
        let mut requests: Vec<Request> = Vec::new();
        for _ in 0..count[0] {
            let r = Request::read(schema, &mut io)?;
            let f = &r.frame;
            let valid = if schema == 6 {
                super::counter::roaming(f.actor) && f.payload.len() == 16 &&
                    f.payload[8..] != [0;8]
            } else {
                f.payload.len() == 8 && super::actors::schema(f.actor).is_some()
            };
            if r.cancel || f.sender != 2 || !valid
                || requests.iter().any(|x| x.frame.actor == f.actor) {
                return Err(invalid());
            }
            requests.push(r);
        }
        let mut pending = Vec::new();
        for r in requests {
            let f = r.frame;
            if f.incarnation != id || (schema == 4 && !super::counter::movable(f.actor) && group.is_some() &&
                atto_registry::layout::Layout::paired().group(f.actor) != group) {
                reply(&mut io, &f, Kind::Stale)?;
                continue;
            }
            if now() >= r.deadline_ms {
                reply(&mut io, &f, Kind::Full)?;
                continue;
            }
            let permit = match credits.acquire(f.epoch, f.payload.len(), None) {
                Ok(p) => p,
                Err(e) => {
                    reply(&mut io, &f, if e == Error::Stale { Kind::Stale } else { Kind::Full })?;
                    continue;
                }
            };
            let (sender, rx) = mpsc::sync_channel(1);
            // The committed transition is identical to the sequential schema.
            let mut command = f.clone();
            command.schema = if schema == 6 { 5 } else { 3 };
            match tx.try_send(Event::Request(command, sender, permit, r.deadline_ms)) {
                Ok(()) => pending.push((f, rx)),
                Err(mpsc::TrySendError::Full(_)) => reply(&mut io, &f, Kind::Full)?,
                Err(_) => return Err(invalid()),
            }
        }
        let end = Instant::now() + Duration::from_secs(4);
        while !pending.is_empty() {
            if Instant::now() >= end { return Err(invalid()); }
            let mut progress = false;
            for i in (0..pending.len()).rev() {
                match pending[i].1.try_recv() {
                    Ok(result) => {
                        let (f, _) = pending.swap_remove(i);
                        reply(&mut io, &f, result)?;
                        progress = true;
                    }
                    Err(mpsc::TryRecvError::Empty) => (),
                    Err(_) => return Err(invalid()),
                }
            }
            if !progress { std::thread::sleep(Duration::from_micros(100)); }
        }
    }
}
