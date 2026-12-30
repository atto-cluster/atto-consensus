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
            if !matches!(schema, 1 | 2 | 3) { return Err(invalid()); }
            let local = Offer { min: 2, max: 2, schema };
            local.negotiate(offered)?;
            local.write(&mut io)?;
            true
        }
        0 => false,
        _ => return Err(invalid()),
    };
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
            1 | 3 => bytes == 8,
            2 => (8..=1024).contains(&bytes) && bytes % 8 == 0
                && f.correlation.checked_add((bytes / 8 - 1) as u64).is_some(),
            _ => false,
        };
        let binding = if schema == 3 { super::actors::schema(f.actor).is_some() } else { f.actor == 3 };
        if f.kind != Kind::Send || f.schema != schema || f.sender != 2 || !binding
            || (!reserve && !inline)
        {
            return Err(invalid());
        }
        if group.is_some() && atto_registry::layout::Layout::paired().group(f.actor) != group {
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
