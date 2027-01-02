//! Bounded roaming client. Monitor snapshots are placement hints only.
//! The leader validates the generation again at replicated apply.
use super::{copy_identity, ActorProxy, Delivery, Failure, MobileRoute, PairedProxy, Receipt};
use atto_transport::{connect_with_timeout, pipeline::MobilePipeline, proxy::Identity};
use std::{io::Read, net::SocketAddr, thread, time::{Duration, Instant, SystemTime, UNIX_EPOCH}};

#[derive(Default, Debug, Clone, Copy, PartialEq, Eq)]
pub struct MobileStats {
    pub refreshes: u64,
    pub sessions: u64,
    pub flights: u64,
}

#[derive(Default)]
pub(super) struct Pool {
    hints: [Option<MobileRoute>;16],
    sides: [Side;2],
    refreshes: u64,
}

#[derive(Default)]
struct Side {
    session: Option<((u64,u64), MobilePipeline)>,
    sessions: u64,
    flights: u64,
}

type Work = (usize, Delivery, MobileRoute);

fn observe(addr: SocketAddr, owner: u64, m: &Identity, start: Instant, budget: Duration)
    -> Option<[u8;352]>
{
    let timeout = budget.saturating_sub(start.elapsed()).min(Duration::from_millis(350));
    if timeout.is_zero() { return None; }
    let mut io = connect_with_timeout(addr,format!("voter-{owner}.test"),
        m.ca.clone(),m.leaf.clone(),m.key.clone(),timeout).ok()?;
    let mut data = [0u8;352];
    io.read_exact(&mut data).ok()?;
    Some(data)
}

pub(super) fn discover(routes: &[ActorProxy;2], start: Instant, budget: Duration)
    -> [Option<MobileRoute>;16]
{
    // Probe one snapshot per voter in parallel. Never multiply an unreachable
    // group's TCP timeout by five, or perform a separate scan per key.
    thread::scope(|scope| {
        let mut tasks = Vec::with_capacity(10);
        for (side, proxy) in routes.iter().enumerate() {
            for (slot, &addr) in proxy.0.peers.iter().enumerate() {
                let owner = slot as u64 + 1;
                let m = &proxy.0.monitor;
                if let Ok(task) = thread::Builder::new().spawn_scoped(scope, move ||
                    observe(addr,owner,m,start,budget)) {
                    tasks.push((side,owner,task));
                }
            }
        }
        let mut latest = [0;2];
        let mut hints = [[None;16];2];
        for (side,owner,task) in tasks {
            let Ok(Some(data)) = task.join() else { continue };
            let word = |i: usize| u64::from_be_bytes(data[8*i..8*i+8].try_into().unwrap());
            let term = word(1);
            if word(0) != 1 || term <= latest[side] { continue; }
            latest[side] = term;
            for (i, route) in hints[side].iter_mut().enumerate() {
                let generation = word(12 + i*2);
                *route = (generation > 0 && ((i & 1) ^ ((generation-1) & 1) as usize) == side)
                    .then_some(MobileRoute { side:side as u16,owner,term,generation });
            }
        }
        let [left,mut right] = hints;
        for (i, route) in left.into_iter().enumerate() {
            if route.map(|r| r.generation) > right[i].map(|r| r.generation) {
                right[i] = route;
            }
        }
        right
    })
}

impl Side {
    fn send(&mut self, peers: &[SocketAddr;5], client: &Identity, work: &[Work],
            start: Instant, budget: Duration, deadline: u64) -> Result<Vec<Receipt>,Failure> {
        let Some((_,_,route)) = work.first() else { return Ok(Vec::new()); };
        let leader = (route.owner,route.term);
        if start.elapsed() >= budget { return Err(Failure::Unavailable); }
        if self.session.as_ref().map(|p| p.0) != Some(leader) {
            self.session = None;
            let pipe = MobilePipeline::open(peers[route.owner as usize-1],
                copy_identity(client), route.owner, route.term)?;
            self.session = Some((leader,pipe));
            self.sessions = self.sessions.saturating_add(1);
        }
        let items: Vec<_> = work.iter().map(|x| x.1).collect();
        let gens: Vec<_> = work.iter().map(|x| x.2.generation).collect();
        if start.elapsed() >= budget { return Err(Failure::Unavailable); }
        self.flights = self.flights.saturating_add(1);
        let result = self.session.as_mut().unwrap().1.send(&items,&gens,deadline);
        if !matches!(&result, Ok(kinds) if !kinds.contains(&Receipt::Stale)) {
            self.session = None;
        }
        result
    }
}

impl PairedProxy {
    pub fn mobile_stats(&self) -> MobileStats {
        let [a,b] = &self.mobile.sides;
        MobileStats {
            refreshes: self.mobile.refreshes,
            sessions: a.sessions.saturating_add(b.sessions),
            flights: a.flights.saturating_add(b.flights),
        }
    }

    /// One outstanding sequence per actor, up to 16 distinct actors. Results
    /// are in input order. Uncertain requests must be retried unchanged.
    pub fn send_mobile_batch(&mut self, items: &[Delivery], budget: Duration)
        -> Result<Vec<Result<MobileRoute,Failure>>,Failure>
    {
        if !(1..=16).contains(&items.len()) || items.iter().enumerate().any(|(i,&(id,seq,_))|
            !(264..280).contains(&id) || seq == 0 || items[..i].iter().any(|x| x.0 == id)) {
            return Err(Failure::Invalid);
        }
        let start = Instant::now();
        let end = SystemTime::now().checked_add(budget).ok_or(Failure::Invalid)?;
        let deadline = u64::try_from(end.duration_since(UNIX_EPOCH)
            .map_err(|_| Failure::Invalid)?.as_millis()).map_err(|_| Failure::Invalid)?;
        let mut results: Vec<_> = items.iter().map(|_| Err(Failure::Unavailable)).collect();
        let mut delay = Duration::from_millis(25);
        while start.elapsed() < budget && results.iter().any(Result::is_err) {
            if items.iter().enumerate().any(|(i,x)| results[i].is_err() &&
                self.mobile.hints[x.0 as usize-264].is_none()) {
                self.mobile.refreshes = self.mobile.refreshes.saturating_add(1);
                self.mobile.hints = discover(&self.routes,start,budget);
            }
            let mut sides = [Vec::new(), Vec::new()];
            for (i,&item) in items.iter().enumerate() {
                if results[i].is_ok() { continue; }
                if let Some(route) = self.mobile.hints[item.0 as usize-264] {
                    sides[route.side as usize].push((i,item,route));
                }
            }
            let [a,b] = &mut self.mobile.sides;
            let [p,q] = &self.routes;
            let left = || a.send(&p.0.peers,&p.1,&sides[0],start,budget,deadline);
            let mut right = || b.send(&q.0.peers,&q.1,&sides[1],start,budget,deadline);
            let replies = if sides.iter().any(Vec::is_empty) {
                let mut left = left;
                [left(),right()]
            } else {
                thread::scope(|scope| {
                    let task = thread::Builder::new().spawn_scoped(scope,left);
                    let second = right();
                    let first = match task {
                        Ok(t) => t.join().unwrap_or(Err(Failure::Uncertain)),
                        Err(_) => Err(Failure::Unavailable),
                    };
                    [first,second]
                })
            };
            for (work,reply) in sides.iter().zip(replies) {
                for (j,&(index,item,route)) in work.iter().enumerate() {
                    match reply.as_ref().map(|r| r[j]) {
                        Ok(Receipt::Processed) => results[index] = Ok(route),
                        Ok(Receipt::Full) => (),
                        other => {
                            self.mobile.hints[item.0 as usize-264] = None;
                            if !matches!(other, Ok(Receipt::Stale) | Err(Failure::Unavailable) | Err(Failure::Invalid)) {
                                results[index] = Err(Failure::Uncertain);
                            }
                        }
                    }
                }
            }
            if results.iter().any(Result::is_err) {
                thread::sleep(delay.min(budget.saturating_sub(start.elapsed())));
                delay = (delay * 2).min(Duration::from_millis(250));
            }
        }
        Ok(results)
    }
}
