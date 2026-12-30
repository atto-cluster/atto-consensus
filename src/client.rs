//! Stable counter reference. Retrying uncertain writes is safe only because
//! this specific state machine deduplicates the identical delivery ID/value.
use atto_transport::{
    pipeline::{Pipeline, Kind as Receipt},
    connect,
    proxy::{Failure, Identity, Proxy, CreditProxy, ActorPool},
};
use wire_legacy::Kind;
use std::{
    io::Read,
    net::SocketAddr,
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
enum Binding {
    Legacy(Proxy),
    Credit(CreditProxy),
    Shard(ActorPool),
}

pub struct CounterProxy {
    peers: [SocketAddr; 5],
    monitor: Identity,
    binding: Binding,
    route: Option<(u64, u64)>,
}
impl CounterProxy {
    pub fn new(peers: [SocketAddr; 5], monitor: Identity, client: Identity) -> Self {
        Self {
            peers,
            monitor,
            binding: Binding::Legacy(Proxy::new(3, 2, client)),
            route: None,
        }
    }
    /// Opt in to v2 inline admission. No downgrade or new delivery ID on retry.
    pub fn with_credits(peers: [SocketAddr; 5], monitor: Identity, client: Identity) -> Self {
        Self {
            peers,
            monitor,
            binding: Binding::Credit(CreditProxy::new(3, 2, 1, client)),
            route: None,
        }
    }

    fn observe(&self, i: usize) -> Option<(u64, u64)> {
        let id = i as u64 + 1;
        let mut io = connect(
            self.peers[i],
            format!("voter-{id}.test"),
            self.monitor.ca.clone(),
            self.monitor.leaf.clone(),
            self.monitor.key.clone(),
        )
        .ok()?;
        let mut data = [0u8; 32];
        io.read_exact(&mut data).ok()?;
        let leader = u64::from_be_bytes(data[..8].try_into().ok()?);
        let term = u64::from_be_bytes(data[8..16].try_into().ok()?);
        (leader == 1 && term != 0).then_some((id, term))
    }
    fn refresh(&mut self) -> bool {
        // A dead five-voter group must not cost five serial connect timeouts.
        let proxy = &*self;
        let observed = thread::scope(|scope| {
            let tasks: Vec<_> = (0..5).filter_map(|i|
                thread::Builder::new().spawn_scoped(scope, move || proxy.observe(i)).ok()
            ).collect();
            tasks.into_iter().filter_map(|t| t.join().ok().flatten()).max_by_key(|p| p.1)
        });
        let Some((id, t)) = observed else {
            return false;
        };
        if self.route == Some((id, t)) {
            return true;
        }
        let endpoints = vec![(self.peers[id as usize - 1], format!("voter-{id}.test"))];
        let installed = match &mut self.binding {
            Binding::Legacy(p) => p.install(t, id, endpoints),
            Binding::Credit(p) => p.install(t, id, endpoints),
            Binding::Shard(p) => p.revalidate(t, id, &endpoints) || p.install(t, id, endpoints),
        };
        if !installed {
            return false;
        }
        self.route = Some((id, t));
        true
    }
    /// Return the acknowledging voter and term. The budget limits the retry loop.
    /// A blocking transport operation already started may finish later.
    pub fn increment(
        &mut self,
        delivery: u64,
        delta: u64,
        budget: Duration,
    ) -> Result<(u64, u64), Failure> {
        self.dispatch(3, delivery, delta, budget)
    }

    fn dispatch(&mut self, actor: u64, delivery: u64, delta: u64, budget: Duration)
        -> Result<(u64, u64), Failure>
    {
        if delivery == 0 {
            return Err(Failure::Invalid);
        }
        let start = Instant::now();
        let deadline = if !matches!(&self.binding, Binding::Legacy(_)) {
            let end = SystemTime::now().checked_add(budget).ok_or(Failure::Invalid)?;
            u64::try_from(end.duration_since(UNIX_EPOCH).map_err(|_| Failure::Invalid)?.as_millis())
                .map_err(|_| Failure::Invalid)?
        } else {
            0
        };
        let mut delay = Duration::from_millis(25);
        let mut uncertain = false;
        let mut ready = self.route.is_some();
        while start.elapsed() < budget {
            if !ready {
                ready = self.refresh()
            }
            if ready && start.elapsed() < budget {
                let result = match &mut self.binding {
                    Binding::Legacy(p) => p.send(1, delivery, delta.to_be_bytes().to_vec()),
                    Binding::Credit(p) => p.send(delivery, delta, deadline),
                    Binding::Shard(p) => p.send(actor, delivery, delta, deadline),
                };
                match result {
                    Ok(Kind::Processed) => return Ok(self.route.unwrap()),
                    Ok(Kind::Full) => {}
                    Ok(Kind::Stale) => {
                        self.route = None;
                        ready = false
                    }
                    Err(Failure::Invalid) => return Err(Failure::Invalid),
                    Err(Failure::Unavailable) => ready = false,
                    _ => {
                        uncertain = true;
                        ready = false
                    }
                }
            }
            thread::sleep(delay.min(budget.saturating_sub(start.elapsed())));
            delay = (delay * 2).min(Duration::from_millis(300));
        }
        Err(if uncertain {
            Failure::Uncertain
        } else {
            Failure::Unavailable
        })
    }
}

/// A stable proxy to one shard. Sequence numbers are scoped to each actor.
/// Resolve any uncertain outcome before issuing the next sequence on that actor.
pub struct ActorProxy(CounterProxy, Identity, Option<((u64, u64), Pipeline)>, Option<([SocketAddr; 5], Identity)>);

fn copy_identity(id: &Identity) -> Identity {
    Identity { ca: id.ca.clone(), leaf: id.leaf.clone(), key: id.key.clone() }
}

type Delivery = (u64, u64, u64);
type Acknowledgement = Result<(u64, u64), Failure>;

impl ActorProxy {
    pub fn new(peers: [SocketAddr; 5], monitor: Identity, client: Identity) -> Self {
        let pool = ActorPool::new((4..=263).collect(), 2, 3, copy_identity(&client)).expect("static shard bindings");
        Self(CounterProxy { peers, monitor, binding: Binding::Shard(pool), route: None }, client, None, None)
    }

    pub fn send(&mut self, actor: u64, sequence: u64, message: u64, budget: Duration)
        -> Result<(u64, u64), Failure>
    {
        if !(4..=263).contains(&actor) { return Err(Failure::Invalid); }
        self.0.dispatch(actor, sequence, message, budget)
    }
}

/// Stable actor addressing for the two independently elected groups.
/// Each group has its own session, retry state and term high-water mark.
pub struct PairedProxy {
    routes: [ActorProxy; 2],
    moved: [u64; 2],
}

impl PairedProxy {
    pub fn new(mut routes: [ActorProxy; 2]) -> Self {
        routes[0].3 = Some((routes[1].0.peers, copy_identity(&routes[1].0.monitor)));
        Self { routes, moved: [0;2] }
    }

    pub fn send(&mut self, actor: u64, seq: u64, value: u64, budget: Duration)
        -> Result<(u64, u64), Failure>
    {
        if (264..280).contains(&actor) {
            return self.send_roaming(actor, seq, value, budget).map(|r| (r.owner,r.term));
        }
        if mobile(actor) {
            return self.send_batch(&[(actor, seq, value)], budget)?.pop().ok_or(Failure::Uncertain)?;
        }
        let group = atto_registry::layout::Layout::paired().group(actor).ok_or(Failure::Invalid)?;
        self.routes[group as usize].send(actor, seq, value, budget)
    }
}

fn mobile(id: u64) -> bool { (8..=262).contains(&id) && id % 2 == 0 }

fn moved(map: [u64; 2], id: u64) -> bool {
    if !mobile(id) { return false; }
    let bit = (id as usize - 8) / 2;
    map[bit / 64] & (1 << (bit % 64)) != 0
}

impl ActorProxy {
    // Hints only. The receiving Raft group checks admission and commit.
    fn movements(&self, owner: u64) -> Option<[u64; 2]> {
        Self::read_map(&self.0.peers, &self.0.monitor, owner)
    }

    fn read_map(peers: &[SocketAddr;5], m: &Identity, owner: u64) -> Option<[u64; 2]> {
        let mut io = connect(peers[owner as usize - 1], format!("voter-{owner}.test"),
            m.ca.clone(), m.leaf.clone(), m.key.clone()).ok()?;
        let mut status = [0u8; 96];
        io.read_exact(&mut status).ok()?;
        Some([u64::from_be_bytes(status[80..88].try_into().ok()?),
            u64::from_be_bytes(status[88..].try_into().ok()?)])
    }

    fn flight(&mut self, mut work: Vec<(usize, Delivery)>, start: Instant,
              budget: Duration, deadline: u64, mut redirects: Option<&mut Vec<(usize, Delivery, bool)>>) -> Vec<(usize, Acknowledgement)> {
        let mut done = Vec::new();
        let mut uncertain = [false; 16];
        // A pipeline failure does not invalidate the sequential pool.
        // Preserve its installed term so refresh can confirm the same leader.
        let mut ready = self.0.route.is_some();
        let mut pause = Duration::from_millis(25);
        while !work.is_empty() && start.elapsed() < budget {
            if !ready {
                ready = self.0.refresh();
                // Installed bits are permanent. A destination follower can
                // provide a positive hint even when no source voter survives.
                if let (false, Some((peers, monitor)), Some(out)) =
                    (ready, &self.3, redirects.as_deref_mut()) {
                    if work.iter().any(|(_,item)| mobile(item.0)) {
                        for slot in 1..=5 {
                            if start.elapsed() >= budget { break; }
                            if let Some(map) = Self::read_map(peers, monitor, slot) {
                                work.retain(|&(i, item)| {
                                    if !moved(map, item.0) { return true; }
                                    out.push((i, item, uncertain[i]));
                                    false
                                });
                                if !work.iter().any(|(_, item)| mobile(item.0)) {
                                    break;
                                }
                            }
                        }
                        // No source leader. Return per-key failures for the
                        // remaining source work before it consumes the
                        // destination retry budget.
                        if !out.is_empty() || start.elapsed() >= budget { break; }
                    }
                }
            }
            if ready {
                let route = self.0.route.expect("confirmed route");
                if self.2.as_ref().map(|s| s.0) != Some(route) {
                    self.2 = Pipeline::open(self.0.peers[route.0 as usize - 1],
                        copy_identity(&self.1), route.0, route.1).ok().map(|p| (route, p));
                }
                if start.elapsed() >= budget { break; }
                let deliveries: Vec<_> = work.iter().map(|x| x.1).collect();
                let reply = self.2.as_mut().ok_or(Failure::Unavailable)
                    .and_then(|s| s.1.send(&deliveries, deadline));
                match reply {
                    Ok(results) => {
                        let map = if redirects.is_some() && results.contains(&Receipt::Stale) {
                            self.movements(route.0).unwrap_or_default()
                        } else { [0; 2] };
                        let mut retry = Vec::new();
                        for ((index, item), result) in work.into_iter().zip(results) {
                            match result {
                                Receipt::Processed => done.push((index, Ok(route))),
                                Receipt::Full => retry.push((index, item)),
                                _ => {
                                    ready = false;
                                    self.2 = None;
                                    if moved(map, item.0) {
                                        redirects.as_mut().unwrap().push((index, item, uncertain[index]));
                                    } else { retry.push((index, item)); }
                                }
                            }
                        }
                        work = retry;
                    }
                    Err(error) => {
                        if error == Failure::Uncertain {
                            for &(index, _) in &work { uncertain[index] = true; }
                        }
                        ready = false;
                        self.2 = None;
                    }
                }
            }
            if !work.is_empty() {
                thread::sleep(pause.min(budget.saturating_sub(start.elapsed())));
                pause = (pause * 2).min(Duration::from_millis(300));
            }
        }
        for (index, _) in work {
            done.push((index, Err(if uncertain[index] { Failure::Uncertain }
                else { Failure::Unavailable })));
        }
        done
    }
}

impl PairedProxy {
    /// Send 1..=16 distinct actors concurrently across both groups.
    /// Validate the entire input before I/O. Each result is independent,
    /// returned in caller order. Resolve uncertain deliveries before advancing
    /// that actor. The retry budget cannot cancel a blocking connection.
    pub fn send_batch(&mut self, items: &[Delivery], budget: Duration)
        -> Result<Vec<Acknowledgement>, Failure>
    {
        if !(1..=16).contains(&items.len()) { return Err(Failure::Invalid); }
        let start = Instant::now();
        let end = SystemTime::now().checked_add(budget).ok_or(Failure::Invalid)?;
        let deadline = u64::try_from(end.duration_since(UNIX_EPOCH)
            .map_err(|_| Failure::Invalid)?.as_millis()).map_err(|_| Failure::Invalid)?;
        let mut groups = [Vec::new(), Vec::new()];
        for (i, &(id, seq, value)) in items.iter().enumerate() {
            if !(4..=263).contains(&id) || seq == 0 || items[..i].iter().any(|x| x.0 == id) {
                return Err(Failure::Invalid);
            }
            let group = atto_registry::layout::Layout::paired().group(id).ok_or(Failure::Invalid)?;
            let group = if moved(self.moved, id) { 1 } else { group };
            groups[group as usize].push((i, (id, seq, value)));
        }
        let [a, b] = &mut self.routes;
        let [left, right] = groups;
        let mut replies = Vec::new();
        let mut redirects = Vec::new();
        if left.is_empty() {
            replies.extend(b.flight(right, start, budget, deadline, None));
        } else if right.is_empty() {
            replies.extend(a.flight(left, start, budget, deadline, Some(&mut redirects)));
        } else {
            thread::scope(|scope| {
                let worker = thread::Builder::new()
                    .spawn_scoped(scope, || a.flight(left, start, budget, deadline, Some(&mut redirects)))
                    .map_err(|_| Failure::Unavailable)?;
                replies.extend(b.flight(right, start, budget, deadline, None));
                replies.extend(worker.join().map_err(|_| Failure::Uncertain)?);
                Ok::<(), Failure>(())
            })?;
        }
        let mut uncertain = [false; 16];
        // Each round removes at least one actor from the source set.
        // Service redirects before resuming unresolved source work. Keep
        // the original deadline and never downgrade an uncertain outcome.
        while !redirects.is_empty() {
            let mut retry = Vec::new();
            for (index, item, unknown) in redirects.drain(..) {
                let bit = (item.0 as usize - 8) / 2;
                self.moved[bit / 64] |= 1 << (bit % 64);
                uncertain[index] |= unknown;
                retry.push((index, item));
            }
            replies.extend(b.flight(retry, start, budget, deadline, None));
            if start.elapsed() >= budget { break; }
            let mut resume = Vec::new();
            replies.retain(|(i, result)| {
                let key = items[*i].0;
                if result.is_ok() || moved(self.moved, key) ||
                    atto_registry::layout::Layout::paired().group(key) != Some(0) {
                    return true;
                }
                uncertain[*i] |= matches!(result, Err(Failure::Uncertain));
                resume.push((*i, items[*i]));
                false
            });
            if !resume.is_empty() {
                replies.extend(a.flight(resume, start, budget, deadline, Some(&mut redirects)));
            }
        }
        for (index, result) in &mut replies {
            if result.is_err() && uncertain[*index] { *result = Err(Failure::Uncertain); }
        }
        replies.sort_by_key(|p| p.0);
        Ok(replies.into_iter().map(|p| p.1).collect())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MobileRoute {
    pub side: u16,
    pub owner: u64,
    pub term: u64,
    pub generation: u64,
}

impl PairedProxy {
    pub fn mobile_route(&self, actor: u64) -> Option<MobileRoute> {
        if !(264..280).contains(&actor) { return None; }
        let mut best: Option<MobileRoute> = None;
        for (side, proxy) in self.routes.iter().enumerate() {
            for (slot, addr) in proxy.0.peers.iter().enumerate() {
                let owner = slot as u64 + 1;
                let m = &proxy.0.monitor;
                let Ok(mut io) = connect(*addr,format!("voter-{owner}.test"),
                    m.ca.clone(),m.leaf.clone(),m.key.clone()) else { continue };
                let mut data = [0u8;352];
                if io.read_exact(&mut data).is_err() { continue; }
                let word = |i: usize| u64::from_be_bytes(data[8*i..8*i+8].try_into().unwrap());
                if word(0) != 1 { continue; }
                let term = word(1);
                let generation = word(12 + (actor as usize-264)*2);
                if generation > 0 && best.is_none_or(|r| (generation,term) > (r.generation,r.term)) {
                    best = Some(MobileRoute {side:side as u16,owner,term,generation});
                }
            }
        }
        best
    }

    pub fn send_at_generation(&self, r: MobileRoute, actor: u64, sequence: u64,
                              value: u64, deadline_ms: u64) -> Result<Receipt, Failure> {
        use atto_wire::{v2::{Offer,Request},Frame};
        if !(264..280).contains(&actor) || !(1..=5).contains(&r.owner) || r.side > 1 ||
            [sequence,r.term,r.generation,deadline_ms].contains(&0) { return Err(Failure::Invalid); }
        let group = &self.routes[r.side as usize];
        let m = &group.1;
        let mut io = connect(group.0.peers[r.owner as usize-1],format!("voter-{}.test",r.owner),
            m.ca.clone(),m.leaf.clone(),m.key.clone()).map_err(|_| Failure::Unavailable)?;
        let hello = Offer { min:2, max:2, schema:5 };
        hello.write(&mut io).map_err(|_| Failure::Unavailable)?;
        if Offer::read(&mut io).ok() != Some(hello) { return Err(Failure::Unavailable); }
        let mut payload = value.to_be_bytes().to_vec();
        payload.extend(r.generation.to_be_bytes());
        let frame = Frame { kind:Receipt::Send,schema:5,actor,sender:2,correlation:sequence,
            incarnation:r.owner,epoch:r.term,payload };
        Request { cancel:false,deadline_ms,frame:frame.clone() }.write(5,&mut io)
            .map_err(|_| Failure::Uncertain)?;
        let result = Frame::read(&mut io).map_err(|_| Failure::Uncertain)?;
        let mut expected = frame;
        expected.payload.clear();
        expected.kind = result.kind;
        if result != expected || !matches!(result.kind,Receipt::Processed|Receipt::Stale|Receipt::Full) {
            return Err(Failure::Uncertain);
        }
        Ok(result.kind)
    }

    pub fn send_roaming(&self, actor: u64, seq: u64, value: u64, budget: Duration)
        -> Result<MobileRoute,Failure> {
        if !(264..280).contains(&actor) || seq == 0 { return Err(Failure::Invalid); }
        let start = Instant::now();
        let end = SystemTime::now().checked_add(budget).ok_or(Failure::Invalid)?;
        let deadline = u64::try_from(end.duration_since(UNIX_EPOCH)
            .map_err(|_| Failure::Invalid)?.as_millis()).map_err(|_| Failure::Invalid)?;
        let mut failure = Failure::Unavailable;
        while start.elapsed() < budget {
            if let Some(route) = self.mobile_route(actor) {
                if start.elapsed() >= budget { break; }
                match self.send_at_generation(route, actor, seq, value, deadline) {
                    Ok(Receipt::Processed) => return Ok(route),
                    Err(Failure::Uncertain) => failure = Failure::Uncertain,
                    _ => {}
                }
            }
            thread::sleep(Duration::from_millis(50));
        }
        Err(failure)
    }
}
