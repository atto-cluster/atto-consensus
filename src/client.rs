//! Stable counter reference. Retrying uncertain writes is safe only because
//! this specific state machine deduplicates the identical delivery ID/value.
use atto_transport::{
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
        let Some((id, t)) = (0..5).filter_map(|i| self.observe(i)).max_by_key(|p| p.1) else {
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
pub struct ActorProxy(CounterProxy);

impl ActorProxy {
    pub fn new(peers: [SocketAddr; 5], monitor: Identity, client: Identity) -> Self {
        let pool = ActorPool::new((4..=263).collect(), 2, 3, client).expect("static shard bindings");
        Self(CounterProxy { peers, monitor, binding: Binding::Shard(pool), route: None })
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
}

impl PairedProxy {
    pub fn new(routes: [ActorProxy; 2]) -> Self { Self { routes } }

    pub fn send(&mut self, actor: u64, seq: u64, value: u64, budget: Duration)
        -> Result<(u64, u64), Failure>
    {
        let group = atto_registry::layout::Layout::paired().group(actor).ok_or(Failure::Invalid)?;
        self.routes[group as usize].send(actor, seq, value, budget)
    }
}
