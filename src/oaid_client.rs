//! Scoped, authenticated, persistent canonical actor sessions.
use super::oaid::{Call,Domain,Op,Reply,Status};
use atto_discovery::seeds::{voters,Seed};
use atto_transport::{connect_with_timeout,proxy::Failure};
use rustls::{ClientConnection,StreamOwned};
use sha2::{Digest,Sha256};
use std::{collections::BTreeMap,fs,io::{self,Write},net::TcpStream,path::Path,
    thread,time::{Duration,Instant,SystemTime,UNIX_EPOCH}};

pub fn now()->u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).ok().and_then(|v|u64::try_from(v.as_millis()).ok())
        .unwrap_or(u64::MAX)
}

#[derive(Clone)]
pub struct Cluster {
    pub domain:Domain,
    pub ca:Vec<u8>,
    pub client:Vec<u8>,
    pub operator:Vec<u8>,
    pub nodes:Vec<Vec<Vec<u8>>>,
    pub peers:Vec<[Seed;5]>,
    pub fingerprint:[u8;32],
}

impl Cluster {
    pub fn read(dir:&Path)->io::Result<Self> {
        let bad=||io::Error::from(io::ErrorKind::InvalidData);
        let domain=Domain::parse(&fs::read(dir.join("domain"))?).ok_or_else(bad)?;
        let ca=fs::read(dir.join("ca.der"))?;
        let client=fs::read(dir.join("client.der"))?;
        let operator=fs::read(dir.join("operator.der"))?;
        let mut nodes=vec![];
        let mut peers=vec![];
        for g in 0..domain.groups {
            let base=dir.join(format!("g{g}"));
            peers.push(voters(&fs::read_to_string(base.join("peers"))?)?);
            let mut pins=Vec::new();
            for i in 1..=5 { pins.push(fs::read(base.join(format!("{i}.der")))?); }
            nodes.push(pins);
        }
        let mut hash=Sha256::new().chain_update(b"ATKEYDB1").chain_update(domain.encode());
        let mut seen=std::collections::BTreeSet::new();
        for cert in [&ca,&client,&operator].into_iter().chain(nodes.iter().flatten()) {
            if cert.is_empty() || cert.len()>16384 || !seen.insert(cert) {return Err(bad());}
            hash.update((cert.len() as u32).to_be_bytes());
            hash.update(cert);
        }
        Ok(Self {domain,ca,client,operator,nodes,peers,fingerprint:hash.finalize().into()})
    }
}

type Stream=StreamOwned<ClientConnection,TcpStream>;
pub struct Sessions {
    pub cluster:Cluster,
    leaf:Vec<u8>,
    key:Vec<u8>,
    io:Vec<Option<(usize,Stream)>>,
    preferred:Vec<usize>,
    pub opened:u64,
}

impl Sessions {
    pub fn new(cluster:Cluster,leaf:Vec<u8>,key:Vec<u8>)->Self {
        let n=cluster.peers.len();
        Self {cluster,leaf,key,io:(0..n).map(|_|None).collect(),preferred:vec![0;n],opened:0}
    }

    fn open(&self,g:usize,i:usize,timeout:Duration)->Option<Stream> {
        self.cluster.peers[g][i].select(|addr| {
            let mut stream=connect_with_timeout(addr,format!("voter-{}.test",i+1),
                self.cluster.ca.clone(),self.leaf.clone(),self.key.clone(),timeout).ok()?;
            if stream.conn.peer_certificates()?.first()?.as_ref()!=self.cluster.nodes[g][i].as_slice() {return None;}
            stream.write_all(&self.cluster.fingerprint).ok()?;
            stream.flush().ok()?;
            Some(stream)
        })
    }

    /// Retry only connection establishment or an explicit nonleader answer.
    pub fn call(&mut self,c:&Call)->Result<Reply,Failure> {
        let group=c.group as usize;
        if group>=self.io.len() || c.write(io::sink()).is_err() {return Err(Failure::Invalid);}
        let mut packet=Vec::new();
        c.write(&mut packet).map_err(|_|Failure::Invalid)?;
        for k in 0..5 {
            let left=c.deadline_ms.saturating_sub(now());
            if left==0 {break;}
            let i=(self.preferred[group]+k)%5;
            let old=self.io[group].take();
            let mut s=match old {
                Some((slot,s)) if slot==i=>s,
                _=>{
                    let timeout=Duration::from_millis(left.min(350));
                    let Some(s)=self.open(group,i,timeout) else {continue;};
                    self.opened=self.opened.saturating_add(1);
                    s
                }
            };
            let left=c.deadline_ms.saturating_sub(now());
            if left==0 {break;}
            let timeout=Some(Duration::from_millis(4000.min(left)));
            s.sock.set_read_timeout(timeout).map_err(|_|Failure::Unavailable)?;
            s.sock.set_write_timeout(timeout).map_err(|_|Failure::Unavailable)?;
            s.write_all(&packet).and_then(|_|s.flush()).map_err(|_|Failure::Uncertain)?;
            let r=Reply::read(c,&mut s).map_err(|_|Failure::Uncertain)?;
            if r.status==Status::Stale && r.term==0 {continue;}
            self.io[group]=Some((i,s));
            self.preferred[group]=i;
            return Ok(r);
        }
        Err(Failure::Unavailable)
    }
}

#[derive(Clone,Copy,Debug,PartialEq,Eq)]
pub struct Route { pub group:u8, pub generation:u64, pub term:u64 }

pub struct Proxy {
    sessions:Sessions,
    cache:BTreeMap<Vec<u8>,Route>,
}

impl Proxy {
    pub fn open(dir:&Path,operator:bool)->io::Result<Self> {
        let cluster=Cluster::read(dir)?;
        let name=if operator {"operator"} else {"client"};
        let leaf=if operator {cluster.operator.clone()} else {cluster.client.clone()};
        let key=fs::read(dir.join(format!("{name}.key.der")))?;
        Ok(Self::new(Sessions::new(cluster,leaf,key)))
    }

    pub fn new(sessions:Sessions)->Self {Self{sessions,cache:BTreeMap::new()}}
    pub fn opened(&self)->u64 {self.sessions.opened}
    pub fn group_count(&self)->u8 {self.sessions.cluster.domain.groups}

    /// Hints only. Readers cannot infer the authority to write from a lookup.
    pub fn resolve(&mut self,key:&[u8],deadline_ms:u64)->Option<Route> {
        let home=self.sessions.cluster.domain.home(key)?;
        let mut best:Option<Route>=None;
        let mut fence=0;
        for offset in 0..self.group_count() {
            let group=(home+offset)%self.group_count();
            let c=Call {op:Op::Locate,group,other:group,term:0,generation:0,sequence:0,value:0,
                state:0,deadline_ms:deadline_ms.min(now().saturating_add(600)),key:key.to_vec()};
            let Ok(r)=self.sessions.call(&c) else {continue};
            if r.term==0 {continue;}
            let generation=match r.status {
                Status::Active if r.generation>0=>r.generation,
                Status::Absent if group==home=>1,
                Status::Frozen=>{fence=fence.max(r.generation);continue;}
                _=>continue,
            };
            if best.is_none_or(|b|generation>b.generation) {
                best=Some(Route{group,generation,term:r.term});
            }
        }
        best.filter(|r|r.generation>=fence)
    }

    pub fn at(&mut self,route:Route,key:&[u8],sequence:u64,value:u64,deadline_ms:u64)
        ->Result<Reply,Failure> {
        self.sessions.call(&Call{op:Op::Deliver,group:route.group,other:route.group,
            term:route.term,generation:route.generation,sequence,value,state:0,deadline_ms,key:key.to_vec()})
    }

    pub fn freeze(&mut self,route:Route,key:&[u8],target:u8,deadline_ms:u64)->Result<Reply,Failure> {
        if target>=self.group_count() || self.sessions.cluster.domain.home(key).is_none() {
            return Err(Failure::Invalid);
        }
        self.cache.remove(key);
        self.sessions.call(&Call{op:Op::Freeze,group:route.group,other:target,term:route.term,
            generation:route.generation,sequence:0,value:0,state:0,deadline_ms,key:key.to_vec()})
    }

    /// Act on at most one plan from a trusted, complete load sample.
    /// Re-resolve the source and commit a generation-checked freeze. The
    /// caller must observe the installation before taking the next sample.
    pub fn rebalance(&mut self, samples:&[atto_registry::keyed_balance::Load<'_>],
        captured:u64, max_age:u64, min_gain:u64, in_flight:bool, deadline_ms:u64)
        ->Result<Option<Reply>,Failure> {
        let domain=&self.sessions.cluster.domain;
        if samples.len()>usize::from(domain.groups)*super::oaid::PER_HOME ||
            samples.iter().any(|s|domain.home(s.actor.canonical()).is_none()) {
            return Err(Failure::Invalid);
        }
        let plan=atto_registry::keyed_balance::plan(self.group_count(),samples,captured,
            now(),max_age,min_gain,in_flight).map_err(|_|Failure::Invalid)?;
        let Some(plan)=plan else {return Ok(None)};
        let key=plan.source.actor.canonical();
        let r=self.resolve(key,deadline_ms).ok_or(Failure::Unavailable)?;
        if (r.group,r.generation)!=(plan.source.group,plan.source.generation) ||
            !matches!(now().checked_sub(captured),Some(age) if age<=max_age) {
            return Err(Failure::Invalid);
        }
        self.freeze(r,key,plan.target,deadline_ms).map(Some)
    }

    pub fn send(&mut self,key:&[u8],sequence:u64,value:u64,budget:Duration)->Result<Reply,Failure> {
        if sequence==0 || sequence>i64::MAX as u64 || self.sessions.cluster.domain.home(key).is_none() {return Err(Failure::Invalid);}
        let start=Instant::now();
        let deadline=now().checked_add(u64::try_from(budget.as_millis()).map_err(|_|Failure::Invalid)?)
            .ok_or(Failure::Invalid)?;
        let mut uncertain=false;
        let mut delay=Duration::from_millis(20);
        while start.elapsed()<budget && now()<deadline {
            if let Some(r)=self.cache.get(key).copied().or_else(||self.resolve(key,deadline)) {
                match self.at(r,key,sequence,value,deadline) {
                    Ok(reply) if reply.status==Status::Processed=>{
                        if self.cache.len()>=32 {self.cache.pop_first();}
                        self.cache.insert(key.to_vec(),r);
                        return Ok(reply);
                    }
                    // A later delivery has superseded the only saved response.
                    // Nothing establishes whether this older operation ran.
                    Ok(reply) if reply.status==Status::Stale && reply.sequence>sequence &&
                        reply.generation==r.generation=>return Err(Failure::Uncertain),
                    Ok(reply) if reply.status==Status::Rejected=>{
                        return Err(if uncertain {Failure::Uncertain} else {Failure::Invalid});
                    }
                    Err(Failure::Uncertain)=>uncertain=true,
                    _=>(),
                }
                self.cache.remove(key);
            }
            thread::sleep(delay.min(budget.saturating_sub(start.elapsed())));
            delay=(delay*2).min(Duration::from_millis(200));
        }
        Err(if uncertain {Failure::Uncertain} else {Failure::Unavailable})
    }
}
