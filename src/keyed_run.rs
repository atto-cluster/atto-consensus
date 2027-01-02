//! Native canonical actor service. Each process owns one fixed Raft slot.
//! The TLS identity decides whether the caller is a voter, an application,
//! a placement operator or a committed-image sender from a foreign group.
use super::*;
use atto_consensus::{
    oaid::{Book,Call,Reply,Status,Op},
    oaid_client::{Cluster,Sessions,now},
};

struct Wait {
    _permit: Permit,
    term:u64,
    data:Vec<u8>,
    reply:SyncSender<Reply>,
}

fn listen(socket:TcpListener, tls:Listener, id:u64, group:u8, cluster:Cluster,
          pool:Arc<Credits>, tx:SyncSender<Event>) {
    let tls=Arc::new(tls);
    let cluster=Arc::new(cluster);
    thread::spawn(move || {
        let mut tasks:Vec<thread::JoinHandle<()>>=vec![];
        for sock in socket.incoming().flatten() {
            tasks.retain(|t|!t.is_finished());
            if tasks.len()>=64 { continue; }
            let (tls,tx,pool,c)=(tls.clone(),tx.clone(),pool.clone(),cluster.clone());
            tasks.push(thread::spawn(move || {
                let Ok((peer,mut stream))=tls.identify(sock) else {return};
                let mut tag=[0;32];
                if stream.read_exact(&mut tag).is_err() || tag!=c.fingerprint {return;}
                if peer<=5 {
                    if peer!=id {
                        let _=handle(None,id,Arc::new(Grants::default()),pool,peer,stream,tx);
                    }
                    return;
                }
                while let Ok(call)=Call::read(&mut stream) {
                    let allowed=match peer {
                        CLIENT=>matches!(call.op,Op::Locate|Op::Deliver),
                        8=>matches!(call.op,Op::Locate|Op::Freeze),
                        9.. =>call.op==Op::Install && u64::from(call.other)==(peer-9)/5,
                        _=>false,
                    };
                    if !allowed || call.group!=group || call.other>=c.domain.groups ||
                        c.domain.home(&call.key).is_none() {break;}
                    let (send,recv)=mpsc::sync_channel(1);
                    if tx.try_send(Event::Canonical(call.clone(),send)).is_err() {break;}
                    let Ok(r)=recv.recv_timeout(Duration::from_secs(4)) else {break;};
                    if r.write(&call,&mut stream).is_err() {break;}
                }
            }));
        }
    });
}

// One bounded worker per destination. A partition cannot stall the Raft
// loop or transfers to other destinations. Success caching is disposable.
// Any new leader can reconstruct all exports using only its committed log.
fn exporter(mut sessions:Sessions)->SyncSender<Vec<Call>> {
    let (tx,rx)=mpsc::sync_channel::<Vec<Call>>(1);
    thread::spawn(move || {
        let mut done=BTreeMap::new();
        for records in rx {
            for mut call in records {
                if done.get(&call.key).is_some_and(|&n|n>=call.generation) {continue;}
                call.deadline_ms=now().saturating_add(1600);
                if let Ok(reply)=sessions.call(&call) {
                    if matches!(reply.status,Status::Processed|Status::Stale) &&
                        reply.generation>=call.generation {
                        done.insert(call.key,call.generation);
                    }
                }
            }
        }
    });
    tx
}

pub(super) fn run(id:u64,group:u8)->Result<()> {
    let c=Cluster::read(".".as_ref())?;
    if !(1..=5).contains(&id) || group>=c.domain.groups { return Err("unknown keyed voter".into()); }
    let g=group as usize;
    let key=fs::read("key.der")?;
    let cert=c.nodes[g][id as usize-1].clone();
    let mut pins=vec![(CLIENT,c.client.clone()),(8,c.operator.clone())];
    let mut workers=vec![];
    for (j,nodes) in c.nodes.iter().enumerate() {
        for (slot,pin) in nodes.iter().enumerate() {
            let role=if j==g {slot+1} else {9+j*5+slot};
            pins.push((role as u64,pin.clone()));
        }
        if j!=g {
            workers.push((j as u8,exporter(Sessions::new(c.clone(),cert.clone(),key.clone()))));
        }
    }
    let tls=Listener::with_peers(c.ca.clone(),cert.clone(),key.clone(),pins)
        .map_err(|e|e.to_string())?;
    let socket=TcpListener::bind(c.peers[g][id as usize-1].resolve()?.as_slice())?;
    let mut v=Voter::open_keyed(id,"raft.db".as_ref(),group,c.fingerprint)?;
    let mut book=Book::new(c.domain.clone(),group).ok_or("bad domain")?;
    let mut links=BTreeMap::new();
    for (i,seed) in c.peers[g].iter().enumerate() {
        let to=i as u64+1;
        if to!=id {
            links.insert(to,link(to,seed.clone(),c.ca.clone(),cert.clone(),key.clone(),
                c.nodes[g][i].clone(),Some(c.fingerprint)));
        }
    }
    let (tx,rx)=mpsc::sync_channel(128);
    let credits=Credits::new(16,16*(wire_key::keyed::MAX_KEY+57));
    listen(socket,tls,id,group,c.clone(),credits.clone(),tx);
    let mut pending:BTreeMap<u64,Wait>=BTreeMap::new();
    let (mut applied,mut committed_term)=(0,0);
    let mut publish=Instant::now();
    let mut next = Instant::now() + TICK;
    loop {
        if Instant::now() >= next {
            v.tick();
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
        pending.retain(|_, p| p.term == v.term() && v.leader());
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
        if applied<v.checkpoint_index() {
            let (index,data)=v.checkpoint_data()?;
            book=Book::restore(index,&data).ok_or("bad keyed checkpoint")?;
            if !book.bound(&c.domain,group) {return Err("wrong scope or group".into());}
            applied=index;
            committed_term=v.entry_term(applied)?;
            pending.clear();
        }
        loop {
            let page=v.committed(applied)?;
            if page.is_empty() {break;}
            for (idx,data) in page {
                if idx!=applied+1 {return Err("committed index gap".into());}
                applied=idx;
                committed_term=v.entry_term(idx)?;
                if data.is_empty() {continue;}
                let call=Call::decode(&data)?;
                let result=book.apply(&call,committed_term);
                if let Some(p)=pending.remove(&idx) {
                    if p.data==data && p.term==committed_term && p.term==v.term() && v.leader() {
                        let _=p.reply.try_send(result);
                    }
                }
            }
        }
        if applied-v.checkpoint_index()>=32 && v.can_checkpoint() {
            v.checkpoint(applied,book.image(applied))?;
        }
        // Wait for the elected leader's current-term entry to commit.
        let authorized=v.leader() && !v.draining() && committed_term==v.term();
        credits.publish(authorized.then_some(v.term()));
        if authorized && Instant::now()>=publish {
            let exports=book.exports(1);
            for (target,worker) in &workers {
                let records:Vec<_>=exports.iter().filter(|r|r.group==*target).cloned().collect();
                if !records.is_empty() {let _=worker.try_send(records);}
            }
            publish=Instant::now()+Duration::from_millis(300);
        }
        match rx.recv_timeout(next.saturating_duration_since(Instant::now())) {
            Ok(Event::Peer(peer,msg))=>{
                if msg.has_snapshot() {
                    let s=msg.get_snapshot();
                    if !Book::restore(s.get_metadata().index,&s.data)
                        .is_some_and(|book|book.bound(&c.domain,group)) {continue;}
                }
                let _=v.step(peer,*msg);
            }
            Ok(Event::Canonical(call,reply))=>{
                let mut response=Reply{status:Status::Stale,term:0,generation:0,sequence:0,state:0};
                if authorized {
                    response.term=v.term();
                    if now()>=call.deadline_ms {
                        response.status=Status::Busy;
                    } else if call.op==Op::Locate {
                        response=book.inspect(&call.key,v.term());
                    } else if call.op==Op::Install || call.term==v.term() {
                        let mut data=Vec::new();
                        call.write(&mut data)?;
                        response.status=Status::Busy;
                        if let Ok(permit)=credits.acquire(v.term(),data.len(),None) {
                            let before=v.last_index();
                            if now()<call.deadline_ms {
                                v.propose(data.clone())?;
                                if v.last_index()>before {
                                    pending.insert(v.last_index(),Wait{_permit:permit,term:v.term(),data,reply});
                                    continue;
                                }
                            }
                        }
                    }
                }
                let _=reply.try_send(response);
            }
            Ok(_)=>return Err("wrong protocol".into()),
            Err(mpsc::RecvTimeoutError::Timeout)=>(),
            Err(_)=>return Err("listener stopped".into()),
        }
    }
}
