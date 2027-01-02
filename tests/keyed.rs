#[path="support/process.rs"]
mod process;
use atto_consensus::{oaid::{Domain,Status,PER_HOME},oaid_client::{Cluster,Proxy,Route,now}};
use atto_registry::{keyed::ActorId,keyed_balance::Load};
use process::{native,spawn_voter,wait,Node};
use std::{fs,net::{TcpListener,SocketAddr},path::Path,time::{Duration,Instant}};

const BUDGET:Duration=Duration::from_secs(18);
const DOMAIN:&[u8]=b"3\nt\nn\nf\n";

fn actor(n:u64)->Vec<u8> {
    let mut b=b"OAID\x01\0\x01t\0\x01n\0\x01f\x03".to_vec();
    b.extend(n.to_be_bytes());
    b
}

struct Lab<'a> {
    root:&'a Path,
    sockets:Vec<SocketAddr>,
    running:Vec<Option<Node>>,
}
impl<'a> Lab<'a> {
    fn new(root:&'a Path)->Self {
        use rcgen::*;
        let mut p=CertificateParams::default();
        p.is_ca=IsCa::Ca(BasicConstraints::Unconstrained);
        let ca_key=KeyPair::generate().unwrap();
        let ca=p.self_signed(&ca_key).unwrap();
        let leaves:Vec<_>=(0..17).map(|n| {
            let name=if n<15 {format!("voter-{}.test",1+n%5)} else {format!("role-{n}.test")};
            let key=KeyPair::generate().unwrap();
            let mut p=CertificateParams::new(vec![name.clone()]).unwrap();
            p.distinguished_name.push(DnType::CommonName,name);
            let cert=p.signed_by(&key,&ca,&ca_key).unwrap();
            (cert.der().to_vec(),key.serialize_der())
        }).collect();
        let mut held=vec![];
        let sockets:Vec<SocketAddr>=(0..15).map(|i|{
            if std::env::var_os("ATTO_BRIDGE").is_some() {
                if native(i%5+1) {
                    format!("172.29.156.1:{}",19600+i).parse().unwrap()
                } else {
                    format!("172.29.156.{}:7860",51+i).parse().unwrap()
                }
            } else {
                let s=TcpListener::bind("127.0.0.1:0").unwrap();
                let addr=s.local_addr().unwrap();
                held.push(s);
                addr
            }
        }).collect();
        for i in 0..=15 {
            let dir=if i<15 {root.join(i.to_string())} else {root.join("proxy")};
            fs::create_dir_all(&dir).unwrap();
            fs::write(dir.join("domain"),DOMAIN).unwrap();
            fs::write(dir.join("ca.der"),ca.der()).unwrap();
            for (k,role) in [(15,"client"),(16,"operator")] {
                fs::write(dir.join(format!("{role}.der")),&leaves[k].0).unwrap();
                if i==15 {
                    fs::write(dir.join(format!("{role}.key.der")),&leaves[k].1).unwrap();
                }
            }
            if i<15 {fs::write(dir.join("key.der"),&leaves[i].1).unwrap();}
            for g in 0..3 {
                let sub=dir.join(format!("g{g}"));
                fs::create_dir_all(&sub).unwrap();
                for j in 0..5 {
                    fs::write(sub.join(format!("{}.der",j+1)),&leaves[5*g+j].0).unwrap();
                }
                let list=sockets[5*g..5*g+5].iter().map(|s|s.to_string()).collect::<Vec<_>>();
                fs::write(sub.join("peers"),list.join("\n")).unwrap();
            }
            Cluster::read(&dir).unwrap();
        }
        drop(held);
        Self{root,sockets,running:(0..15).map(|_|None).collect()}
    }
    fn start(&mut self,g:usize) {
        for i in g*5..g*5+5 {
            assert!(self.running[i].is_none());
            self.running[i]=Some(spawn_voter(&self.root.join(i.to_string()),1+i%5,self.sockets[i],
                Some(&format!("--keyed={g}"))));
        }
    }
    fn stop(&mut self,g:usize) {
        for i in g*5..g*5+5 {drop(self.running[i].take().unwrap());}
    }
}

fn active(admin:&mut Proxy,key:&[u8],group:u8,generation:u64)->Route {
    wait("active generation",||admin.resolve(key,now()+3000)
        .filter(|r|(r.group,r.generation)==(group,generation)))
}

#[test]
fn canonical_three_quorums_cold_transfer_duplicate_and_return() {
    let root=tempfile::tempdir().unwrap();
    let mut lab=Lab::new(root.path());
    let config=root.path().join("proxy");
    let mut app=Proxy::open(&config,false).unwrap();
    let mut admin=Proxy::open(&config,true).unwrap();
    let domain=Domain::parse(DOMAIN).unwrap();
    let keys:Vec<_>=(0..1000).map(actor).filter(|k|domain.home(k)==Some(0)).take(PER_HOME+1).collect();
    let key=&keys[0];
    let other=&keys[1];
    for g in 0..3 {lab.start(g);}
    assert_eq!(app.send(key,1,11,BUDGET).unwrap().state,11);
    assert_eq!(app.send(other,1,0,BUDGET).unwrap().state,0);
    let first=active(&mut admin,key,0,1);
    let mut wrong_scope=key.clone();
    wrong_scope[7]=b'x';
    assert!(app.send(&wrong_scope,1,11,BUDGET).is_err());
    assert!(app.freeze(first,key,1,now()+2000).is_err());
    assert!(admin.at(first,key,2,20,now()+2000).is_err());
    assert_eq!(app.send(key,1,11,BUDGET).unwrap().state,11);
    assert!(app.send(key,1,12,BUDGET).is_err());
    assert!(app.send(key,3,12,BUDGET).is_err());

    // Real persistent request/commit/receipt times, including two checkpoints.
    let before=app.opened();
    let start=Instant::now();
    let mut micros=Vec::new();
    for seq in 2..=65 {
        let t=Instant::now();
        assert_eq!(app.send(other,seq,0,BUDGET).unwrap().sequence,seq);
        micros.push(t.elapsed().as_micros());
    }
    micros.sort_unstable();
    let elapsed=start.elapsed().as_secs_f64();
    println!("canonical samples=64 throughput={:.2}/s p50_us={} p95_us={} p99_us={} opens={}",
        64.0/elapsed,micros[31],micros[60],micros[63],app.opened()-before);
    assert!(app.opened()-before<16,"no session reuse");

    // The planner must select key, never the actor still on cooldown.
    lab.stop(1);
    let sample=[Load{actor:ActorId::parse(key,domain.scope()).unwrap(),group:0,generation:1,
                    weight:4,movable_after:0},
                Load{actor:ActorId::parse(other,domain.scope()).unwrap(),group:0,generation:1,
                    weight:5,movable_after:u64::MAX}];
    assert!(admin.rebalance(&sample,now(),5000,1,true,now()+5000).unwrap().is_none());
    let receipt=admin.rebalance(&sample,now(),9000,1,false,now()+9000).unwrap().unwrap();
    assert_eq!((receipt.status,receipt.generation),(Status::Processed,2));
    assert_eq!(app.at(first,key,2,3,now()+3000).unwrap().status,Status::Stale);
    lab.stop(0);
    lab.start(0);
    let recovery=Instant::now();
    assert_eq!(app.send(other,65,0,BUDGET).unwrap().sequence,65);
    assert!(app.send(key,2,3,Duration::from_millis(450)).is_err());
    lab.start(1);
    assert_eq!(app.send(key,1,11,BUDGET).unwrap().state,11);
    assert_eq!(app.send(key,2,3,BUDGET).unwrap().state,25);
    println!("canonical cold-transfer elapsed_ms={}",recovery.elapsed().as_millis());
    assert!(admin.rebalance(&sample,now(),5000,1,false,now()+5000).is_err());
    let second=active(&mut admin,key,1,2);
    assert_eq!(admin.freeze(second,key,2,now()+3000).unwrap().status,Status::Processed);
    assert_eq!(app.send(key,3,7,BUDGET).unwrap().state,57);
    let third=active(&mut admin,key,2,3);
    assert_eq!(admin.freeze(third,key,0,now()+3000).unwrap().status,Status::Processed);
    assert_eq!(app.send(key,4,2,BUDGET).unwrap().state,116);
    let back=active(&mut admin,key,0,4);
    assert_eq!(app.at(Route{term:back.term,..first},key,5,1,now()+3000).unwrap().status,Status::Stale);
    assert_eq!(app.send(key,4,2,BUDGET).unwrap().state,116);
    assert_eq!(app.send(other,66,1,BUDGET).unwrap().state,1);

    for k in &keys[2..PER_HOME] {assert_eq!(app.send(k,1,1,BUDGET).unwrap().state,1);}
    assert_eq!(app.at(Route{generation:1,..back},&keys[PER_HOME],1,1,now()+3000).unwrap().status,Status::Busy);
    assert_eq!(app.send(key,5,1,BUDGET).unwrap().state,233);
    println!("canonical three groups verified groups=3 voters=15 generation=4 final=233");
}
