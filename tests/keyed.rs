#[path="support/keyed_lab.rs"]
mod keyed_lab;
use keyed_lab::{Lab,wait,actor,DOMAIN,BUDGET};
use atto_consensus::{oaid::{Domain,Status,PER_HOME},oaid_client::{Proxy,Route,now}};
use atto_registry::{keyed::ActorId,keyed_balance::Load};
use std::time::{Duration,Instant};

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
    assert!(app.send(key,0,12,BUDGET).is_err());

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
    assert_eq!(app.send(key,7,1,BUDGET).unwrap().state,233);
    assert!(matches!(app.send(key,4,2,BUDGET),Err(atto_transport::proxy::Failure::Uncertain)));
    println!("canonical three groups verified groups=3 voters=15 generation=4 final=233");
}
