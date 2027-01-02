//! Bounded replicated OAID state for the keyed quorum deployment.
//! The caller authenticates group traffic, orders all changes through
//! Raft and checks the deadline before proposing. Replay never reads a clock.
pub use wire_key::keyed::{Call,Op,Reply,Status};
use atto_node::{Actor,guest::{Program,Reducer}};
use atto_registry::{keyed::{ActorId,Scope},shard_route::shard_index_v1};
use std::collections::BTreeMap;

pub const PER_HOME:usize=8;
const MAGIC:&[u8]=b"ATKEYDB1";
struct Fold;
impl Program for Fold {
    const SCHEMA:u64=701;
    const SOURCE:&'static str=include_str!("../guests/fold.atto");
}

#[derive(Clone,PartialEq,Eq,Debug)]
pub struct Domain {
    pub groups:u8,
    pub tenant:String,
    pub namespace:String,
    pub actor_type:String,
}

impl Domain {
    pub fn parse(bytes:&[u8]) -> Option<Self> {
        let text=std::str::from_utf8(bytes).ok()?;
        let mut it=text.lines();
        let groups=it.next()?.parse::<u8>().ok()?;
        let mut field=|| {
            let s=it.next()?;
            (s.len()<=128 && !s.is_empty() && !s.bytes().any(|b| b.is_ascii_control())).then(||s.to_owned())
        };
        let d=Self{groups,tenant:field()?,namespace:field()?,actor_type:field()?};
        if !(2..=4).contains(&groups) || d.encode()!=bytes {return None;}
        let mut probe=b"OAID\x01".to_vec();
        for s in [&d.tenant,&d.namespace,&d.actor_type] {
            probe.extend((s.len() as u16).to_be_bytes());
            probe.extend(s.as_bytes());
        }
        probe.extend([3,0,0,0,0,0,0,0,0]);
        d.home(&probe)?;
        Some(d)
    }

    pub fn encode(&self)->Vec<u8> {
        format!("{}\n{}\n{}\n{}\n",self.groups,self.tenant,self.namespace,self.actor_type).into_bytes()
    }

    pub fn scope(&self)->Scope<'_> {
        Scope{tenant:&self.tenant,namespace:&self.namespace,actor_type:&self.actor_type}
    }

    pub fn home(&self, key:&[u8])->Option<u8> {
        if !(2..=4).contains(&self.groups) {return None;}
        let id=ActorId::parse(key,self.scope())?;
        Some((shard_index_v1(4096,&id.digest()) % i64::from(self.groups)) as u8)
    }
}

#[derive(Debug,Clone,Copy,PartialEq,Eq)]
struct Record {
    owner:u8,
    generation:u64,
    sequence:u64,
    value:u64,
    state:u64,
}

#[derive(Clone)]
pub struct Book {
    domain:Domain,
    group:u8,
    entries:BTreeMap<Vec<u8>,Record>,
}

impl Book {
    pub fn new(domain:Domain,group:u8)->Option<Self> {
        if group>=domain.groups || Domain::parse(&domain.encode())?!=domain {return None;}
        Some(Self {domain,group,entries:BTreeMap::new()})
    }

    fn response(&self,key:&[u8],term:u64,status:Status)->Reply {
        let mut out=Reply{status,term,generation:0,sequence:0,state:0};
        if let Some(r)=self.entries.get(key) {
            out.generation=r.generation;
            if r.owner==self.group || status==Status::Processed {
                out.sequence=r.sequence;
                out.state=r.state;
            }
        }
        out
    }

    pub fn inspect(&self,key:&[u8],term:u64)->Reply {
        let status=match self.entries.get(key) {
            Some(r) if r.owner==self.group=>Status::Active,
            Some(_)=>Status::Frozen,
            None=>Status::Absent,
        };
        self.response(key,term,status)
    }

    fn space(&self,home:u8)->bool {
        self.entries.keys().filter(|k|self.domain.home(k)==Some(home)).count()<PER_HOME
    }

    /// Authenticated installs may skip generations on a group that did not
    /// participate in intermediate moves. No owner can overwrite a live slot.
    pub fn apply(&mut self,call:&Call,term:u64)->Reply {
        let status=self.transition(call,term);
        if status==Status::Rejected {
            return Reply{status,term,generation:0,sequence:0,state:0};
        }
        self.response(&call.key,term,status)
    }

    fn transition(&mut self,c:&Call,term:u64)->Status {
        use Status::*;
        let Some(home)=self.domain.home(&c.key) else {return Rejected};
        if term==0 || c.sequence>i64::MAX as u64 || c.group!=self.group || c.other>=self.domain.groups ||
            c.write(std::io::sink()).is_err() {return Rejected;}
        if c.op!=Op::Install && c.term!=term {return Stale;}
        let old=self.entries.get(&c.key).copied();
        let next=match c.op {
            Op::Locate=>return Rejected,
            Op::Deliver=>{
                let r=match old {
                    Some(r) if r.owner==self.group && r.generation==c.generation=>r,
                    None if home==self.group && c.generation==1=>{
                        if !self.space(home) {return Busy;}
                        Record{owner:self.group,generation:1,sequence:0,value:0,state:0}
                    }
                    _=>return Stale,
                };
                if r.sequence==c.sequence {
                    return if r.value==c.value {Processed} else {Rejected};
                }
                if c.sequence<r.sequence {return Stale;}
                let Some(bytes)=Reducer::<Fold>::receive(&r.state.to_be_bytes(),c.value)
                    else {return Rejected};
                let Ok(bytes)=<[u8;8]>::try_from(bytes) else {return Rejected};
                Record{sequence:c.sequence,value:c.value,state:u64::from_be_bytes(bytes),..r}
            }
            Op::Freeze=>{
                let Some(r)=old else {return Stale};
                if r.owner!=self.group || r.generation!=c.generation {return Stale;}
                let Some(generation)=r.generation.checked_add(1) else {return Rejected};
                Record{owner:c.other,generation,..r}
            }
            Op::Install=>{
                if c.value>c.state || c.state>i64::MAX as u64 {return Rejected;}
                let incoming=Record{owner:self.group,generation:c.generation,sequence:c.sequence,
                    value:c.value,state:c.state};
                if let Some(r)=old {
                    if r==incoming {return Processed;}
                    if r.owner==self.group || c.generation<=r.generation {return Stale;}
                    if c.sequence<r.sequence || c.state<r.state ||
                        (c.sequence==r.sequence && (c.value,c.state)!=(r.value,r.state)) {
                        return Rejected;
                    }
                } else if home==self.group || !self.space(home) {return Rejected;}
                incoming
            }
        };
        self.entries.insert(c.key.clone(),next);
        Processed
    }

    /// Emit only the local committed freeze, with the exact destination.
    pub fn exports(&self, deadline_ms:u64)->Vec<Call> {
        self.entries.iter().filter(|(_,r)|r.owner!=self.group).map(|(key,r)|
            Call{op:Op::Install,group:r.owner,other:self.group,term:0,generation:r.generation,
                sequence:r.sequence,value:r.value,state:r.state,deadline_ms,key:key.clone()}).collect()
    }

    pub fn image(&self,index:u64)->Vec<u8> {
        let mut out=MAGIC.to_vec();
        out.extend(index.to_be_bytes());
        out.push(self.group);
        let d=self.domain.encode();
        out.extend((d.len() as u16).to_be_bytes());
        out.extend(d);
        for (key,r) in &self.entries {
            out.extend((key.len() as u16).to_be_bytes());
            out.extend(key);
            out.push(r.owner);
            for n in [r.generation,r.sequence,r.value,r.state] {out.extend(n.to_be_bytes());}
        }
        out.extend(crc32fast::hash(&out).to_be_bytes());
        out
    }

    pub fn restore(index:u64,input:&[u8])->Option<Self> {
        if input.len()>65536 {return None;}
        let (body,sum)=input.split_at_checked(input.len().checked_sub(4)?)?;
        if crc32fast::hash(body).to_be_bytes()!=sum {return None;}
        let mut bytes=body.strip_prefix(MAGIC)?;
        fn take<'a>(b:&mut &'a[u8],n:usize)->Option<&'a[u8]> {
            let (v,tail)=b.split_at_checked(n)?;
            *b=tail; Some(v)
        }
        fn number(b:&mut &[u8])->Option<u64> {Some(u64::from_be_bytes(take(b,8)?.try_into().ok()?))}
        fn field<'a>(b:&mut &'a[u8])->Option<&'a[u8]> {
            let n=u16::from_be_bytes(take(b,2)?.try_into().ok()?);
            take(b,n as usize)
        }
        if number(&mut bytes)?!=index {return None;}
        let group=take(&mut bytes,1)?[0];
        let mut book=Self::new(Domain::parse(field(&mut bytes)?)?,group)?;
        while !bytes.is_empty() {
            let key=field(&mut bytes)?;
            let home=book.domain.home(key)?;
            if !book.space(home) || book.entries.last_key_value().is_some_and(|(k,_)|k.as_slice()>=key) {
                return None;
            }
            let r=Record{owner:take(&mut bytes,1)?[0],generation:number(&mut bytes)?,
                sequence:number(&mut bytes)?,value:number(&mut bytes)?,state:number(&mut bytes)?};
            if r.owner>=book.domain.groups || r.generation==0 || r.sequence==0 || r.sequence>i64::MAX as u64 ||
                r.state>i64::MAX as u64 || r.value>r.state ||
                (r.generation==1 && (r.owner!=group || group!=home)) {return None;}
            book.entries.insert(key.to_vec(),r);
        }
        Some(book)
    }

    pub fn bound(&self,domain:&Domain,group:u8)->bool { self.group==group && &self.domain==domain }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn key(n:u64)->Vec<u8> {
        let mut b=b"OAID\x01\0\x01t\0\x01n\0\x01f\x03".to_vec();
        b.extend(n.to_be_bytes());
        b
    }
    #[test]
    fn canonical_delivery_skips_refused_numbers_but_never_reexecutes_a_passed_id() {
        let d=Domain::parse(b"3\nt\nn\nf\n").unwrap();
        let h=d.home(&key(7)).unwrap();
        let mut book=Book::new(d,h).unwrap();
        let mut c=Call{op:Op::Deliver,group:h,other:h,term:1,generation:1,sequence:1,value:u64::MAX,
            state:0,deadline_ms:1,key:key(7)};
        assert_eq!(book.apply(&c,1).status,Status::Rejected);
        c.sequence=2;c.value=4;
        assert_eq!(book.apply(&c,1).state,4);
        c.sequence=7;c.value=3;
        assert_eq!(book.apply(&c,1).state,11);
        let before=book.image(9);
        c.sequence=2;c.value=4;
        let old=book.apply(&c,1);
        assert_eq!((old.status,old.sequence),(Status::Stale,7));
        c.sequence=u64::MAX;
        assert_eq!(book.apply(&c,1).status,Status::Rejected);
        assert_eq!(book.image(9),before);
    }

    #[test]
    fn canonical_returns_preserve_fences_and_duplicate_result() {
        let d=Domain::parse(b"3\nt\nn\nf\n").unwrap();
        let mut all:Vec<_>=(0..3).map(|g|Book::new(d.clone(),g).unwrap()).collect();
        let h=d.home(&key(42)).unwrap();
        let mut c=Call{op:Op::Deliver,group:h,other:h,term:3,generation:1,sequence:1,value:11,
            state:0,deadline_ms:1,key:key(42)};
        let first=c.clone();
        assert_eq!(all[h as usize].apply(&c,3).state,11);
        let mut old=vec![];
        for i in 1..=6 {
            let g=c.group as usize;
            let target=(c.group+1)%3;
            let freeze=Call{op:Op::Freeze,other:target,sequence:0,value:0,..c.clone()};
            assert_eq!(all[g].apply(&freeze,3).status,Status::Processed);
            assert_eq!(all[g].apply(&c,3).status,Status::Stale);
            let data=all[g].image(i);
            for n in 0..data.len() {assert!(Book::restore(i,&data[..n]).is_none());}
            assert!(Book::restore(i+1,&data).is_none());
            all[g]=Book::restore(i,&data).unwrap();
            let install=all[g].exports(1).pop().unwrap();
            assert_eq!(all[target as usize].apply(&install,6).status,Status::Processed);
            old.push(install);
            c.group=target;c.other=target;c.generation+=1;
            assert_eq!(all[target as usize].apply(&c,3).status,Status::Processed);
            c.sequence+=1;c.value=1;
            assert_eq!(all[target as usize].apply(&c,3).status,Status::Processed);
            for packet in &old {
                let to=&mut all[packet.group as usize];
                let before=to.image(i);
                assert_ne!(to.apply(packet,6).status,Status::Processed);
                assert_eq!(to.image(i),before);
            }
            assert_eq!(all[h as usize].apply(&first,3).status,Status::Stale);
            assert_eq!(all.iter().filter(|b|b.inspect(&c.key,3).status==Status::Active).count(),1);
        }
        assert_eq!(all[h as usize].inspect(&c.key,3).state,767);
    }
}
