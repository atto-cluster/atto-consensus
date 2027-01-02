#[path="process.rs"]
mod process;
use atto_consensus::oaid_client::Cluster;
pub use process::wait;
use process::{native,spawn_voter,Node};
use std::{fs,net::{TcpListener,SocketAddr},path::Path,time::Duration};

pub const BUDGET:Duration=Duration::from_secs(18);
pub const DOMAIN:&[u8]=b"3\nt\nn\nf\n";

pub fn actor(n:u64)->Vec<u8> {
    let mut b=b"OAID\x01\0\x01t\0\x01n\0\x01f\x03".to_vec();
    b.extend(n.to_be_bytes());
    b
}

pub struct Lab<'a> {
    root:&'a Path,
    sockets:Vec<SocketAddr>,
    running:Vec<Option<Node>>,
}
impl<'a> Lab<'a> {
    pub fn new(root:&'a Path)->Self {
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
    pub fn start(&mut self,g:usize) {
        for i in g*5..g*5+5 {
            assert!(self.running[i].is_none());
            self.running[i]=Some(spawn_voter(&self.root.join(i.to_string()),1+i%5,self.sockets[i],
                Some(&format!("--keyed={g}"))));
        }
    }
    pub fn stop(&mut self,g:usize) {
        for i in g*5..g*5+5 {drop(self.running[i].take().unwrap());}
    }
}

