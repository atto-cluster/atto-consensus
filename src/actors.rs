//! Deterministic native bindings for the durable shard.
use atto_node::{Actor, Host};

use atto_node::guest::{Program, Reducer};

pub const IDS: [u64; 4] = [4, 5, 6, 7];

pub struct Fold;
pub type Keyed = atto_node::virtual_actor::Virtual<Reducer<Fold>>;
pub fn is_keyed(actor: u64) -> bool { (8..=263).contains(&actor) }

pub fn aggregate(keys: &Keyed) -> [u64; 2] {
    let mut count = 0;
    let mut sum = 0u64;
    for key in keys.ids() {
        count += 1;
        sum = sum.wrapping_add(word(&keys.state(key).unwrap()));
    }
    [count, sum]
}
impl Program for Fold {
    const SCHEMA: u64 = 701;
    const SOURCE: &'static str = include_str!("../guests/fold.atto");
}

struct Register;
struct Peak;
struct Sum;

fn word(bytes: &[u8]) -> u64 {
    u64::from_be_bytes(bytes.try_into().unwrap())
}

impl Actor for Register {
    const SCHEMA: u64 = 401;
    fn initial() -> Vec<u8> { vec![0; 8] }
    fn valid(state: &[u8]) -> bool { state.len() == 8 }
    fn receive(_: &[u8], message: u64) -> Option<Vec<u8>> {
        Some(message.to_be_bytes().to_vec())
    }
}
impl Actor for Peak {
    const SCHEMA: u64 = 501;
    fn initial() -> Vec<u8> { vec![0; 8] }
    fn valid(state: &[u8]) -> bool { state.len() == 8 }
    fn receive(state: &[u8], message: u64) -> Option<Vec<u8>> {
        Some(word(state).max(message).to_be_bytes().to_vec())
    }
}
impl Actor for Sum {
    const SCHEMA: u64 = 601;
    fn initial() -> Vec<u8> { vec![0; 8] }
    fn valid(state: &[u8]) -> bool { state.len() == 8 }
    fn receive(state: &[u8], message: u64) -> Option<Vec<u8>> {
        Some(word(state).checked_add(message)?.to_be_bytes().to_vec())
    }
}

pub fn schema(id: u64) -> Option<u64> {
    match id {
        4 => Some(Register::SCHEMA),
        5 => Some(Peak::SCHEMA),
        6 => Some(Sum::SCHEMA),
        7..=263 => Some(Fold::SCHEMA),
        _ => None,
    }
}

pub fn legacy() -> Host {
    let mut h = Host::default();
    assert!(h.bind::<Register>(4));
    assert!(h.bind::<Peak>(5));
    assert!(h.bind::<Sum>(6));
    h
}

pub fn bind() -> Host {
    let mut h = legacy();
    assert!(upgrade(&mut h));
    h
}

pub fn upgrade(h: &mut Host) -> bool {
    h.bind::<Reducer<Fold>>(7)
}

pub fn values(h: &Host) -> [u64; 4] {
    IDS.map(|id| word(h.state(id).unwrap()))
}
