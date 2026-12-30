//! Deterministic native bindings for the durable shard.
use atto_node::{Actor, Host};

pub const IDS: [u64; 3] = [4, 5, 6];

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
        _ => None,
    }
}

pub fn bind() -> Host {
    let mut h = Host::default();
    assert!(h.bind::<Register>(4));
    assert!(h.bind::<Peak>(5));
    assert!(h.bind::<Sum>(6));
    h
}

pub fn values(h: &Host) -> [u64; 3] {
    IDS.map(|id| word(h.state(id).unwrap()))
}
