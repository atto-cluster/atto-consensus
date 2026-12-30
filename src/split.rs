//! One-way transfer between independent, fixed five-voter groups.
//! A source may only export after local replay of a committed freeze.
//! All pending transfers are rebuildable. An install requires target Raft.
use super::{Bridge, Result, actors, connect, counter};
use atto_discovery::seeds::{Seed, voters};
use std::{fs, io::{self, Read, Write}, path::Path, thread, time::Duration};

pub struct Config {
    pub pins: Vec<Vec<u8>>,
    pub seeds: Option<[Seed; 5]>,
    key: Vec<u8>,
}

impl Config {
    pub fn read(dir: &Path, side: u16) -> Result<Self> {
        let remote = dir.join("remote");
        let mut pins = Vec::new();
        for g in 0..2 {
            let base = if g == side { dir } else { remote.as_path() };
            pins.push(fs::read(base.join("ca.der"))?);
            for i in 1..=8 { pins.push(fs::read(base.join(format!("{i}.der")))?); }
        }
        for i in 1..=5 { pins.push(fs::read(dir.join(format!("readers/{i}.der")))?); }
        let (seeds, key) = if side == 1 {
            (Some(voters(&fs::read_to_string(remote.join("peers"))?)?),
             fs::read(dir.join("reader.key.der"))?)
        } else { (None, Vec::new()) };
        Ok(Self { pins, seeds, key })
    }

    pub fn pull(self, id: usize, cache: Bridge) {
        let Some(seeds) = self.seeds else { return };
        thread::spawn(move || {
            let mut slot = id - 1;
            loop {
                let owner = slot + 1;
                let known = {
                    let Ok(c) = cache.lock() else { return };
                    let mut bits = [0u8; 16];
                    for &key in c.keys() {
                        let n = (key as usize - 8) / 2;
                        bits[n/8] |= 1 << (n%8);
                    }
                    bits
                };
                let found = seeds[slot].select(|addr| {
                    let mut io = connect(addr, format!("voter-{owner}.test"), self.pins[0].clone(),
                        self.pins[17 + id].clone(), self.key.clone()).ok()?;
                    let leaf = io.conn.peer_certificates()?.first()?;
                    if leaf.as_ref() != self.pins[owner].as_slice() { return None; }
                    io.write_all(b"ATTOGET1").ok()?;
                    io.write_all(&known).ok()?;
                    io.flush().ok()?;
                    read_image(&mut io).ok()
                });
                let delay = if let Some(Some((key, bytes))) = found {
                    let Ok(mut c) = cache.lock() else { return };
                    c.entry(key).or_insert(bytes);
                    25
                } else { 750 };
                slot = (slot + 1) % 5;
                thread::sleep(Duration::from_millis(delay));
            }
        });
    }
}

fn bad() -> io::Error { io::ErrorKind::InvalidData.into() }

pub fn serve(mut io: impl Read + Write, cache: &Bridge) -> io::Result<()> {
    let mut request = [0; 24];
    io.read_exact(&mut request)?;
    if &request[..8] != b"ATTOGET1" { return Err(bad()); }
    // Never hold the lock across socket I/O.
    let record = cache.lock().map_err(|_| bad())?.iter().find_map(|(&key, bytes)| {
        let n = (key as usize - 8) / 2;
        (request[8+n/8] & (1 << (n%8)) == 0).then(|| (key, bytes.clone()))
    });
    if let Some((key, bytes)) = record {
        io.write_all(&key.to_be_bytes())?;
        io.write_all(&(bytes.len() as u32).to_be_bytes())?;
        io.write_all(&bytes)?;
    } else { io.write_all(&0u64.to_be_bytes())?; }
    io.flush()
}

fn read_image(mut io: impl Read) -> io::Result<Option<(u64, Vec<u8>)>> {
    let mut header = [0; 8];
    io.read_exact(&mut header)?;
    let id = u64::from_be_bytes(header);
    if id == 0 { return Ok(None); }
    if !counter::movable(id) { return Err(bad()); }
    let mut len = [0; 4];
    io.read_exact(&mut len)?;
    let size = u32::from_be_bytes(len) as usize;
    if !(1..=4096-25).contains(&size) { return Err(bad()); }
    let mut bytes = vec![0; size];
    io.read_exact(&mut bytes)?;
    let mut probe = actors::Keyed::default();
    if !probe.install_one(id, &bytes) { return Err(bad()); }
    Ok(Some((id, bytes)))
}

#[test]
fn split_reader_rejects_wrong_key_and_partial_images() {
    let mut host = actors::Keyed::default();
    assert_eq!(host.deliver(8, 1, 11), atto_node::Outcome::Applied);
    let bytes = host.export_one(8).unwrap();
    let mut packet = 8u64.to_be_bytes().to_vec();
    packet.extend((bytes.len() as u32).to_be_bytes());
    packet.extend(&bytes);
    assert_eq!(read_image(&packet[..]).unwrap(), Some((8, bytes)));
    for n in 0..packet.len() { assert!(read_image(&packet[..n]).is_err()); }
    for id in [7u64, 9, 10, 264] {
        packet[..8].copy_from_slice(&id.to_be_bytes());
        assert!(read_image(&packet[..]).is_err());
    }
    packet[..8].copy_from_slice(&8u64.to_be_bytes());
    packet[8..12].copy_from_slice(&u32::MAX.to_be_bytes());
    assert!(read_image(&packet[..]).is_err());
}
