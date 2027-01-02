//! Pinned read-only transfer between independent, fixed five-voter groups.
//! A source may only export after local replay of a committed freeze.
//! All pending transfers are rebuildable. An install requires target Raft.
use super::{Bridge, Exchange, Result, actors, connect, counter};
use atto_discovery::seeds::{Seed, voters};
use std::{fs, io::{self, Read, Write}, path::Path, thread, time::Duration};

pub struct Config {
    pub pins: Vec<Vec<u8>>,
    pub seeds: Option<[Seed; 5]>,
    key: Vec<u8>,
    side: u16,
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
        // The full ordered set, including the optional reverse readers, is
        // bound to the store. A missing or changed set cannot silently downgrade.
        if dir.join("reverse").try_exists()? {
            for i in 1..=5 { pins.push(fs::read(dir.join(format!("reverse/{i}.der")))?); }
        }
        let (seeds, key) = if side == 1 || pins.len() == 28 {
            let name = if side == 1 { "reader.key.der" } else { "reverse.key.der" };
            (Some(voters(&fs::read_to_string(remote.join("peers"))?)?), fs::read(dir.join(name))?)
        } else { (None, Vec::new()) };
        Ok(Self { pins, seeds, key, side })
    }

    pub fn roaming(&self) -> bool { self.pins.len() == 28 }

    pub fn readers(&self) -> &[Vec<u8>] {
        if self.side == 0 { &self.pins[18..23] } else { &self.pins[23..] }
    }

    pub fn pull(self, id: usize, cache: Bridge, bus: Option<Exchange>) {
        let Some(seeds) = self.seeds else { return };
        thread::spawn(move || {
            let mut slot = id - 1;
            let from = self.side ^ 1;
            let base = 9 * from as usize;
            let cert = if from == 0 { 17 + id } else { 22 + id };
            let mut mobile = bus.is_some();
            loop {
                let owner = slot + 1;
                let found = seeds[slot].select(|addr| {
                    let mut io = connect(addr, format!("voter-{owner}.test"), self.pins[base].clone(),
                        self.pins[cert].clone(), self.key.clone()).ok()?;
                    let leaf = io.conn.peer_certificates()?.first()?;
                    if leaf.as_ref() != self.pins[base + owner].as_slice() { return None; }
                    if mobile {
                        let bus = bus.as_ref()?;
                        let mut marks = [0u8;128];
                        {
                            let c = bus.lock().ok()?;
                            for (&(side, key), (generation, _)) in c.iter() {
                                if side != from { continue; }
                                let i = (key as usize - 264) * 8;
                                marks[i..i+8].copy_from_slice(&generation.to_be_bytes());
                            }
                        }
                        io.write_all(b"ATTOMOV3").ok()?;
                        io.write_all(&marks).ok()?;
                        io.flush().ok()?;
                        let Some((key, generation, image)) = read_frozen(&mut io, from).ok()? else {
                            return Some(false);
                        };
                        let mut c = bus.lock().ok()?;
                        if c.get(&(from,key)).is_some_and(|(g,_)| *g >= generation) {
                            return Some(false);
                        }
                        c.insert((from,key), (generation,image));
                    } else {
                        let mut bits = [0u8; 16];
                        for &key in cache.lock().ok()?.keys() {
                            let n = (key as usize - 8) / 2;
                            bits[n/8] |= 1 << (n%8);
                        }
                        io.write_all(b"ATTOGET1").ok()?;
                        io.write_all(&bits).ok()?;
                        io.flush().ok()?;
                        let Some((key, image)) = read_image(&mut io).ok()? else {
                            return Some(false);
                        };
                        cache.lock().ok()?.entry(key).or_insert(image);
                    }
                    Some(true)
                });
                // Five peers and two protocols are relatively prime.
                if from == 0 && bus.is_some() { mobile = !mobile; }
                slot = (slot + 1) % 5;
                thread::sleep(Duration::from_millis(if found == Some(true) { 25 } else { 375 }));
            }
        });
    }
}

fn bad() -> io::Error { io::ErrorKind::InvalidData.into() }

pub fn serve(mut io: impl Read + Write, cache: &Bridge, side: u16, bus: Option<&Exchange>) -> io::Result<()> {
    let mut magic = [0;8];
    io.read_exact(&mut magic)?;
    if &magic == b"ATTOMOV3" {
        let mut marks = [0u8;128];
        io.read_exact(&mut marks)?;
        // Never re-export a remote record, even if the local group has yet to install it.
        let record = bus.ok_or_else(bad)?.lock().map_err(|_| bad())?.iter()
            .find_map(|(&(from,key),(generation,image))| {
                if from != side { return None; }
                let i = (key as usize-264)*8;
                let known = u64::from_be_bytes(marks[i..i+8].try_into().ok()?);
                (*generation > known).then(|| (key,image.clone()))
            });
        return write_record(io, record);
    }
    if side != 0 || &magic != b"ATTOGET1" { return Err(bad()); }
    let mut request = [0;16];
    io.read_exact(&mut request)?;
    let record = cache.lock().map_err(|_| bad())?.iter().find_map(|(&key, bytes)| {
        let n = (key as usize - 8) / 2;
        (request[n/8] & (1 << (n%8)) == 0).then(|| (key, bytes.clone()))
    });
    write_record(io, record)
}

fn write_record(mut io: impl Write, record: Option<(u64, Vec<u8>)>) -> io::Result<()> {
    if let Some((key, bytes)) = record {
        io.write_all(&key.to_be_bytes())?;
        io.write_all(&(bytes.len() as u32).to_be_bytes())?;
        io.write_all(&bytes)?;
    } else { io.write_all(&0u64.to_be_bytes())?; }
    io.flush()
}

fn read_frozen(mut io: impl Read, from: u16) -> io::Result<Option<(u64,u64,Vec<u8>)>> {
    let mut header = [0;8];
    io.read_exact(&mut header)?;
    let key = u64::from_be_bytes(header);
    if key == 0 { return Ok(None); }
    if !counter::roaming(key) { return Err(bad()); }
    let mut len = [0;4];
    io.read_exact(&mut len)?;
    let size = u32::from_be_bytes(len) as usize;
    if !(1..=4096-50).contains(&size) { return Err(bad()); }
    let mut image = vec![0;size];
    io.read_exact(&mut image)?;
    let slot = counter::Roamer::restore(key, (key%2) as u16, from, &image).ok_or_else(bad)?;
    if slot.active() || slot.generation() <= 1 { return Err(bad()); }
    Ok(Some((key,slot.generation(),image)))
}

#[test]
fn generation_export_requires_exact_frozen_key_and_side() {
    let mut slot = counter::Roamer::new(264,0,0).unwrap();
    assert_eq!(slot.deliver(1,1,11), atto_node::Outcome::Applied);
    let mut packet = Vec::new();
    write_record(&mut packet, Some((264,slot.image()))).unwrap();
    assert!(read_frozen(&packet[..],0).is_err());
    assert!(slot.freeze(1));
    let image = slot.export().unwrap();
    packet.clear();
    write_record(&mut packet, Some((264,image.clone()))).unwrap();
    assert_eq!(read_frozen(&packet[..],0).unwrap(),Some((264,2,image)));
    assert!(read_frozen(&packet[..],1).is_err());
    for n in 0..packet.len() { assert!(read_frozen(&packet[..n],0).is_err()); }
    packet[..8].copy_from_slice(&266u64.to_be_bytes());
    assert!(read_frozen(&packet[..],0).is_err());
    packet[8..12].copy_from_slice(&u32::MAX.to_be_bytes());
    assert!(read_frozen(&packet[..],0).is_err());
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
