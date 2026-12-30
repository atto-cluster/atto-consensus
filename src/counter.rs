//! One authenticated sender. Keep the 1024 highest accepted delivery IDs.
//! Everything at or below the retirement boundary is permanently ineligible.
use super::decision::{self, Effect};
use std::collections::BTreeMap;

const KEEP: usize = 1024;
const MAGIC: &[u8] = b"ATTOCTR1";

pub struct Counter {
    pub actors: atto_node::Host,
    pub keyed: super::actors::Keyed,
    pub owner: TermOwner,
    pub applied: u64,
    pub total: u64,
    retired: u64,
    seen: BTreeMap<u64, u64>,
    pub bounded: bool,
}

fn word(data: &[u8]) -> u64 {
    u64::from_be_bytes(data[..8].try_into().unwrap())
}

impl Counter {
    pub fn apply_command(&mut self, data: &[u8]) -> Result<Effect, &'static str> {
        // Old logs used exactly two words and arbitrary IDs. Replay the complete
        // legacy prefix before activating retirement on the first tagged command.
        let legacy = data.len() == 16;
        let body = if legacy && !self.bounded {
            data
        } else if !legacy && data.first() == Some(&1) && (17..=1033).contains(&data.len())
            && data.len() % 8 == 1 {
            self.bounded = true;
            self.trim();
            &data[1..]
        } else {
            return Err("bad counter command or legacy writer after upgrade");
        };
        let first = word(body);
        let values = &body[8..];
        if first == 0 || first.checked_add((values.len() / 8 - 1) as u64).is_none() {
            return Err("invalid delivery range");
        }
        if !decision::admissible(first, (values.len() / 8) as u64, self.retired) {
            return Ok(Effect::Conflict);
        }
        // Validate the entire range before changing any effect.
        let mut total = self.total;
        let mut effect = Effect::Duplicate;
        for (offset, bytes) in values.chunks_exact(8).enumerate() {
            let id = first + offset as u64;
            let (after, result) = decision::apply(total, self.seen.get(&id).copied(), word(bytes));
            match result {
                Effect::Conflict | Effect::Overflow => return Ok(result),
                Effect::New => effect = result,
                Effect::Duplicate => {}
            }
            total = after;
        }
        for (offset, bytes) in values.chunks_exact(8).enumerate() {
            self.seen.insert(first + offset as u64, word(bytes));
        }
        self.total = total;
        if self.bounded {
            self.trim();
        }
        Ok(effect)
    }

    fn trim(&mut self) {
        while self.seen.len() > KEEP {
            self.retired = self.seen.pop_first().unwrap().0;
        }
    }

    pub fn image(&self) -> Vec<u8> {
        let core = self.counter_image();
        let mut out = b"ATTOSHR3".to_vec();
        out.extend((core.len() as u32).to_be_bytes());
        out.extend(core);
        let fixed = self.actors.image();
        out.extend((fixed.len() as u32).to_be_bytes());
        out.extend(fixed);
        out.extend(self.keyed.image());
        out.extend(crc32fast::hash(&out).to_be_bytes());
        out
    }

    fn counter_image(&self) -> Vec<u8> {
        assert!(self.bounded && self.seen.len() <= KEEP);
        let mut out = MAGIC.to_vec();
        for n in [self.applied, self.total, self.retired, self.seen.len() as u64] {
            out.extend(n.to_be_bytes());
        }
        for (id, value) in &self.seen {
            out.extend(id.to_be_bytes());
            out.extend(value.to_be_bytes());
        }
        if let Some((node, epoch)) = self.owner.assignment() {
            out[..8].copy_from_slice(b"ATTOCTR2");
            out.extend(node.to_be_bytes());
            out.extend(epoch.to_be_bytes());
        }
        out.extend(crc32fast::hash(&out).to_be_bytes());
        out
    }

    pub fn valid(index: u64, bytes: &[u8]) -> bool {
        Self::decode(index, bytes).is_some()
    }

    pub fn decode(index: u64, bytes: &[u8]) -> Option<Self> {
        let legacy = bytes.starts_with(b"ATTOSHR1");
        let virtuals = bytes.starts_with(b"ATTOSHR3");
        if !legacy && !virtuals && !bytes.starts_with(b"ATTOSHR2") {
            return Self::decode_counter(index, bytes);
        }
        if !(16..=65536).contains(&bytes.len()) { return None; }
        let (body, crc) = bytes.split_at(bytes.len() - 4);
        if crc32fast::hash(body).to_be_bytes() != crc { return None; }
        let len = u32::from_be_bytes(body[8..12].try_into().ok()?) as usize;
        if len > body.len() - 12 { return None; }
        let (core, actors) = body[12..].split_at(len);
        let mut restored = Self::decode_counter(index, core)?;
        let actors = if virtuals {
            let len = u32::from_be_bytes(actors.get(..4)?.try_into().ok()?) as usize;
            let rest = &actors[4..];
            if len > rest.len() { return None; }
            let (fixed, cold) = rest.split_at(len);
            if !restored.keyed.restore(cold)
                || restored.keyed.ids().any(|id| !super::actors::is_keyed(id)) {
                return None;
            }
            fixed
        } else { actors };
        if legacy {
            let mut previous = super::actors::legacy();
            if !previous.restore(actors) || !super::actors::upgrade(&mut previous) { return None; }
            restored.actors = previous;
        } else if !restored.actors.restore(actors) { return None; }
        Some(restored)
    }

    fn decode_counter(index: u64, bytes: &[u8]) -> Option<Self> {
        let fenced = bytes.starts_with(b"ATTOCTR2");
        if !(44..=60 + KEEP * 16).contains(&bytes.len()) || !(fenced || bytes.starts_with(MAGIC))
            || index == 0 || word(&bytes[8..]) != index {
            return None;
        }
        let (data, check) = bytes.split_at(bytes.len() - 4);
        let count = word(&data[32..]);
        if count > KEEP as u64 || data.len() != 40 + count as usize * 16 + (if fenced { 16 } else { 0 })
            || crc32fast::hash(data).to_be_bytes() != check {
            return None;
        }
        let mut owner = TermOwner::new(3);
        let data = if fenced {
            let (prefix, route) = data.split_at(data.len() - 16);
            let node = word(route);
            if !(1..=5).contains(&node) || !owner.install(node, word(&route[8..])) {
                return None;
            }
            prefix
        } else {
            data
        };
        let total = word(&data[16..]);
        let retired = word(&data[24..]);
        let mut last = retired;
        let mut seen = BTreeMap::new();
        let mut sum = 0u64;
        for pair in data[40..].chunks_exact(16) {
            let id = word(pair);
            let value = word(&pair[8..]);
            if id <= last { return None; }
            sum = sum.checked_add(value)?;
            seen.insert(id, value);
            last = id;
        }
        if sum > total || (retired == 0 && sum != total) || (retired != 0 && seen.len() != KEEP) {
            return None;
        }
        Some(Self { actors: super::actors::bind(), keyed: Default::default(), owner, applied: index, total, retired, seen, bounded: true })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn batch(first: u64, values: &[u64]) -> Vec<u8> {
        let mut data = vec![1];
        data.extend(first.to_be_bytes());
        for v in values { data.extend(v.to_be_bytes()); }
        data
    }
    #[test]
    fn retirement_survives_restore_and_rejects_corruption() {
        let mut c = Counter::default();
        for i in 1..=100000 {
            assert_eq!(c.apply_command(&batch(i, &[1])), Ok(Effect::New));
            c.applied = i;
        }
        let mut bytes = c.image();
        assert_eq!(bytes.len(), 16428 + 16 + 8 + 4 * 48 + 12);
        assert!(!Counter::valid(99999, &bytes));
        let mut restored = Counter::decode(100000, &bytes).unwrap();
        bytes[22] ^= 1;
        assert!(!Counter::valid(100000, &bytes));
        assert_eq!(restored.apply_command(&batch(98976, &[1])), Ok(Effect::Conflict));
        assert_eq!(restored.apply_command(&batch(98977, &[1])), Ok(Effect::Duplicate));
        assert_eq!(restored.total, 100000);
    }
    #[test]
    fn invalid_ranges_have_no_partial_effects() {
        let mut c = Counter::default();
        assert_eq!(c.apply_command(&batch(3, &[8])[1..]), Ok(Effect::New));
        assert_eq!(c.apply_command(&batch(2, &[3, 7])), Ok(Effect::Conflict));
        assert_eq!(c.apply_command(&batch(2, &[3, 8, u64::MAX])), Ok(Effect::Overflow));
        assert_eq!(c.total, 8);
        assert!(c.apply_command(&batch(u64::MAX, &[1, 1])).is_err());
        assert_eq!(c.apply_command(&batch(2, &[3, 8, 4])), Ok(Effect::New));
        assert_eq!(c.total, 15);
    }
}

use atto_registry::term_owner::TermOwner;

impl Default for Counter {
    fn default() -> Self {
        Self {
            actors: super::actors::bind(), keyed: Default::default(), owner: TermOwner::new(3),
            applied: 0, total: 0, retired: 0, seen: BTreeMap::new(), bounded: false,
        }
    }
}

pub fn assignment(node: u64, term: u64) -> Vec<u8> {
    let mut out = vec![2];
    out.extend(node.to_be_bytes());
    out.extend(term.to_be_bytes());
    out
}

pub fn fenced(node: u64, term: u64, id: u64, payload: &[u8]) -> Vec<u8> {
    let mut out = assignment(node, term);
    out[0] = 3;
    out.push(1);
    out.extend(id.to_be_bytes());
    out.extend(payload);
    out
}

impl Counter {
    pub fn committed(&mut self, term: u64, data: &[u8]) -> Result<Effect, &'static str> {
        if data.len() == 16 || data.first() == Some(&1) {
            return if self.owner.assignment().is_none() {
                self.apply_command(data)
            } else {
                Ok(Effect::Conflict)
            };
        }
        if data.len() < 17 { return Err("short owner envelope"); }
        let node = word(&data[1..]);
        let epoch = word(&data[9..]);
        if term != epoch || !(1..=5).contains(&node) {
            return Ok(Effect::Conflict);
        }
        match data[0] {
            2 if data.len() == 17 => {
                self.owner.install(node, term);
                Ok(Effect::Conflict) // administrative entries never acknowledge increments
            }
            4 if data.len() == 42 && data[17] == 3
                && decision::authorized(self.owner.assignment(), node, epoch, term) => {
                use atto_node::Outcome;
                let id = word(&data[34..]);
                let schema = super::actors::schema(id).ok_or("unknown durable binding")?;
                let seq = word(&data[18..]);
                let message = word(&data[26..]);
                let outcome = if super::actors::is_keyed(id) {
                    self.keyed.deliver(id, seq, message)
                } else {
                    self.actors.deliver(id, schema, seq, message)
                };
                match outcome {
                    Outcome::Applied => {
                        self.bounded = true;
                        self.trim();
                        Ok(Effect::New)
                    }
                    Outcome::Duplicate => Ok(Effect::Duplicate),
                    Outcome::Rejected => Ok(Effect::Conflict),
                }
            }
            3 if decision::authorized(self.owner.assignment(), node, epoch, term) && data.get(17) == Some(&1)
                && data.len() >= 34 => self.apply_command(&data[17..]),
            _ => Ok(Effect::Conflict),
        }
    }
}

#[test]
fn migration_fences_stale_commands_even_after_a_cold_restore() {
    let mut c = Counter::default();
    let first = fenced(1, 7, 1, &10u64.to_be_bytes());
    assert_eq!(c.committed(7, &first), Ok(Effect::Conflict));
    c.committed(7, &assignment(1, 7)).unwrap();
    assert_eq!(c.committed(7, &first), Ok(Effect::New));
    c.committed(8, &assignment(3, 8)).unwrap();
    c.applied = 41;
    let mut c = Counter::decode(41, &c.image()).unwrap();
    let stale = fenced(1, 7, 2, &90u64.to_be_bytes());
    assert_eq!(c.committed(7, &stale), Ok(Effect::Conflict));
    assert_eq!(c.committed(8, &stale), Ok(Effect::Conflict));
    assert_eq!(c.committed(8, &first[17..]), Ok(Effect::Conflict));
    assert_eq!(c.committed(8, &fenced(3, 8, 1, &10u64.to_be_bytes())), Ok(Effect::Duplicate));
    assert_eq!(c.committed(8, &fenced(3, 8, 2, &5u64.to_be_bytes())), Ok(Effect::New));
    assert_eq!(c.total, 15);
}

#[test]
fn old_shard_images_preserve_sequences_and_initialize_only_the_new_binding() {
    let mut c = Counter::default();
    c.bounded = true;
    c.applied = 12;
    let mut previous = super::actors::legacy();
    assert_eq!(previous.deliver(6, 601, 1, 17), atto_node::Outcome::Applied);
    let core = c.counter_image();
    let mut image = b"ATTOSHR1".to_vec();
    image.extend((core.len() as u32).to_be_bytes());
    image.extend(core);
    image.extend(previous.image());
    image.extend(crc32fast::hash(&image).to_be_bytes());
    let mut restored = Counter::decode(12, &image).unwrap();
    assert_eq!(restored.actors.deliver(6, 601, 1, 17), atto_node::Outcome::Duplicate);
    assert_eq!(super::actors::values(&restored.actors), [0,0,17,0]);
    assert_eq!(restored.actors.deliver(7, 701, 1, 9), atto_node::Outcome::Applied);
    assert_eq!(super::actors::values(&restored.actors), [0,0,17,9]);
}

#[test]
fn virtual_keys_restore_independent_sequences_and_expire_hot_state() {
    let mut c = Counter::default();
    c.committed(7, &assignment(2, 7)).unwrap();
    let command = |key: u64, seq: u64, m: u64| {
        let mut cmd = fenced(2, 7, seq, &m.to_be_bytes());
        cmd[0] = 4;
        cmd[17] = 3;
        cmd.extend(key.to_be_bytes());
        cmd
    };
    for id in 8..=263 {
        assert_eq!(c.committed(7, &command(id,1,id)), Ok(Effect::New));
    }
    c.applied = 257;
    let image = c.image();
    assert!(image.len() < 65536);
    let mut r = Counter::decode(257, &image).unwrap();
    for id in (8..=263).rev() {
        let cmd = command(id,1,id);
        assert_eq!(r.committed(7, &cmd), Ok(Effect::Duplicate));
        assert_eq!(r.committed(7, &command(id,2,3)), Ok(Effect::New));
        assert_eq!(r.keyed.state(id).unwrap(), (id*2 + 3).to_be_bytes());
    }
    assert_eq!(r.committed(8, &command(8,3,1)), Ok(Effect::Conflict));
    assert_eq!(r.keyed.state(8).unwrap(), 19u64.to_be_bytes());
}
