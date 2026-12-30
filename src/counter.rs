//! One authenticated sender. Keep the 1024 highest accepted delivery IDs.
//! Everything at or below the retirement boundary is permanently ineligible.
use super::decision::{self, Effect};
use std::collections::BTreeMap;

const KEEP: usize = 1024;
const MAGIC: &[u8] = b"ATTOCTR1";

pub type Roamer = atto_node::mobile::Mobile<atto_node::guest::Reducer<super::actors::Fold>>;
pub fn roaming(key: u64) -> bool { (264..280).contains(&key) }
pub struct Counter {
    pub roam: BTreeMap<u64, Roamer>,
    pub realm: Option<u16>,
    pub side: Option<u16>,
    pub moved: [u64; 2],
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
        let base = self.base_image();
        if self.roam.is_empty() { return base; }
        let mut out = b"ATTOROM1".to_vec();
        out.push(self.realm.unwrap() as u8);
        out.extend((base.len() as u32).to_be_bytes());
        out.extend(base);
        for (id, actor) in &self.roam {
            let bytes = actor.image();
            out.extend(id.to_be_bytes());
            out.extend((bytes.len() as u32).to_be_bytes());
            out.extend(bytes);
        }
        out.extend(crc32fast::hash(&out).to_be_bytes());
        out
    }

    fn base_image(&self) -> Vec<u8> {
        let core = self.counter_image();
        let mut out = b"ATTOSHR3".to_vec();
        out.extend((core.len() as u32).to_be_bytes());
        out.extend(core);
        let fixed = self.actors.image();
        out.extend((fixed.len() as u32).to_be_bytes());
        out.extend(fixed);
        if let Some(side) = self.side {
            out[..8].copy_from_slice(b"ATTOSHR4");
            out.push(side as u8);
            for bits in self.moved { out.extend(bits.to_be_bytes()); }
        }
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
        if !bytes.starts_with(b"ATTOROM1") { return Self::base_decode(index, bytes); }
        if !(17..=65536).contains(&bytes.len()) { return None; }
        let (body, crc) = bytes.split_at(bytes.len()-4);
        if crc32fast::hash(body).to_be_bytes() != crc { return None; }
        let side = body[8] as u16;
        let len = u32::from_be_bytes(body[9..13].try_into().ok()?) as usize;
        let mut rest = &body[13..];
        let mut c = Self::base_decode(index, rest.get(..len)?)?;
        if side > 1 || c.side.is_some_and(|s| s != side) { return None; }
        rest = &rest[len..];
        let mut prev = 0;
        while !rest.is_empty() {
            if rest.len() < 12 { return None; }
            let id = word(rest);
            let n = u32::from_be_bytes(rest[8..12].try_into().ok()?) as usize;
            if !roaming(id) || id <= prev || n > rest.len()-12 { return None; }
            c.roam.insert(id, Roamer::restore(id, (id%2) as u16, side, &rest[12..12+n])?);
            prev = id;
            rest = &rest[12+n..];
        }
        if prev == 0 { return None; }
        c.realm = Some(side);
        Some(c)
    }

    fn base_decode(index: u64, bytes: &[u8]) -> Option<Self> {
        let legacy = bytes.starts_with(b"ATTOSHR1");
        let mobile = bytes.starts_with(b"ATTOSHR4");
        let virtuals = mobile || bytes.starts_with(b"ATTOSHR3");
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
            let cold = if mobile {
                if cold.len() < 17 || cold[0] > 1 { return None; }
                restored.side = Some(cold[0] as u16);
                restored.moved = [word(&cold[1..]), word(&cold[9..])];
                &cold[17..]
            } else { cold };
            if !restored.keyed.restore(cold)
                || restored.keyed.ids().any(|id| !super::actors::is_keyed(id)) {
                return None;
            }
            if mobile && (restored.moved == [0;2] ||
                (8..=262).step_by(2).any(|id| restored.migrated(id) && restored.keyed.state(id).is_none()) ||
                restored.keyed.ids().any(|id| match restored.side {
                    Some(0) => id % 2 != 0,
                    Some(1) => id % 2 == 0 && !restored.migrated(id),
                    _ => true,
                })) { return None; }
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
        Some(Self { roam: BTreeMap::new(), realm: None, side: None, moved: [0;2], actors: super::actors::bind(), keyed: Default::default(), owner, applied: index, total, retired, seen, bounded: true })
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
            roam: BTreeMap::new(), realm: None, side: None, moved: [0;2], actors: super::actors::bind(), keyed: Default::default(), owner: TermOwner::new(3),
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
            7..=9 if data.len() >= 34 && decision::authorized(self.owner.assignment(),node,epoch,term) => {
                // tag, leader, term, side, sequence, value, actor, generation
                let side = data[17] as u16;
                if side > 1 || self.realm.is_some_and(|s| s != side) || data.len() < 50 {
                    return Ok(Effect::Conflict);
                }
                let id = word(&data[34..]);
                if !roaming(id) { return Ok(Effect::Conflict); }
                let generation = word(&data[42..]);
                let actor = self.roam.entry(id).or_insert_with(|| Roamer::new(id,(id%2) as u16,side).unwrap());
                self.realm = Some(side);
                self.bounded = true;
                let effect = match data[0] {
                    7 if data.len() == 50 => match actor.deliver(generation,word(&data[18..]),word(&data[26..])) {
                        atto_node::Outcome::Applied => Effect::New,
                        atto_node::Outcome::Duplicate => Effect::Duplicate,
                        _ => Effect::Conflict,
                    },
                    8 if data.len() == 50 && actor.freeze(generation) => Effect::New,
                    9 if actor.generation().checked_add(1) == Some(generation) &&
                        actor.install(side ^ 1, &data[50..]) => Effect::New,
                    _ => Effect::Conflict,
                };
                Ok(effect)
            }
            5 | 6 if data.len() >= 25 && decision::authorized(self.owner.assignment(), node, epoch, term) => {
                let id = word(&data[17..]);
                let side = (data[0] - 5) as u16;
                if !movable(id) || self.migrated(id) || self.side.is_some_and(|g| g != side) {
                    return Ok(Effect::Conflict);
                }
                if side == 0 {
                    if data.len() != 25 || self.keyed.state(id).is_none() { return Ok(Effect::Conflict); }
                } else if !self.keyed.install_one(id, &data[25..]) {
                    return Ok(Effect::Conflict);
                }
                let bit = (id as usize - 8) / 2;
                self.moved[bit / 64] |= 1 << (bit % 64);
                self.side = Some(side);
                self.bounded = true;
                Ok(Effect::New)
            }
            4 if data.len() == 42 && data[17] == 3
                && decision::authorized(self.owner.assignment(), node, epoch, term) => {
                use atto_node::Outcome;
                let id = word(&data[34..]);
                if self.side == Some(0) && self.migrated(id) { return Ok(Effect::Conflict); }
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

pub fn movable(id: u64) -> bool {
    super::actors::is_keyed(id) && id % 2 == 0
}

pub fn barrier(node: u64, term: u64, id: u64, image: Option<&[u8]>) -> Vec<u8> {
    let mut out = assignment(node, term);
    out[0] = if image.is_some() { 6 } else { 5 };
    out.extend(id.to_be_bytes());
    if let Some(bytes) = image { out.extend(bytes); }
    out
}

impl Counter {
    pub fn migrated(&self, id: u64) -> bool {
        if !movable(id) { return false; }
        let bit = (id as usize - 8) / 2;
        self.moved[bit / 64] & (1 << (bit % 64)) != 0
    }

    pub fn serves(&self, group: Option<u16>, id: u64) -> bool {
        let Some(g) = group else { return true };
        if self.migrated(id) { return g == 1; }
        atto_registry::layout::Layout::paired().group(id) == Some(g)
    }
}

#[test]
fn handoff_survives_both_checkpoints_and_rejects_delayed_commands() {
    let mut src = Counter::default();
    let mut dst = Counter::default();
    for c in [&mut src, &mut dst] {
        c.committed(7, &assignment(1, 7)).unwrap();
        c.applied = 65;
    }
    let send = |seq, n: u64| {
        let mut d = fenced(1, 7, seq, &n.to_be_bytes());
        d[0] = 4;
        d[17] = 3;
        d.extend(262u64.to_be_bytes());
        d
    };
    assert_eq!(src.committed(7, &send(1, 10)), Ok(Effect::New));
    assert_eq!(src.committed(7, &barrier(1, 6, 262, None)), Ok(Effect::Conflict));
    assert_eq!(src.committed(7, &barrier(1, 7, 262, None)), Ok(Effect::New));
    let mut src = Counter::decode(65, &src.image()).unwrap();
    assert!(!src.serves(Some(0), 262) && !dst.serves(Some(1), 262));
    assert_eq!(src.committed(7, &send(2, 99)), Ok(Effect::Conflict));
    let image = src.keyed.export_one(262).unwrap();
    let install = barrier(1, 7, 262, Some(&image));
    assert_eq!(dst.committed(7, &install), Ok(Effect::New));
    let mut dst = Counter::decode(65, &dst.image()).unwrap();
    assert!(dst.serves(Some(1), 262));
    assert_eq!(dst.committed(7, &send(1, 10)), Ok(Effect::Duplicate));
    assert_eq!(dst.committed(7, &send(2, 3)), Ok(Effect::New));
    assert_eq!(dst.committed(7, &install), Ok(Effect::Conflict));
    assert_eq!(dst.keyed.state(262).unwrap(), 23u64.to_be_bytes());
}

pub fn roaming_command(node: u64, term: u64, side: u16, key: u64, generation: u64,
                       install: Option<&[u8]>) -> Vec<u8> {
    let mut data = fenced(node,term,0,&0u64.to_be_bytes());
    data[0] = if install.is_some() { 9 } else { 8 };
    data[17] = side as u8;
    data.extend(key.to_be_bytes());
    data.extend(generation.to_be_bytes());
    if let Some(image) = install { data.extend(image); }
    data
}
