//! One authenticated sender. Keep the 1024 highest accepted delivery IDs.
//! Everything at or below the retirement boundary is permanently ineligible.
use super::decision::{self, Effect};
use std::collections::BTreeMap;

const KEEP: usize = 1024;
const MAGIC: &[u8] = b"ATTOCTR1";

#[derive(Default)]
pub struct Counter {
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
        if first <= self.retired {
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
        assert!(self.bounded && self.seen.len() <= KEEP);
        let mut out = MAGIC.to_vec();
        for n in [self.applied, self.total, self.retired, self.seen.len() as u64] {
            out.extend(n.to_be_bytes());
        }
        for (id, value) in &self.seen {
            out.extend(id.to_be_bytes());
            out.extend(value.to_be_bytes());
        }
        out.extend(crc32fast::hash(&out).to_be_bytes());
        out
    }

    pub fn valid(index: u64, bytes: &[u8]) -> bool {
        Self::decode(index, bytes).is_some()
    }

    pub fn decode(index: u64, bytes: &[u8]) -> Option<Self> {
        if !(44..=44 + KEEP * 16).contains(&bytes.len()) || !bytes.starts_with(MAGIC)
            || index == 0 || word(&bytes[8..]) != index {
            return None;
        }
        let (data, check) = bytes.split_at(bytes.len() - 4);
        let count = word(&data[32..]);
        if count > KEEP as u64 || data.len() != 40 + count as usize * 16
            || crc32fast::hash(data).to_be_bytes() != check {
            return None;
        }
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
        Some(Self { applied: index, total, retired, seen, bounded: true })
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
        assert_eq!(bytes.len(), 16428);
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
