//! Pure transition used by the replicated actor when applying one committed command.
//! A lookup is for this delivery ID only. The log and map are outside this proof.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum Effect {
    New,
    Duplicate,
    Conflict,
    Overflow,
}

pub fn apply(total: u64, prior: Option<u64>, value: u64) -> (u64, Effect) {
    match prior {
        Some(v) if v == value => (total, Effect::Duplicate),
        Some(_) => (total, Effect::Conflict),
        None => match total.checked_add(value) {
            Some(sum) => (sum, Effect::New),
            None => (total, Effect::Overflow),
        },
    }
}
/// Tuples hold the election term, delivery ID and increment.
pub fn confirm(effect: Effect, expected: (u64, u64, u64), observed: (u64, u64, u64)) -> bool {
    matches!(effect, Effect::New | Effect::Duplicate) && expected == observed
}

#[cfg(kani)]
mod proof {
    use super::*;
    #[kani::proof]
    fn exact_arithmetic_or_no_effect() {
        let total: u64 = kani::any();
        let delta: u64 = kani::any();
        let (next, result) = apply(total, None, delta);
        let exact = total as u128 + delta as u128;
        if exact > u64::MAX as u128 {
            assert_eq!(result, Effect::Overflow);
            assert_eq!(next, total)
        } else {
            assert_eq!(result, Effect::New);
            assert_eq!(next as u128, exact)
        }
    }
    #[kani::proof]
    fn replay_and_conflict_preserve_total() {
        let total: u64 = kani::any();
        let first: u64 = kani::any();
        let repeated: u64 = kani::any();
        let (after, outcome) = apply(total, Some(first), repeated);
        assert_eq!(after, total);
        assert_eq!(outcome == Effect::Duplicate, first == repeated);
        assert_eq!(outcome == Effect::Conflict, first != repeated);
    }
    #[kani::proof]
    fn acknowledgement_matches_committed_identity() {
        let total: u64 = kani::any();
        let prior: Option<u64> = kani::any();
        let a: (u64, u64, u64) = kani::any();
        let b: (u64, u64, u64) = kani::any();
        let (_, result) = apply(total, prior, b.2);
        let valid = match prior {
            Some(x) => x == b.2,
            None => total <= u64::MAX - b.2,
        };
        assert_eq!(
            confirm(result, a, b),
            valid && a.0 == b.0 && a.1 == b.1 && a.2 == b.2
        )
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn boundaries() {
        assert_eq!(apply(u64::MAX, None, 1), (u64::MAX, Effect::Overflow));
        assert_eq!(apply(u64::MAX, Some(1), 1), (u64::MAX, Effect::Duplicate));
        assert_eq!(apply(7, Some(1), 2), (7, Effect::Conflict));
        assert!(!confirm(Effect::Duplicate, (1, 2, 3), (2, 2, 3)));
        assert!(!confirm(Effect::Overflow, (1, 2, 3), (1, 2, 3)));
        assert!(confirm(Effect::New, (1, 2, 3), (1, 2, 3)));
    }
}

/// Validate the entire inclusive delivery range before touching the counter.
pub fn admissible(first: u64, count: u64, retired: u64) -> bool {
    first > retired && count != 0 && count <= 128 && first.checked_add(count - 1).is_some()
}

pub fn authorized(owner: Option<(u64, u64)>, source: u64, epoch: u64, entry_term: u64) -> bool {
    epoch != 0 && (1..=5).contains(&source) && epoch == entry_term && owner == Some((source, epoch))
}

#[cfg(kani)]
#[kani::proof]
fn no_retired_or_wrapped_id_can_enter_a_batch() {
    let first: u64 = kani::any();
    let count: u64 = kani::any();
    let retired: u64 = kani::any();
    let offset: u64 = kani::any();
    if admissible(first, count, retired) && offset < count {
        let id = first as u128 + offset as u128;
        assert!(id <= u64::MAX as u128 && id > retired as u128);
    }
}

#[cfg(kani)]
#[kani::proof]
fn a_previous_owner_cannot_reuse_an_assignment() {
    let node: u64 = kani::any();
    let old: u64 = kani::any();
    let successor: u64 = kani::any();
    let next: u64 = kani::any();
    let log_term: u64 = kani::any();
    if old < next {
        assert!(!authorized(Some((successor, next)), node, old, log_term));
        assert!(!authorized(Some((node, old)), node, old, next));
    }
}
