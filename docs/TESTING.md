# Testing

This repo is qualified by a Rust contract model plus an Atto fixture, per
the mandatory language policy in README.md: Rust and Atto are the only
implementation and testing languages, negative cases are required, skipped
cases never count as passing, and runs record exact revisions and outcomes.

## How to run

```bash
cargo test --all-targets
```

The CI contract workflow (`.github/workflows/contract.yml`) runs the same
command on every push and pull request.

## Rust contract model — `tests/model.rs`

A std-only model of the consensus contract: quorum commits, stale-epoch
fencing and committed-entry durability. Each rule carries a positive and
a negative case:

- `quorum_commits_with_a_majority` — a strict majority commits.
- `stale_epoch_is_fenced` — a stale leader's proposals are fenced.
- `quorum_loss_blocks_new_commits_without_blocking_reads` — quorum loss
  stops commits, never reads.
- `split_votes_never_double_commit_an_index` — an index commits once.
- `seeded_elections_never_regress_an_epoch` — seeded elections never
  regress an epoch.

Seeded tests use a deterministic LCG so a failure is replayable from the
same seed.

## Atto fixture — `atto/consensus.atto`

The same rules expressed in Atto. Marked NOT_EXECUTED: the Atto backend
for this repo is not yet verified, so the fixture is a written contract,
not a passing test, until a backend runs it. Outcomes will be recorded
here with the exact revision.

## Qualification areas

README.md names: partition, crash recovery, stale owner rejection and
quorum changes. Covered today by the quorum and fencing cases; quorum
membership changes (reconfiguration) are tracked as an issue in this repo.
