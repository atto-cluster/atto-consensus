# atto-consensus

> Distributed coordination for the Atto distributed computing platform.

**Status: proposed architecture and implementation roadmap.** Capabilities below are design targets, not claims of existing implementation or production qualification.

## Mission

Provide consistent ownership and coordination primitives. [Atto Cluster](https://github.com/atto-cluster/atto-cluster) extends [AttoLang](https://github.com/atto-lang) from local actors to multi-process, multi-machine and regional execution while preserving logical actor identities.

## Responsibilities

- Raft
- voting membership
- durable logs
- fencing epochs
- leases
- transaction coordination
- outbox integration

## Architecture

Default proposed consensus deployment is five voting nodes, with topology chosen for failure tolerance and latency. Membership changes require a safe quorum transition. Fencing must be checked by the resource accepting writes, not merely by the former owner.

The language and compiler repositories remain authoritative for guest-language semantics. Proxy actors provide location-transparent communication; Theatre and Stage govern execution and placement; Ensemble provides group membership and routing; Director provides supervision. Reuse those contracts rather than introducing competing actor systems. Cluster components communicate through versioned interfaces and explicit capabilities. Local fast paths must preserve observable remote-path semantics.

## Design constraints

- No minority writes under strong consistency or lease-only fencing.
- Authenticate peers and authorize operations independently of network reachability.
- Bound memory, queues, decoding and concurrent work; propagate backpressure explicitly.
- Preserve isolated actor memory independence, including immutable guest backing. Shared-memory optimizations require compatible explicitly shared domains.
- Treat timeouts and partitions as ambiguous outcomes; distinguish admission, delivery and processing acknowledgments.
- Keep Atto Mini free of mandatory cluster dependencies.
- Support bare metal and ordinary cloud networks without mandatory Kubernetes or external brokers.
- Maintain backend-neutral contracts and explicit capability reporting.

## Implementation roadmap

1. Specify invariants.
2. model quorum and fencing.
3. qualify persistent implementation.

Subsequent milestones include integration with existing runtime components, mixed-backend execution, failure recovery and operational documentation. API names and packaging remain subject to design review.

## Verification and acceptance

Primary qualification areas: Partition, crash recovery, stale owner rejection and quorum changes.

- Add positive and negative tests for each normative behavior.
- Exercise actual independent processes and network connections where applicable, not only mocks.
- Record exact source revisions, backend versions, configuration, test commands and outcomes.
- Report skipped, unsupported and unexecuted cases separately from passing cases.
- Use deterministic simulation and formal models for relevant invariants, then connect counterexamples to executable regression tests.
- Measure latency distributions and resource usage before making performance claims.

## Getting started and contributing

This repository is being initialized. Build commands, installation instructions, supported platforms and executable examples will be documented when an implementation and verification workflow are available. Contributions should identify the contract being implemented, failure behavior, compatibility impact and reproducible acceptance tests. Open an issue for architectural changes that affect other components.

## Related repositories

- [atto-cluster](https://github.com/atto-cluster/atto-cluster)
- [atto-node](https://github.com/atto-cluster/atto-node)
- [atto-transport](https://github.com/atto-cluster/atto-transport)
- [atto-wire](https://github.com/atto-cluster/atto-wire)
- [atto-discovery](https://github.com/atto-cluster/atto-discovery)
- [atto-theatre](https://github.com/atto-cluster/atto-theatre)
- [atto-ensemble](https://github.com/atto-cluster/atto-ensemble)
- [atto-ingress](https://github.com/atto-cluster/atto-ingress)
- [atto-storage](https://github.com/atto-cluster/atto-storage)
- [atto-deploy](https://github.com/atto-cluster/atto-deploy)
- [atto-mesh](https://github.com/atto-cluster/atto-mesh)
- [atto-edge](https://github.com/atto-cluster/atto-edge)
- [atto-observability](https://github.com/atto-cluster/atto-observability)
- [atto-cluster-cli](https://github.com/atto-cluster/atto-cluster-cli)
- [atto-cluster-conformance](https://github.com/atto-cluster/atto-cluster-conformance)
- [atto-cluster-simulation](https://github.com/atto-cluster/atto-cluster-simulation)
- [atto-cluster-formal](https://github.com/atto-cluster/atto-cluster-formal)
- [atto-cluster-benchmarks](https://github.com/atto-cluster/atto-cluster-benchmarks)

## License

A license has not been selected in this README. Consult the repository's LICENSE file when one is published.

## Mandatory implementation and testing language policy

**Only Rust and Atto (AttoLang) are approved for implementation or testing.** This applies to production code, prototypes, executable fixtures, test harnesses, integration tests, fuzzers, simulations, benchmarks and executable verification tooling. No other programming language is approved for these purposes. Documentation, declarative configuration and non-executable data are not programming-language exceptions. External technology references do not authorize other implementation or testing languages.

## Messaging and discovery architecture

Support ZeroMQ-inspired brokerless direct messaging, optional active-active live and durable brokers, and hybrid routing through Proxy actors. Distinguish network, node, service, actor and capability discovery. Reuse Theatre and Ensemble for activation and routing. Multiple active brokers and shard leaders are supported; exclusive ownership requires fencing and one authoritative writer per shard. Multi-writer replication requires compatible data semantics. Delivery topology is independent of durability and acknowledgment guarantees. These are design targets.

## Mandatory deployment portability: OCI optional

Atto Cluster must operate both with and without OCI containers. Native host processes on bare metal or virtual machines are a first-class deployment mode; OCI images and container runtimes are optional packaging and isolation integrations, not prerequisites. Kubernetes, Docker and containerd must not be required for cluster formation, Proxy messaging, discovery, consensus, storage or supervision. Use the same versioned protocols and logical identities in native, containerized and mixed clusters. Advertised endpoints, credentials, persistent state and resource limits must be explicit rather than inferred from container metadata. Native deployments must provide equivalent required security controls or fail closed when unavailable; container isolation alone is not sufficient. Qualification must include native-only, OCI-only and mixed-mode multi-process deployments, restart/rejoin and persistent-state recovery. Implementation and executable tests must use only Rust or Atto. These are mandatory design and acceptance requirements, not claims of existing support.

## Replicated counter admission

On the authenticated counter connection, send an ATTO v2 offer for schema 1 before any requests. A legacy length-prefixed v1 stream remains immediate-only. Both protocols share 16 slots and 1024 payload bytes. The leader waits at most three seconds for capacity on a v2 request, subject to the Unix millisecond deadline. The consensus thread never waits for a sender.

Send eight bytes inline or send an empty reservation and await Admitted. Follow a grant on the same session with exactly the same fields and deadline and either an eight-byte delta or a cancellation. Cancellation closes the session without proposing. Full includes expired requests. Stale requires route discovery. Only Processed confirms application. After an uncertain outcome, retry the identical ID and delta. A deadline cannot roll back a proposal. Credits bound local reservations and pending confirmations, not durable log size.

Use CounterProxy::with_credits to enable v2. The proxy keeps the same absolute deadline and delivery identity across rediscovery. The default constructor retains v1. Synchronize host clocks for absolute deadlines. Unclaimed explicit grants expire at the earlier of the request deadline and three seconds after admission. The consensus tick reclaims idle grants even while a client is blocked in a socket read. A granted slot is local to that connection and cannot migrate to a new leader.

## Counter checkpoints and delivery retention

Stop all old writers before upgrading the five voters together. Back up every database first. Old 16-byte entries replay in their original order. After the first tagged command the new log format requires upgraded readers and writers. Rolling downgrades are unsupported.

Sender 2 must allocate increasing nonzero delivery IDs across restarts. Keep at most 1024 IDs in flight or awaiting retry. The 1024 highest accepted IDs retain their values. Eviction permanently retires every ID through the largest evicted ID, including gaps. An older operation cannot execute again or recover an acknowledgement. An uncertain result outside the retry window needs reconciliation.

Each voter checkpoints every 64 applied entries after activation. One transaction replaces the image and removes the committed prefix. The image includes the index, total, retirement watermark, sorted retained IDs and deltas, plus CRC32 for accidental corruption. Snapshot transfer uses authenticated voter links. Only a matching committed command can acknowledge a client. The transport receipt only reports delivery to the peer queue.

## Batched counter increments

On a v2 client session negotiate schema 2 for inline batches only. A request contains 1 to 128 big-endian u64 deltas. Its nonzero correlation is the first delivery ID and each following delta increments that ID by one without wrapping. A batch reserves one slot and its full encoded payload byte count. The server checks the complete range before applying any new increments. A conflicting duplicate, retired ID or arithmetic overflow prevents the entire batch from applying. Only Processed confirms success. Repeat identical IDs and deltas after an uncertain write.

The network test sends 100,000 increments in 782 batches, stops the elected leader halfway through, repeats the last acknowledged ID through the new leader, restores the former leader, checks all databases, restarts the group and retries the final ID. The 2 MiB SQLite threshold is a regression check for this workload. It excludes journal files and is not a general storage guarantee.

## Committed owner for actor 3

Each newly elected leader proposes a voter assignment for its term. Before commitment the voter does not advertise an actor route or admit work. After commitment the registry permits the designated node while it holds leadership in that term. This is a logical term lease. It has no wall-clock duration and cannot authorize external side effects. A partitioned leader can temporarily believe it is active, but needs a majority to commit and return Processed.

Fenced commands carry the voter and term. During application the embedded term must equal the Raft entry term and the assignment active at that log position. The checkpoint retains that assignment, and election in a new term requires a new grant. Earlier counter images and commands are accepted only as upgrade history preceding the first assignment. Upgrade all voters together.

## Durable actor shard

Schema 3 negotiates a shared session for actor 4 (register), 5 (peak), 6 (checked sum) and 7 (Atto fold). The original counter remains on schemas 1 and 2. All five actors move together under the committed term assignment. One authenticated writer sends an eight-byte unsigned message with a sequence starting at 1 per hosted actor. Wait for Processed or retry the identical message before advancing. Only the most recent receipt per hosted actor is retained. An older sequence, gap, conflict or overflow cannot change state. A rejected transition may surface as an uncertain result.

The first four monitor words retain their original meaning. The next four expose the local register, peak, sum and Atto fold for convergence checks only. These can lag the leader. Checkpoints bind all hosted states and their latest deliveries to the counter image and applied index under one checksum. Existing counter-only checkpoints initialize empty actor bindings. Stop all old binaries before enabling these new entries and back up each database.

### Atto guest reducer

The actor at ID 7 applies the statically included guests/fold.atto to (prior state, input) using the pinned Rust backend evaluator. The result must be a nonnegative signed 64-bit integer. A failed evaluation leaves the state and last delivery unchanged. There is no upstream capability. Keep the guest code, evaluator revision and schema identical on all replicas. New program semantics require a new schema and explicit state migration.

ATTOSHR2 accepts ATTOSHR1 by restoring its exact three bindings first and initializing only the new actor. The guest CI run also invokes Cranelift on the same source and inputs and compares against the replicated result. Routing, retry and storage stay in the Rust host.

## Paired groups

Start a fresh cluster with `atto-quorum ID --paired`. Each of the five processes runs two separate Raft loops. Prepare group-0 and group-1 directories on every voter, each with a peers file, private key.der, ca.der and pinned public certificates 1.der through 8.der. Use different ports, CAs and keys per group. Each group owns a separate raft.db, term, log, checkpoint, connection set and credit pool. The original single-group invocation remains supported. This mode does not import an existing single-group database.

Layout v1 maps 4096 logical buckets onto two replica groups. Actor IDs 4 and 6 route to group 0, IDs 3, 5 and 7 to group 1. Use PairedProxy with group-scoped credentials in group order for hosted actors. The legacy counter proxy connects to group 1. Wrong-group writes cannot commit. Leadership changes affect the selected group. Eligible even keys may migrate once under the paired procedure below.

Only the separately pinned operator certificate 8 can initiate a transfer. On a new TLS session to the current leader send the current term and target voter as two big-endian u64 words. Response byte 1 means transfer started, 0 means refused. Stop issuing new work to the old leader. Wait for a higher committed term before considering the handoff complete. If a transfer aborts, rediscovery can revalidate the exact original route. In-flight operations still require same-ID reconciliation.

### Keyed Atto actors

IDs 8 through 263 activate separate Fold instances on their first successful delivery. The same schema 3 Proxy sends sequence 1 per key, then consecutive IDs. Each group keeps a single hot keyed instance. Switching keys passivates the previous instance to an in-memory record with its sequence, last message and state. The Raft log and ATTOSHR3 checkpoints supply durability. Passivation never retires a delivery receipt. The keyed section is limited to 32 KiB. Older shard images initialize an empty keyed section.

Monitor words nine and ten provide the local key count and wrapping sum of values for diagnostic checks. These are not linearizable reads. New keyed IDs require upgrading every voter before first use.

### Parallel actor requests and reconnects

Schema 4 admits 1–16 distinct actors per flight on one authenticated session.
Each command spends its own credit and commits independently using the schema 3
state transition. Receipts may arrive out of order. A partial response leaves
outstanding effects uncertain. Resolve the leader and retry identical triples
before advancing the sequence. The flight has no atomic commit guarantee.

The five lines of peers may contain socket addresses or DNS names with ports.
Each outgoing link resolves again on reconnect and requires the configured
voter certificate for that slot. The local bind resolves at startup. Changing
DNS does not change voting rights or transfer a bucket.

PairedProxy::send_batch accepts 1–16 distinct (actor, sequence, value) triples.
Both groups can progress concurrently. The outer result reports input or worker
failure. The inner results follow caller order with independent voter and term
receipts. A lost response may cause replay of the same triple. Preserve the
single-sender sequence per actor until an uncertain outcome is resolved.
The retry budget does not interrupt a blocking connect or read.

### One-way live moves in paired mode

Upgrade all voters and paired clients together before using moves. Older
versions cannot interpret the new records or ATTOSHR4 checkpoints. Back up
both groups together. Never roll one group back independently.

An operator authenticated as role 8 on the current group 0 leader sends
a zero u64, the eight ASCII bytes ATTOMOV1, the expected term and the even
key (8 through 262). Integers are big endian u64. The one-byte response
1 means proposed or already frozen. Confirm completion by a successful
PairedProxy delivery and replica convergence. A timed-out proposal may commit.

Group 0 commits a permanent freeze before exporting an immutable single-key
image from its applied state. Each process hosts both voters. The local group
1 leader proposes the image only after local source replay. Group 1 accepts
writes after its own commit. Lost quorums can pause the move indefinitely.
The frozen copy survives checkpoints for recovery and is excluded from live
counts. The status prefix gains two big endian 64-bit movement words, indexed
by (key - 8) / 2 from the low bit of the first word. The paired Proxy uses
these hints on stale receipts and keeps the same sequence and deadline.
Fresh proxies can discover a completed move from destination status during source loss. Reverse moves and automatic rebalancing remain unsupported. The system
assumes crash faults and trusted, consistently paired stores.

### Qualify a dedicated test deployment

This command permanently moves key 8. Use an empty, disposable paired cluster
with no other writers. It verifies all five voters in each group before
writing, during the move and after replay. It refuses nonempty keyed state.
If interrupted, inspect the committed state before provisioning a fresh run.

    cargo run --release --bin atto-qualify -- --move-on-empty-cluster /private/qualification

Provide group-0 and group-1 directories under the client directory. Each
contains peers (five numeric socket addresses in voter order), ca.der,
6.der and 6.key.der for monitoring, and 7.der and 7.key.der for delivery.
Only group-0 needs 8.der and 8.key.der for the operator. Restrict access to
the client directory. Keep voter private keys on their respective hosts.

The address check requires five distinct non-loopback IPs per group.
An address is not proof of a physical machine. Record the placement of
each voter independently. CI also exercises --local-fixture on shared
addresses. Both paths run the same state and delivery checks.

### Independent voter groups

Use ten fresh working directories. Run atto-quorum ID --source for IDs
1 through 5 in group 0 and atto-quorum ID --destination for IDs 1 through
5 in group 1. Each voter opens one database and one listener. Existing
single and paired databases are rejected in split mode.

Each directory needs its own peers, ca.der, 1.der through 8.der and key.der
as in paired mode. In remote/ supply the opposite group's public ca.der and
1.der through 8.der. Destinations also need remote/peers in source slot order.
Issue five distinct export-only TLS client certificates under the source CA.
Place all five public certificates in readers/1.der through readers/5.der on
all ten voters. Only destination ID i gets its corresponding private key as
reader.key.der. Never reuse these credentials across clusters. All 23 public
identities must agree in order and remain pinned across restarts. Addresses
may change. No online rotation or independent database rollback is supported.

A destination reader rotates through source voters. It requests one missing
immutable image at a time over a pinned TLS connection. No reader can submit
Raft, operator or actor traffic. The destination validates the key and image
before proposing installation. Source replay reconstructs frozen images after
crashes. Once installed, the target can restart and serve without the source.
The Proxy consults target movement flags if source leadership cannot be
resolved. Monitor responses are hints only. Both groups still enforce fences.

The paired integration test also runs ten independent processes, stops the
destination before freeze, restarts both groups, removes the entire source,
and verifies delivery through a fresh Proxy after another destination restart.
CI uses one physical runner. Separate processes do not certify host isolation.

When the source has no reachable leader but some keys have already moved,
PairedProxy forwards confirmed moves first and resumes unresolved source
work within the same deadline. Preserve sequence and payload when
retrying an uncertain result. A batch is never atomic across actors.

### Changing the voters

`Voter::open_members` opens a voter whose group can change. All other ways to
open one keep voters 1 to 5 for good, and so does `atto-quorum`.

- Every group starts with voters 1 to 5. A later voter has a higher ID and an
  empty store. It has no say until the group has added it.
- **Never use an ID for a second store**, also not after a disk was lost. The new
  store would not know how the old one voted. Add a voter with a new ID instead.
- The leader calls `steer(wanted)` once per tick until it returns true. Another
  leader can go on from any point, because every step is an entry in the log.
- **Keep removed voters running until then.** A voter that has not heard of the
  last step still asks the old group for votes.
- A leader that must go hands over first, so a new voter only needs to know the
  ones that stay.
- A new voter gets the log first. It votes once it has caught up, and then all
  changes of voters happen in one step through a joint configuration.
- Take a checkpoint when `checkpoint_outdated` is true. Otherwise a new voter that
  needs one never catches up.
- A store that holds a change is tagged, and programs that only know fixed groups
  refuse to open it. Update all voters before the first change.

Groups can have 3 to 7 voters. `tests/members.rs` covers this with real stores and
simulated messages. Power losses during a change are tested in
[atto-eventlog.rs](https://github.com/atto-open-infra/atto-eventlog.rs). Separate
machines are not tested.

### Repeated moves between independent groups

For new split stores only, provision five additional distinct export-only client
certificates issued by the destination CA. Copy their public parts into
`reverse/1.der` through `reverse/5.der` on all ten voters. Only source voter i
gets private key i as `reverse.key.der`. Also set `remote/peers` on the source
to the five destination endpoints in slot order. Every database pins the full
ordered set of 28 public identities. Existing 23-identity databases stay
one-way and refuse rebinding. Never discard a database to change this mode.

Each voter pulls over pinned mTLS. ATTOMOV3 carries 16 known generations in
actor order as big-endian u64 words. A response is a zero u64 or one key,
u32 size and frozen image. The reader verifies identity, side and frozen state
before caching. Only local replay of a committed freeze can publish that
side's image. The receiving Raft group checks the next generation and commits
installation. If either side loses quorum, progress may wait for recovery.
This assumes crash faults and intact durable stores. The two groups can run
on different machines, though CI places the ten voters on one runner.

### Repeated moves on paired and bidirectional split voters

After upgrading all paired voters and clients together, use PairedProxy::send
for Fold IDs 264 through 279. These new IDs start at generation 1 on the group
selected by parity. Existing keys and one-way split deployments retain their original
protocol. Schema 5 uses a 16-byte payload containing the value and generation
as big-endian u64 words. Use send_roaming for the original single-delivery
schema 5 path. Upgrade voters before using the new send or send_mobile_batch
path for roaming actors. Both use schema 6 without silent downgrade.

A schema 6 flight contains a one-byte count and 1–16 distinct actor requests
with the same payload as schema 5. The receiver checks all framing and
identities before submitting any request. Each reply prefixes the ordinary
empty receipt frame with the eight-byte big-endian generation. Each actor is
charged 16 bytes against the shared admission budget. Only Processed confirms
application or an identical replay. Keep one outstanding sequence per actor
and retry identical inputs after uncertain responses.

PairedProxy caches 16 routes and up to one authenticated session per group.
Both sides can progress concurrently. On a cache miss the Proxy probes
up to ten voters concurrently with a 350 ms per-operation timeout. Results retain input order. A stale
route invalidates the hint and the affected session. All retries use the
original delivery identities and absolute deadline. Socket timeouts may
extend wall-clock return beyond the retry budget. The call is not atomic
across actors. mobile_stats reports refreshes, opened sessions and flights.

Monitor words 12 through 43 (zero-based) are generation and value pairs in ID
order. Inactive slots report zeros. Operator role 8 sends zero, ASCII ATTOMOV2,
the current term, actor ID and generation (all numbers are big-endian u64).
A one-byte 1 acknowledges proposal only. Wait for the opposite group to
commit the next generation. During the gap both sides can refuse delivery.
The frozen replica retains its image for recovery. ATTOROM1 checkpoints
wrap the prior state with side-bound actor records and an outer checksum.
Do not downgrade or independently restore stores after enabling these keys.
Transfers are operator-triggered. No automatic balancing policy is enabled.


## Canonical identity service

Run `atto-quorum ID --keyed=G` from a separate writable directory per
voter. G is zero-based. IDs are 1 through 5 within each group. The native
executable is also the image entry point. Deploy two to four independent
groups with a fixed membership, scope and key inventory. Start with empty
storage. Never reuse, roll back, or independently replace a voter database.

Each directory contains the same public inventory.

* `domain` is four LF-terminated lines. Write the group count in decimal,
  tenant name, namespace, and actor type. The last line ends with LF.
* Supply `ca.der`, `client.der` and `operator.der`. Under each
  `g0`, `g1` and subsequent group directory, supply `peers` with five
  addresses in slot order and the five unique leaves `1.der` to `5.der`.
  Voter DNS names are `voter-1.test` through `voter-5.test`.
* Give each voter only its own PKCS#8 `key.der`. The application host
  receives `client.key.der`. The placement controller receives
  `operator.key.der`. Keep the CA private key offline.

All participants compare a digest of the inventory and scope on every
mTLS connection. Peer addresses may change. Store layout, role inventory
and group bindings are durable. Pin rotation and membership changes
require a separate coordinated procedure. This assumes trusted voters
that can crash and recover. A compromised source voter can impersonate
a committed export. No Byzantine quorum certificate is provided.

The std host validates the full OAID encoding against the configured scope.
Placement uses the existing 4096-shard projection followed by group modulo.
The full canonical identity remains the key throughout dispatch and replay.
The first committed delivery registers an actor at its home group. Each
home gets eight slots across all destinations. Frozen records reserve their
slots, with no eviction or reuse. The built-in guest is the static
`guests/fold.atto` reducer. It has no network, discovery or disk capability.

Use `oaid_client::Proxy::open` and serialize calls per actor, starting at
sequence 1. As in atto-common-source stdlib/core/distributed/delivery.atto,
positive signed 64-bit IDs may skip refused numbers. An operation older
than the saved reply cannot run again and its result is uncertain.
Reuse exactly the same sequence and value after a lost reply. This version
has one durable sequencer per identity. Persist its high-water mark across
restarts. It does not support resetting IDs in a new sender session.
Only the most recent receipt is replayable. An expired deadline stops
new proposals. A proposal already admitted can still commit. Locate is
a routing hint and can lag. Only committed effects earn Processed.
The service limits sessions, queued events, outstanding proposals and
snapshot bytes. OS, DNS and socket timeouts can extend caller wall time.

An operator may freeze a single route or call `rebalance` once per complete
trusted load snapshot. The latter selects a strict peak-load improvement
subject to age, gain, in-flight work and cooldown. Use comparable timestamps
in milliseconds. Refresh the sample after each move. There is no background
metrics collector. Commit of a freeze revokes the previous generation.
Only its designated group may install the exact state, sequence and last
input. A crash or partition between commits pauses that actor. The source
reconstructs its transfer work from the durable prefix. There is no timeout
that independently grants ownership. Wait for the new generation before
requesting another move.

Run `cargo test --test keyed -- --nocapture` for three groups, 15 voters,
an offline target, cold source restart, round trip through both other groups,
denial checks, duplicate recovery and registration limits. The live workflow
repeats it inside OCI and in a mixed environment. The 64-request latency
sample includes local Raft persistence and checkpointing. It is a diagnostic
for this CI host and does not estimate geographic latency.
