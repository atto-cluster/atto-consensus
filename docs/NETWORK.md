# Five-voter durable counter

Run `cargo test --test network -- --nocapture` for a native test. The live workflow repeats it with one Docker bridge address and one distinct writable database directory per voter. The test generates ephemeral certificates and uses actual TLS sockets. No shared actor database is involved.

Start `atto-quorum ID` in a dedicated local data directory for each of IDs 1 through 5. Each needs the same five newline-separated socket addresses in peers in voter order, ca.der, the seven public leaves 1.der through 7.der and only its own PKCS#8 key.der. Each voter leaf needs the DNS SAN voter-ID.test with its numeric ID substituted. Restrict the CA to this group. Voters authenticate both ends, pin peer leaves, and compare each message source to its certified ID. Keep the test CA signing key and client keys off voters.

Pin 6 is read-only telemetry. Each connection reads four big endian u64 words giving the local leader flag, term, applied index and counter. These observations can lag and do not provide linearizable reads. Pin 7 is the sole logical client. It sends canonical v1 increments (schema 1, actor 3, sender 2, epoch = leader term, incarnation = voter ID). Delivery IDs must be stable and unique per increment. Only the committed log can advance the counter. A conflict or overflow closes the connection without acknowledging success. Retry uncertain writes with the same ID and value only. A status poll may locate a new leader, but cannot authorize a write.

This fixed group assumes trusted, crash-fault voters and consistent provisioning. Do not replace or copy an active database. No snapshot transfer or compaction is enabled. The log and reconstructed deduplication table grow with history. Do not use this demo's dedicated counter database for the ownership directory. The harness restarts processes explicitly. Five independent machines remain a separate qualification gate.

## Recovery checks

The live job runs native, all-container and mixed tests. Mixed mode binds native voters 1 and 2 to separate ports on the bridge gateway. Voters 3–5 run in separate network namespaces. After testing leader loss and full restart it disconnects two running container followers, delivers another increment through the remaining majority, reconnects both and requires convergence at 81.

The guest job uses a host adapter to compile and run a native Atto producer and pass the recovered state to a Cranelift guest. The Kani job checks the counter transition and acknowledgement condition for arbitrary 64-bit inputs. It assumes the correct durable history, delivery lookup and term, and does not model election or storage internals.
