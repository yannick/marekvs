---
title: Testing
description: The tiered test strategy — merge-law property tests, storage integration against real ondaDB, and an implemented Jepsen-style chaos harness — plus the bugs it caught.
---

marekvs earns its guarantees with tests, ordered by cost, each tier gating the
next. The cluster tiers exist mainly to attack the
[riskiest assumptions](../architecture/) behind the AP design. This page covers
the tiers, the Jepsen-style chaos suite and the six production bugs it caught.

## Merge-law property tests

The convergence claim rests on the merge functions being **commutative,
associative, and idempotent** for every record type. The pure merge core
(`marekvs-core`, no I/O) is property-tested with proptest in
`crates/marekvs-core/tests/merge_laws.rs`.

- **Generators**: arbitrary interleavings of ops (SET/DEL/EXPIRE, SADD/SREM,
  HSET/HDEL, ZADD/ZREM, XADD/XDEL) from *k* simulated nodes with skewed HLCs.
- **Properties**: `merge(a,b) == merge(b,a)`; `merge(merge(a,b),c) ==
  merge(a,merge(b,c))`; `merge(a,a) == a`; applying any permutation of the same
  op multiset to any replica yields identical final state.
- **Targeted cases**: dot-covered add vs concurrent fresh add (ORSWOT-lite bias),
  whole-collection tombstone vs concurrent element add, expiry as implicit
  tombstone vs stale pre-expiry write, HLC clamp on a drifted remote.

Also property-tested: envelope and internal-key codecs round-trip, and the
score-index key order matches f64 order (including ±0, subnormals, infinities).

## Storage integration (against real ondaDB)

These run against a real ondaDB instance, not a mock.

- **Commit-hook contract** — hooks fire exactly once per committed batch, with the full op list and
  unique commit sequence numbers. Concurrent callbacks can arrive out of
  commit order, and metadata writes create sequence gaps; neither ordering nor
  gap-free delivery is assumed. This test is the canary for ondaDB upgrades.
- Shard-thread RMW atomicity (INCR storms on one key); TTL sweeper vs lazy expiry
  vs compaction GC; prefix-scan boundary discipline (the iterator stops at prefix
  end); crash-restart WAL replay with `SyncMode::Interval` (bounded loss window,
  no corruption — `kill -9` loops).
- **RESP conformance** — the redis-py / ioredis protocol subsets plus a
  golden-file suite for RESP2/RESP3 framing (HELLO switching, map/set/push
  frames, downgrades).

## Fuzzing

Two places consume bytes from outside the process: the RESP request parser
(`marekvs-resp`, every client connection) and the peer-frame decoder
(`marekvs-proto`, every mesh connection: `[len u32 LE][postcard PeerMsg]`
frames, at most 8 MiB, with `Fragment` reassembly for larger messages). The
`fuzz/` crate holds cargo-fuzz (libFuzzer) targets for both. It is excluded
from the workspace because it needs nightly.

| Target | Input | Checks |
|---|---|---|
| `resp_parse` | a byte stream, parsed in one read, with default or small limits, authenticated or not | no panic; every command is non-empty and within the limits; the commands, written again as multibulk, parse back to the same commands |
| `resp_parse_incremental` | the same stream cut into arbitrary reads (up to 31 cut points), and byte by byte | the same commands, the same error and the same leftover bytes as the one-read parse |
| `peer_frame_decode` | a byte stream through `FrameDecoder`, the mesh reader's decoder | no panic; any cut into reads gives the same messages and outcome; no `Fragment` escapes reassembly; every decoded message re-encodes to a frame that decodes to itself |
| `peer_frame_roundtrip` | an arbitrary `PeerMsg` (the wire types derive `Arbitrary` under the `arbitrary` feature) | `decode(encode(m)) == m` as one frame, and as fragments of a random size delivered in reads of a random size; a fragment nested in fragments is refused |

The stream targets read a two-byte header (flags, cut count) and the cut
offsets in front of the stream. The flags pick small parser limits so
the limit checks are reachable with inputs of a few KiB. Seeds live in
`fuzz/seeds/<target>/`: client traffic captured from redis-cli and
redis-benchmark (`fuzz/captures/`), hand-written RESP edge cases, and
frames built with the real encoder for every message family the mesh
sends (handshake, replication, fetch, anti-entropy, bootstrap and seed
sync, budgets, and a fragmented batch). `just fuzz-seeds` regenerates
them.

```bash
just fuzz resp_parse            # until Ctrl-C
just fuzz peer_frame_decode 600 # ten minutes
just fuzz-all 60                # every target, 60 s each
```

Runs pass `-timeout=5 -max_len=16384`. New corpus entries go to
`fuzz/corpus/<target>/` and crashes to `fuzz/artifacts/<target>/`; both
are gitignored.

CI runs the `fuzz` job in `.github/workflows/ci.yml` on every pull request
and on pushes to `main`, through `docker.yml`. It installs nightly, restores
`cargo-fuzz` (0.13.2) and the build from the Actions cache, and runs each
target for 60 s. The corpus is saved back to the cache so coverage grows
from run to run. Crash artifacts are uploaded when the job fails.

Ten-minute runs of each target found no crash, panic or OOM. Reading the
two decode paths while writing the targets found two quadratic slowdowns.
The fuzzer cannot see these: its inputs of a few KiB are too small. Both
are fixed, each with a regression test that counts the bytes moved:

- **The mesh reader drained its buffer after every frame.** One 64 KiB
  read holding thousands of small frames (acks, pings) moved the rest of
  the buffer once per frame. `FrameDecoder` now keeps a read offset and
  compacts only when the consumed bytes are at least half the buffer, so
  the bytes moved never exceed the bytes received.
- **The RESP parser compacted at a fixed 8 KiB threshold.** Each time,
  it moved the whole unparsed remainder, which is quadratic in the size
  of one large feed (a REPLICAOF stream's leftover, a client writing
  megabytes at once). A 6.6 MB pipelined feed moved 2.6 GB. Compaction
  now also waits until consumed bytes are at least half the buffer.

## PostgreSQL replication

`tests/postgres.sh` runs marekvs against a real PostgreSQL 17, 18 or 19 in four
independent suites (`just test-postgres`, with `PG_BIN` set):

- **core** — the initial copy, column lists, row filters, key changes, unchanged
  TOAST values, partitioned tables, `TRUNCATE`, rejected setups, and read-only
  keys on every node and write path.
- **flush** — the three `on_flush` modes, also during a copy and across a
  restart, `PG.DROP` and `PG.RESYNC`.
- **chaos** — the streaming node killed in mid-stream, with nodes whose clocks
  run up to four seconds apart; a lost slot; a PostgreSQL restart.
- **failover** — PostgreSQL's primary replaced by its standby, without a new copy.

The `pgoutput` decoder is property-tested in `crates/marekvs-pg`.

## Idle maintenance regressions

The PR CI workflow runs the workspace tests and the range-deletion tests in the
exact ondaDB revision recorded in `Cargo.lock`. Image and patch-release builds
wait for that same test gate before publishing.

The expiry tests use controlled clocks and work counters: after a complete
TTL-free discovery, advancing 60 seconds must open no further expiry iterators.
They also exercise shard ownership, writes behind a discovery cursor, replicated
TTL arrivals, future deadlines, PERSIST, busy command queues and restart. A scan
error must leave the partition scheduled for another attempt.

Cold-cleanup tests check that an empty partition adds no range tombstone and
that new data invalidates older cleanup evidence. Delayed anti-entropy responses
must not authorize deletion of a newer generation. ondaDB tests independently
check cached fragment reuse, snapshot lifetime, bounds, overlapping sources,
forward/reverse traversal and MVCC visibility after range deletion/reinsertion.

`INFO keyspace` tests distinguish live key-level deadlines from per-member TTLs
and exclude deleted collection residue. `expires=0` does not imply that no
collection member has a deadline, and INFO is never the scheduler's proof that
expiry work can stop.

CPU thresholds belong to an isolated performance run, not timing-sensitive CI
assertions. The reproducible harness in `tests/idle_maintenance/` measures
release-mode process CPU and disposable three-node Docker workloads. It records
warm-up separately, samples an idle 60-second window, and checks TTL and restart
behavior without accessing deployment volumes. Initial discovery and the first
fragment build still cost work; the regression contract removes repeated work
on unchanged data.

## Membership churn & chaos (Jepsen-style)

```success Implemented
The chaos suite is a real bash harness under `tests/chaos/` (`just chaos-docker`
/ `just chaos-apple`). It ports the Jepsen acceptance algorithms directly
(`checker.clj` counter :828, set :324) rather than driving Clojure Jepsen. Since
v1.1's PN counters made counters exact, the harness now *asserts* increments
rather than merely documenting lost ones.
```

**History model.** Every op is recorded as acked / failed / indeterminate, with
single-writer logs per workload. Counter reads are windowed Jepsen-style:
`lower` (acked at read invoke) `<= value <= upper` (acked + indeterminate at
completion), checked mid-run and on the final converged read of every node. The
set checker classifies acked-but-absent = LOST, never-attempted-but-present =
PHANTOM, multiplicity > 1 = DUPLICATE (all fail); indeterminate adds that landed
are "recovered" (legal).

**Nemeses.**

- SIGKILL crash + revive (data preserved); SIGSTOP freeze/thaw (Jepsen
  hammer-time); graceful SIGTERM churn (the k8s rollout path).
- **True network partitions** on the docker backend — every node joins a *mesh*
  net (gossip/replication, advertised) and an *edge* net (client ports); a
  partition disconnects only the mesh, so clients keep writing to **both** sides
  of the split. This is a genuine split-brain, not a single-node isolation.
- wipe-replace (data destroyed → fresh bootstrap via anti-entropy); membership
  churn (a node joins mid-load, takes ownership, then leaves).

**Invariants after every scenario.** Jepsen counter/set acceptance on every node,
total convergence, and `marekvs_cluster_underreplicated_partitions` back to 0 —
the operator's scale-safety signal must recover from every fault.

Scenarios live in `tests/chaos/chaos_test.sh`: `crash_restart`,
`partition_divergence`, `partition_no_resurrect` (SREM/DEL on the majority side
while an island holds the record — resurrection is the classic AP bug),
`freeze_thaw`, `rolling_churn`, `wipe_replace`, `membership_churn`, and a **bank
test** (atomic same-hash-tag Lua transfers; the total must be conserved on every
node's final read through graceful churn).

### Bugs the suite found

Six real bugs, each tied to a specific design mechanism. These are the war
stories from the harness's first days of existence.

1. **ondaDB read-your-own-writes violation** (fixed in ondaDB `de50da9`).
   `visible_seq` advances gap-free, so during a concurrent commit a thread's own
   completed commit could sit above the watermark — a `get()` right after `put()`
   on the same thread returned the previous value. INCR built on the stale state
   and the PN merge silently swallowed the increment (~2–6 % of acked increments
   lost under load, no faults needed). Fix: a per-thread commit floor;
   ReadCommitted reads use `max(visible_seq, own_floor)`.
2. **Replication-ring seq reset on restart.** Consumers persist "applied up to S
   per origin" and resume with `ResumeFrom{S}`; a restarted origin re-numbered
   from 1, every stale cursor looked caught-up, and the pump shipped nothing
   until seqs passed S — every write the node accepted after restart stranded
   locally. Fix: a persisted high-water mark plus a restart jump.
3. **Owners-only anti-entropy blind spot.** SIGKILL destroys the in-memory ring's
   unshipped entries; the record survives in ondaDB on the origin, but Merkle AE
   ran only among owners — who agreed with each other — so the strand was
   permanent and `underreplicated_partitions` read 0 throughout. Fix: non-owned
   data-bearing pids join the Merkle exchange every few rounds, push-only
   (`no_backfill`) so a non-owner never accumulates partition data.
4. **Fixed-sleep drain race.** SIGTERM slept 3 s and exited regardless of the ring
   backlog; a write acked in the last moment left with the process. Fix: drain
   until all peer cursors reach the ring head (bounded).
5. **Ring misattribution under clock skew** (found by the debug-image clock-bump
   scenario). The commit hook attributed each ring entry to the record
   *envelope's* origin. A merged CRDT record (PN counter, HLL) keeps the version
   winner's origin — so once a node held a future-stamped counter from a
   clock-bumped peer, every subsequent *local* increment it committed was
   attributed to that peer, and the pump's `origin == self` home-push rule
   dropped them all. Replication stalled for the full skew (~100 s), losing
   hundreds of acked increments cluster-wide. Fix: attribute ring entries by the
   *commit context* (`store::set_apply_origin`), not the envelope.
6. **Version-only AE digest miss** (same scenario). The Merkle bucket digest and
   diff keyed on `(ikey, hlc)`. Two replicas can hold the *same* counter version
   (envelope version = symmetric max) with *different* slot sets, so the digests
   matched and anti-entropy — the backstop that should have caught bug 5 — never
   fired. Fix: content-aware digests and diffs (add a value hash);
   equal-version-different-content records now repair in both directions.

## Just recipes

| Recipe | What it runs |
|---|---|
| `just test` | the Rust unit + property + storage-integration suites |
| `just chaos-docker` | the full chaos suite on the Docker backend (true partitions) |
| `just chaos-apple` | the chaos suite on Apple containers (per-VM clocks) |
| `just chaos-debug` | grudge partitions + netem packet faults: delay, loss/corruption, reorder, duplicate (Docker, privileged — see below) |
| `just chaos-clock` | clock bump/strobe scenarios (Apple, privileged — see below) |
| `just grudge-test` | pure self-tests of the grudge topology builders and the clock-fault draws (no cluster) |
| `just fuzz <target> [secs]` | one cargo-fuzz target (nightly); `just fuzz-all 60` runs each for 60 s |
| `just fuzz-seeds` | regenerate the seed corpora under `fuzz/seeds/` |
| `just ci` | the gating suite; the privileged debug suites are **not** included |

## Debug-image faults (opt-in)

Three fault classes need tooling *inside* the node container — `iptables`, `tc`,
a settable clock — that the `FROM scratch` production image deliberately lacks. A
separate `Dockerfile.debug` (the *same* binary over alpine + iproute2/iptables/
coreutils) carries them, gated behind `CHAOS_DEBUG=1` with least-privilege caps
(`NET_ADMIN`, plus `SYS_TIME` on Apple). The production image is never touched and
never runs privileged.

```success Implemented and runnable today
The debug binary is built from a second final stage over the *same* build stage,
so the marekvs binary is byte-identical to production. These run now:

- **Grudge partitions** — `just chaos-debug` (Docker). Jepsen's grudge
  topologies applied as symmetric iptables DROP rules on the mesh subnet —
  arbitrary split-brain shapes while every side accepts writes. The builders
  in `tests/chaos/grudge.py` are exact for any N ≥ 3:
  - `bridge` — Jepsen's bisect (smaller half first); the first node of the
    second half is the bridge and sees all N nodes, every other node sees
    its own half plus the bridge, and the two halves are cut from each other.
  - `majority_ring` — every node sees a majority (N/2 + 1, itself included)
    and no two nodes see the same set. Each node needs d = N/2 neighbours
    (rounded down): for even d the view is the window of d/2 nodes on each
    side of the ring; for odd d and even N, the window plus the antipodal
    node; for odd d and odd N no symmetric graph gives every node exactly a
    majority (Jepsen's note on seven nodes), so one node sees one more. Jepsen
    builds the exact ring only up to five nodes and a randomized graph
    above; this one is exact and minimal at every size.

  Grudge scenarios run at max(N, 5) nodes (`N=7 just chaos-debug`).
  `CHAOS_GRUDGE_SEED` shuffles which node plays which role, and the per-node
  views are printed in the run log. After applying a grudge, `grudge_verify`
  checks each node's DROP-rule count and probes one cut peer (must not
  answer) and one visible peer (must answer), so a partition that did not
  take fails the run instead of making it vacuous. `just grudge-test`
  checks the topology properties for every N from 3 to 64, shuffled and
  unshuffled.
- **Packet faults** — `tc` netem on the mesh nic, in the same suite:
  - `slow_peer` delays one node by 800 ms ± 200 ms, long enough to overrun
    the replication ring, so the push path hits a gap and Merkle
    anti-entropy repairs it.
  - `lossy_writes` applies 25 % loss on one node and 5 % corruption on
    another under load.
  - `reorder_mesh` puts Jepsen's reorder behaviour on every node: a
    50 ms ± 10 ms delay, and 20 % of packets (75 % correlation) skip the
    queue and overtake the others.
  - `duplicate_mesh` sends 20 % of packets twice (75 % correlation) on every
    node.

  Each of these runs for 20 s under counter, set and register load. TCP
  hides reordering and duplication from replication but pays in
  retransmits; gossip is UDP and receives both as they are. `net_verify`
  checks that the qdisc is installed on every node. After the faults clear,
  the counter and set checkers must pass, register and counter must
  converge on every node, and `underreplicated_partitions` must return to 0.

  If the Docker VM's disk is nearly full, set `CHAOS_DATA_TMPFS=256m` to
  put every node's `/data` on its own tmpfs. On a full disk each node's
  disk guard refuses writes with `MISCONF`, and every checker then fails.
- **Clock faults** — `just chaos-clock` (Apple). Per-VM clocks make Apple the
  only place single-node skew is meaningful (a static-musl binary defeats
  libfaketime, and Docker shares the host VM's `CLOCK_REALTIME`). Offsets
  follow Jepsen's `nemesis/time.clj` generators, drawn by
  `tests/chaos/clockdist.py`:
  - `clock_bump_skew` — four rounds. Each round bumps a random non-empty
    node subset, and every node gets its own offset of ±1.5^(6+U[0,25))
    ms: 11 ms to 288 s, log-uniform, random sign. All clocks are reset
    between rounds.
  - `clock_strobe` — a random subset of nodes. Each node's clock flips
    between true time and true time + delta: delta 2^(2+U[0,16)) ms (4 ms
    to 262 s), every period 2^U[0,10) ms (1 ms to 1 s), for U[0,30) s. The
    flip loop runs inside the node and steers from `/proc/uptime`, so the
    flips do not drift. A period shorter than one loop iteration (a few ms)
    runs as fast as the loop allows; the log reports the steps taken.

  `CHAOS_SEED` fixes the draws and is printed in the log. Bumps are set and
  measured with millisecond resolution. `assert_skewed` reads each bumped
  node's clock between two host readings. A bump that is large enough to
  resolve must show up within the probe's uncertainty plus 250 ms, or the
  run fails. Each scenario's first bump is redrawn until it is at least
  2 s, and `assert_clock_verified` fails a scenario in which no bump was
  measured, so a run whose skew was a silent no-op cannot pass. **Bugs 5 and
  6 above were caught here.**
```

```note Docker cannot skew a single clock, by construction
Every Docker container shares the host VM's wall clock, and time namespaces
virtualize only `CLOCK_MONOTONIC`, not the `CLOCK_REALTIME` the HLC reads. So
clock faults are Apple-only — this is stated, not worked around.
```

## Where to go next

- The guarantees these tests defend: [Consistency & anti-entropy](../consistency/).
- The numbers behind the point ops: [Performance](../performance/).
- The moving parts under test: [Architecture](../architecture/).
