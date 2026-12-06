---
title: Disk reclaim after a rebalance
description: How a node gives back the disk of partitions it no longer owns, the reclaim worker and its modes, DEBUG RECLAIM, and a runbook for a disk that stays full after a scale event.
status: implemented
---

When a partition moves to other nodes, the node that gave it up keeps its copy
for a while: it is the last-copy safety net for stranded-record anti-entropy.
Once the [cold-purge conditions](../consistency/) hold, the node drops the
partition with **one range delete** over `[pid, pid+1)`. That masks every
record at once, but it frees no disk by itself. The **reclaim worker** turns
the masked bytes back into free space.

## What frees the space

Two tools, used in this order:

1. **Excise** unlinks an SSTable whose every key a *durable* range tombstone
   deletes, by catalog edit, without reading it. It needs no temporary space,
   so it is the one step that is safe on a full disk. It needs the tombstone in
   an SSTable, not the memtable, so the worker **flushes first**. It only frees
   tables wholly inside purged partitions: a long run of adjacent purged
   partitions, or partitions larger than a table (16 MiB). One scattered small
   partition shares its tables with live neighbours and excise cannot touch it.
2. **`compact_range`** rewrites the tables in a key range level by level down
   to the bottom, dropping the masked records. It frees partially covered
   tables too, but it is expensive: it pushes all of L0 and most of L1 along
   with the range, and it needs temporary space for each job's output before
   the inputs are deleted. The worker runs it over **partition-aligned chunks**
   of about `MAREKVS_RECLAIM_CHUNK_BYTES` of bottom-level data, only over the
   chunks a range tombstone touches.

   Chunking bounds every call but the first after a **scattered** purge. The
   flush that makes the tombstones durable writes one table whose fragments
   span from the lowest to the highest purged partition, and ondaDB's push of
   a table takes every next-level table overlapping its whole span. So the
   first chunk's call rewrites nearly the whole store below that table
   (measured: the full 2 GiB of a 2 GiB store, in 3 chunks of 1 GiB); the
   chunks after it rewrite only themselves. The free-space check accounts for
   this, so on a node that is more than about half full compaction after a
   scattered purge is deferred rather than started.

Before this worker existed, the purge called excise straight after the range
delete. The tombstone was still in the memtable, so the call always returned
zero and the space came back only when unrelated compactions got to it, which
on an idle node is never.

Releases before this one also never purged at all in a running cluster. The
cleanup proofs are a feature-gated exchange, and only the accepting side of a
mesh connection learned the other node's feature bits, so a proof request was
never sent or never answered. The accepting side now answers with its own
Hello. A local three-node scale-out (`tests/reclaim_cluster.sh`) purged every
partition the old nodes gave up and returned a third of their `data` bytes.

## Behaviour changes on upgrade

The mesh fix that makes cleanup proofs work does more than that: every
feature-gated behaviour that depends on knowing a peer's feature bits now
works from both ends of a connection, where before only the higher node id
of each pair knew the other's bits. Once every node runs this release:

- **Cold purge runs for the first time.** Nodes drop partitions they gave up
  (15 minutes after losing them, by default), and the reclaim worker then
  flushes and excises. Expect disk use on nodes that went through a scale
  event to fall, and `marekvs_cold_purged_partitions_total` to move.
- **HINCRBY switches to counter-valued fields on every node.** The switch
  needs every peer to announce the feature; before, only the highest-id node
  saw that, so it alone used per-node PN counters and the rest kept LWW
  (concurrent increments on different nodes could lose updates). Now all
  nodes use PN counters, and concurrent increments from different nodes all
  survive. Existing LWW values keep working: an increment on one starts a
  counter from it.
- **Seed donors include higher-id co-owners.** A seeding node picks donors
  among co-owners that announced seed sync; it used to see that only for
  lower-id nodes. Seed verification now spreads over all capable co-owners.

During a rolling upgrade a node only uses these once every peer it depends
on announces the feature, as before. A node whose peer is downgraded to a
build that does not answer Hello forgets that peer's feature bits when the
connection drops.

## Modes

`MAREKVS_RECLAIM_MODE`:

| Mode | After a purge sweep | Operator commands |
|---|---|---|
| `off` | nothing (the bytes wait for ordinary compaction) | run |
| `excise` (default) | one flush + one excise per sweep | run |
| `compact` | flush + excise, then chunked `compact_range` when the estimated dead bytes reach `MAREKVS_RECLAIM_MIN_DEAD_PCT` of the `data` family, or the disk is above `MAREKVS_RECLAIM_PRESSURE_PCT` | run |

A purge sweep sends one request however many partitions it purged, and
requests that arrive while a cycle runs collapse into one. The worker is a
single thread, so at most one manual flush, excise or compaction runs at a
time.

Every compaction chunk passes three gates first, except under `ALL FORCE`:

- **Backup.** While a backup holds ondaDB's deletion pause, a chunk's retired
  inputs would stay on disk next to its output. The worker skips compaction
  for the cycle (`marekvs_reclaim_deferred_backup_total`); flush and excise
  still run.
- **Free space.** The worker estimates the chunk's largest single job from the
  catalog (all of L0 plus overlapping L1, then the in-chunk tables of each
  deeper level and what was pushed into them) and does not start the chunk
  unless `available - estimate >= MAREKVS_RECLAIM_MIN_FREE_MB`
  (`marekvs_reclaim_deferred_space_total`). Running out of space during a
  compaction is survivable; a concurrent flush running out of space
  fail-stops the database.
- **Compaction debt.** It waits while the `data` family's compaction debt is
  above `MAREKVS_RECLAIM_DEBT_PAUSE_BYTES`, so background compaction gets the
  family between chunks and the worker never drives the node into the
  compaction-debt write stop. After `MAREKVS_RECLAIM_DEBT_MAX_WAIT_SECS` it
  gives up the cycle.

Each `compact_range` call holds the `data` family's whole-keyspace range lock:
background compaction of `data` waits for it, writes and flushes do not.

## Triggers

- **Purge.** The cold-purge sweep (every 60 s) and seed verification send one
  request per sweep that purged something.
- **Disk pressure.** The disk guard samples usage every 2 s. When used percent
  crosses `MAREKVS_RECLAIM_PRESSURE_PCT` upward, it requests a cycle, and again
  every `MAREKVS_RECLAIM_RETRY_SECS` while usage stays above and there is still
  something to reclaim. Pressure waives the dead-bytes threshold.
- **Operator.** `DEBUG RECLAIM`, below.

The set of tables with range tombstones is read from the catalog, so pending
work survives a restart. The purged-partition count used for the threshold
does not; after a restart the next purge or the pressure trigger picks the
work up again.

## `DEBUG RECLAIM`

Node-local, never replicated, and not a write command, so it works while the
node refuses writes with `MISCONF`. Everything but `STATUS` queues work and
returns `+OK` at once.

| Command | Effect |
|---|---|
| `DEBUG RECLAIM STATUS` | Flat name/value list: `mode`, `state` (`idle`, `flushing`, `excising`, `compacting`), `current_chunk`, `chunks_done`/`chunks_planned`, `dirty_tables`, `pending_partitions`, what the last cycle did (`last_kind`, `last_duration_ms`, `last_excised_tables`, `last_chunks_done`, `last_freed_bytes`, `last_compaction_skipped`), `last_error`, and the deferral counters. |
| `DEBUG RECLAIM RUN` | One cycle with the dead-bytes threshold waived. Compacts only in mode `compact`; the gates still apply. |
| `DEBUG RECLAIM RANGE <pid-lo> <pid-hi>` | Chunked `compact_range` over partitions `pid-lo..=pid-hi` (0..4095), dirty or not, in any mode. For reclaiming after mass `DEL` or expiry in a known region. |
| `DEBUG RECLAIM ALL [FORCE]` | Chunked sweep over the whole `data` keyspace, then a full compaction of the small `meta` family, in any mode. `FORCE` waives the backup, free-space and debt gates. |

Partitions, not user keys: user keys hash to partitions, so a user-key range is
not contiguous on disk. The partition of a key is its `CLUSTER KEYSLOT`
divided by 4 (16384 slots over 4096 partitions). There is deliberately no command that
compacts the whole database in one uninterruptible call. `ALL` reaches the same
end state and stops between chunks on shutdown.

`DEBUG` has no separate access control beyond `AUTH`. These subcommands can
start hours of IO on a large node.

## Settings

| Variable | Default | Meaning |
|---|---|---|
| `MAREKVS_RECLAIM_MODE` | `excise` | `off`, `excise` or `compact` (above). Anything else refuses to start. |
| `MAREKVS_RECLAIM_MIN_DEAD_PCT` | `10` | Estimated dead bytes, as a percent of the `data` family, before a purge-triggered cycle compacts. The estimate is `purged partitions x data bytes / partitions with data`. |
| `MAREKVS_RECLAIM_PRESSURE_PCT` | `MAREKVS_DISK_LOW_WATER_PCT` (85) | Disk used percent that triggers a cycle and waives the threshold. `0` disables the trigger. |
| `MAREKVS_RECLAIM_CHUNK_BYTES` | `1073741824` (1 GiB) | Bottom-level bytes per `compact_range` call. Bounds the range-lock hold time, the temporary space, and how long a shutdown waits. |
| `MAREKVS_RECLAIM_MIN_FREE_MB` | `512` | Free space that must remain after the next chunk's estimated temporary space. |
| `MAREKVS_RECLAIM_DEBT_PAUSE_BYTES` | `1073741824` (1 GiB) | Compaction debt above which the worker waits between chunks. Below ondaDB's soft pacing threshold (2 GiB) on purpose. `0` disables the gate. |
| `MAREKVS_RECLAIM_DEBT_MAX_WAIT_SECS` | `600` | Longest the debt gate waits before the cycle gives up on compaction. |
| `MAREKVS_RECLAIM_RETRY_SECS` | `300` | Minimum spacing of pressure-triggered cycles. |

`MAREKVS_BACKGROUND_IO_BPS` governs the worker's compaction IO like any other
background compaction.

## Shutdown

ondaDB's close neither waits for nor interrupts a `compact_range` running on a
caller's thread. Every exit path (SIGTERM, `SHUTDOWN`, dropping the store)
therefore goes through `Store::close`, which stops the worker, waits for the
call in flight within half of `MAREKVS_CLOSE_TIMEOUT_SECS` (the other half is
for `db.close()` itself), and only then closes the database. If the call outlasts the budget, the process exits **without**
closing; the WAL replays at the next start and ondaDB removes the uninstalled
compaction output. Keep `MAREKVS_RECLAIM_CHUNK_BYTES` divided by the device
(or `MAREKVS_BACKGROUND_IO_BPS`) throughput well inside half the close
budget: at the defaults about 10 s at 100 MiB/s against 15 s. The first chunk
after a scattered purge can take much longer (see above); a shutdown during
it exits without closing and replays the WAL.

A shutdown also refuses client writes for its whole duration with
`MISCONF server is shutting down`. That refusal is its own flag: earlier
releases reused the disk guard's write stop, which the guard cleared again
within 2 s on a healthy disk, reopening writes while storage was closing.

## Metrics

| Metric | Type | Meaning |
|---|---|---|
| `marekvs_reclaim_state` | gauge | 0 idle, 1 flushing, 2 excising, 3 compacting |
| `marekvs_reclaim_dirty_tables` | gauge | `data` tables carrying range fragments at the last plan |
| `marekvs_reclaim_pending_partitions` | gauge | Purged partitions not yet covered by a cycle that left no dirty table |
| `marekvs_reclaim_cycles_total` | counter | Cycles and operator sweeps completed |
| `marekvs_reclaim_flushes_total` | counter | Forced memtable flushes |
| `marekvs_reclaim_excised_tables_total` | counter | Tables unlinked by the worker's excise passes (ondaDB's own pre-pass is in `marekvs_db_excised_tables`) |
| `marekvs_reclaim_chunks_total` | counter | `compact_range` calls completed |
| `marekvs_reclaim_chunk_seconds_total` | counter | Time inside `compact_range` (range-lock hold time) |
| `marekvs_reclaim_freed_bytes_total` | counter | Decrease in `data` bytes across cycles (approximate under concurrent writes) |
| `marekvs_reclaim_deferred_space_total` | counter | Chunks not started because the free-space check failed |
| `marekvs_reclaim_deferred_debt_seconds_total` | counter | Time spent waiting on the debt gate |
| `marekvs_reclaim_deferred_backup_total` | counter | Cycles whose compaction was skipped for a running backup |
| `marekvs_reclaim_failures_total` | counter | Flush, excise or compaction calls that returned an error |

Alert on `marekvs_reclaim_failures_total` increasing, and on
`marekvs_reclaim_deferred_space_total` increasing while
`marekvs_disk_write_stopped == 1`: the node cannot dig itself out and needs an
operator or a larger volume.

## Runbook: disk above low water after a scale event

After a scale-out, each existing node holds partitions it no longer owns until
the cold purge drops them (15 minutes by default, plus three clean
anti-entropy proofs per partition), and then until the space is reclaimed.

1. **Is the purge done?** `marekvs_cold_purged_partitions_total` should have
   grown by roughly the number of partitions the node gave up. If it has not,
   the cold-purge conditions are not met yet (the node not Active, a degraded
   owner set, a rejoin in progress, missing proofs); see
   [consistency](../consistency/). `marekvs_cold_purge_stale_proofs_total`
   climbing while nothing is purged means proofs are not arriving: check that
   every node runs a release with the mesh Hello fix. Reclaim
   cannot free what has not been purged.
2. **Did excise run?** `DEBUG RECLAIM STATUS`: `cycles_total` > 0 and
   `last_kind` `cycle:purge`. `marekvs_db_excised_bytes` shows what excise
   freed. On stores where partitions are small relative to a 16 MiB table
   (below about 64 GiB per node) and the purged partitions are scattered,
   expect little: the dead bytes sit in tables shared with live partitions.
   `dirty_tables` > 0 means range tombstones are still waiting for a
   compaction.
3. **Is there room to compact?** A chunk needs its estimated temporary space
   plus `MAREKVS_RECLAIM_MIN_FREE_MB` free. If the node is already
   write-stopped (`marekvs_disk_write_stopped == 1`), less than
   `MAREKVS_DISK_MIN_AVAIL_MB` is free and compaction will be deferred
   (`marekvs_reclaim_deferred_space_total`). Grow the volume first; do not use
   `FORCE` on a nearly full disk, since a flush that runs out of space
   fail-stops the database.
4. **Compact.** With room: `DEBUG RECLAIM RUN` in mode `compact`, or
   `DEBUG RECLAIM ALL` in any mode. Watch `state`, `chunks_done` /
   `chunks_planned` and `marekvs_disk_avail_bytes`. A backup in progress
   defers compaction; abort it or wait.
5. **To make it automatic**, set `MAREKVS_RECLAIM_MODE=compact` on the nodes,
   so a purge batch above `MAREKVS_RECLAIM_MIN_DEAD_PCT`, or disk usage above
   `MAREKVS_RECLAIM_PRESSURE_PCT`, compacts by itself.

## Measured

Local benchmark (`crates/marekvs-engine/tests/reclaim_bench.rs`, one node,
Apple silicon laptop SSD, 2 GiB `data` family of 400 B incompressible
records in 16 MiB bottom tables, all at the bottom level; purged partitions
scattered; 2000 puts/s of background load):

| Purged | Mode | Dead bytes freed | Cycle time | Bytes written per byte freed | Peak extra disk (estimator) | put p99 / p999 during vs before |
|---|---|---|---|---|---|---|
| 2% (43 MiB) | `off`, `excise` | 0 | <0.2 s | – | – | unchanged |
| 2% | `compact`, threshold waived (`RUN`) | 96% | 26 s | 78 | 2109 MiB (2145) | 6.5 / 10.6 ms vs 5.3 / 9.6 ms |
| 10% (214 MiB) | `off`, `excise` | 0 | <0.2 s | – | – | unchanged |
| 10% | `compact` | not run: the estimate came to 9.99%, under the 10% threshold | | | | |
| 10% | `compact`, threshold waived | 99% | 24 s | 13.9 | 1937 MiB (2145) | 6.1 / 10.9 ms vs 5.7 / 10.2 ms |
| 25% (536 MiB) | `off`, `excise` | 0 | <0.2 s | – | – | unchanged |
| 25% | `compact` | 99% | 26 s | 4.6 | 1609 MiB (2145) | 8.2 / 24.5 ms vs 4.8 / 9.1 ms |

`DEBUG RECLAIM RANGE p p` on one 0.5 MiB partition rewrote its 16 MiB
bottom table (32x) in 0.3 s.

What this says:

- On a store this size, **excise frees nothing after a scattered purge**:
  every purged partition (0.5 MiB) shares its 16 MiB tables with live ones.
  It frees whole tables only after adjacent runs or on stores above about
  64 GiB, where a partition outgrows a table. The default stays `excise`
  because it costs one flush per sweep and is never worse than `off`.
- `compact` returns all of it, at a write cost that falls with the purged
  fraction: 4.6x at 25%, 13.9x at 10%, 78x at 2%. The plan's bar for making
  `compact` the default was at most 10x at 10%; it is not met, so `compact`
  stays opt-in.
- The cost is dominated by the first chunk rewriting everything below the
  scattered fragment table (above), which is why the extra disk during a
  cycle approaches the store size. The estimator's prediction (in brackets)
  was never below what was observed.
- Not measured here: 20 GiB and 100 GiB stores (the host disk is too full),
  and client latency through the RESP path rather than direct shard puts.
