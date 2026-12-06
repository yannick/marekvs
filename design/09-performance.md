# 09 — Performance

"Performance is key." This document sets targets, names the hot paths, and
lists the levers — with the measurement plan that keeps us honest.

## Targets (single node, 16-byte keys / 100-byte values, local NVMe)

| Metric | Target | Rationale |
|---|---|---|
| GET (hot, cached) p50 / p99 | ≤ 100 µs / ≤ 1 ms | memtable/block-cache hit + one shard hop |
| SET p50 / p99 | ≤ 150 µs / ≤ 2 ms | ondaDB put is ~µs; budget is queueing + RESP |
| Throughput, pipelined GET/SET mix | ≥ 500 k ops/s/node | ondaDB raw does 2.7–3.6 M ops/s single-process (its `docs/performance.md`); server stack overhead budget ≈ 5–7× |
| Replication propagation (push) | ≤ 5 ms intra-cluster p99 | 2 ms linger + RTT |
| Remote first-read (fetch + subscribe) | ≤ 2 ms p99 | one ctl RTT + local commit |
| Bootstrap streaming | ≥ 64 MiB/s/stream sustained | matches cap in defaults table |

Verified per release by the benchmark plan below; regressions >10 % fail CI.

## Hot paths & how they stay fast

### RESP → storage → RESP

- The parser copies each argument into an owned `Vec<u8>` (one allocation per
  argument) and the handler clones the key it moves into the shard job.
  Slices into the read buffer remain a possible improvement; they are not
  what the code does.
- Shard routing by `pid % S` → **no locks on the data path**; per-key
  operations are serialized by the shard thread, giving free atomic RMW.
- Shard queues are bounded MPSC (crossbeam); a full queue applies backpressure
  to the connection task (stop reading — TCP does the rest).
- Point reads (plan 06): every shard thread owns one scratch buffer
  (`ShardCtx::scratch`) and reads records into it with ondaDB's
  `DB::get_into` (`store::with_raw`). The 19-byte envelope is decoded in
  place. Commands that need only the envelope — EXISTS, TYPE, TTL/PTTL/
  EXPIRETIME, SETNX/MSETNX, SET NX/XX/KEEPTTL, STRLEN, and the
  `check_type`/`key_type` gate in front of every collection command — make
  no allocation for the value. Commands that return a value copy the
  payload out of the scratch buffer into one exact-size allocation (GETRANGE
  copies only the slice). MGET keeps `multi_get` and strips the envelope in
  place. The buffer is released after a read
  that grew it past 256 KiB (`SCRATCH_RETAIN_BYTES`), so a shard pins at
  most that much.
- Replies: the shard job returns a `Reply` (a bulk reply owns its `Vec`);
  the connection serializes it into a per-connection reply buffer and
  writes the buffer once per burst of pipelined commands. The buffer keeps
  its capacity between flushes up to 16 KiB (`REPLY_RETAIN_BYTES`) instead
  of regrowing from empty for every flush.
- After parsing, a GET hit on a flushed, cached 100-byte value makes 7 heap
  allocations (11 before plan 06; `crates/marekvs-engine/tests/read_allocs.rs`
  asserts the counts). They include the upper- and lower-cased command
  name strings, the key clone, the internal key, the boxed shard job, its
  oneshot, and the returned value. A memtable hit adds ondaDB's owned probe key; a flushed
  value over 512 bytes lives in the vlog, where ondaDB allocates the frame
  it reads. The parser adds one allocation per argument plus the argument
  list. Inside the shard the read helpers got 5 to 16 % faster on cached
  small values (macOS, system allocator); end to end, the shard round trip
  dominates a pipeline-1 GET.
- Writing a GET reply straight into the connection's buffer on the shard
  thread (moving the buffer into the job) would remove the last value
  allocation. Not built: one allocation of seven does not move a
  pipeline-1 GET, whose cost is the shard hop, and the buffer hand-off
  across threads is a new way to lose pipelined replies.
- Zero-copy value pass-through (ondaDB pinned-block borrows carried into
  `writev`) is **blocked**: ondaDB 0.23 has no pinned-slice read, only the
  caller-buffer `get_into` used above. Revisit if ondaDB grows one.

### Replication

- Commit hook does **one ring append** (per-shard producer segment, no CAS
  contention); sender tasks batch (256 ops / 1 MiB, pumped on notify or a
  50 ms tick) and write postcard frames with the envelope+payload bytes
  **verbatim** — zero re-serialization.
- Apply path groups a `ReplBatch` into one ondaDB `Txn` per shard —
  group-commit WAL amortizes fsync.
- Merkle roots are cached per partition and rescanned only when the commit
  hook dirtied the pid (or on a 10-min TTL — ondaDB's TTL purge bypasses
  the hook); quiescent partitions cost no scan per round, and
  `MAREKVS_AE_PARTITIONS_PER_ROUND` caps probes per round if set. Scans run
  on shard threads at AE pace, dirty-marked down to the buckets that
  actually changed. AE/bootstrap frames ride a dedicated incoming lane so
  digest scans never head-of-line-block read-through fetches.

### ondaDB tuning (per CF config)

| Knob | Value | Why |
|---|---|---|
| `sync_mode` | `Interval` 128 ms | fsync-per-commit (`Full`) costs ~10× on writes; AP + N replicas make a ≤128 ms single-node window acceptable (data survives on peers). `None` is too loose for a database server. |
| `compression` | lz4 (`MAREKVS_COMPRESSION`) | `data` family codec layout, opt-in per level, applied to existing directories at open (ondaDB 0.23.1); `meta` is always lz4. Measured below: zstd at L2+ saves 13-23% over lz4 |
| `klog_value_threshold` | 512 B (default) | WiscKey keeps big values out of compaction |
| `enable_bloom_filter` | on, fpr 0.01 | point-read heavy workload |
| `block_cache_size` | ~50 % of container memory | main read accelerator; env-tunable |
| `write_buffer_size` | 128 MiB | fewer, larger L0 files under write bursts |
| `unified_memtable` | off | only two CFs (`data`, `meta`) — not needed |
| feature `unsafe-fastpath` | **benchmark, then decide** | mmap reads + arena memtable ≈ C-class perf; lifts the crate's `deny(unsafe_code)` (0.8.0 relaxed this from `forbid`, which made the default build fail to compile on Linux). Ship default-safe, offer a `-fast` image variant if the delta is ≥ 20 %. |

### ondaDB 0.9.0 adoption

Every 0.9.0 format feature sits behind a **one-way** manifest capability bit
that defaults off, so a database enabling nothing is byte-identical to 0.8.2.
Adopted so far:

| Capability | Why | Rollback boundary |
|---|---|---|
| `CAP_RANGE_DELETES` | the cold-partition purge drops `[pid, pid+1)` in one record instead of a scan plus a tombstone per key, and range deletes are structurally invisible to commit hooks so the local-only guarantee stops depending on a `suppress_commit_hook()` guard | once taken, the data directory can no longer be opened by ondaDB < 0.9.0 |
| `CAP_PERIODIC_AGE` | a size trigger never fires on a family that has stopped being written, so gc_grace tombstones and head-tombstone-shadowed collection elements accumulate indefinitely on an idle node. Needs a durable `SstMeta::last_compaction_time` to measure age against | same |

**Prefix-delta data blocks: measured, and left off.** `MAREKVS_PREFIX_DELTA_KEYS`
exists and works, but the default stays `0` and `CAP_PREFIX_DELTA` stays
unclaimed unless it is switched on.

The hypothesis was that marekvs would beat ondaDB's own 12.8%, because its keys
are far more prefix-redundant than the corpus ondaDB measured: every element
record of a collection repeats `[pid][tag][varint klen][userkey]` and differs
only in its suffix. **That was wrong.** On 100 hashes x 200 fields with
incompressible 32-byte values — a shape chosen to be maximally favourable —
the store went 730,862 -> 696,776 bytes, a saving of **4.66%**
(`tests/prefix_delta.rs`, run it with `--nocapture`).

The reason is that lz4 is already exploiting that redundancy inside each block.
Prefix-delta removes it again *before* compression, so it only collects what lz4
left behind. Under 5% is not worth a per-block CPU cost on every read plus a
one-way capability bit that removes the rollback path to ondaDB < 0.9.0.

Worth re-measuring if `compression` ever moves to `None`, where lz4 is not
doing that work.

**Per-level compression: opt-in knob, measured, stage 2 not justified by
the plan's bar.** `MAREKVS_COMPRESSION` (plan 07) selects the `data` family's
codec layout when the family is created: `lz4` (default, unchanged),
`graduated` (L0 raw, L1 lz4, L2+ zstd: ondaDB's default), `lz4,lz4,zstd`,
`zstd`, `none`, or any per-level list. Since ondaDB 0.23.1 the open also
applies a changed value to an existing directory (`alter_column_family`, see
below).

ondaDB's headline "68% less disk" compares `graduated` against uniform
`None`, with mmap reads. marekvs already runs lz4, so only the zstd-over-lz4
delta is on offer. Measured with `tests/compression_bench.rs`: storage layer,
release build, Apple M-series laptop with 12 cores, 1.25 GiB of logical
key+value bytes per run loaded in 128-record transactions by 4 threads with
real marekvs keys and envelopes. Each run used a fresh directory and reached
L2 (roughly 60% of the bytes). The table shows medians of 3 repetitions with
the arm order rotated; disk sizes were identical to within 0.3% across
repetitions. `miss` is 200k uniform random point reads on 4 threads after a
reopen, so nearly every read misses the block cache. `warm` repeats the same
keys with the cache above the data set. The OS page cache was not dropped,
because that needs root on macOS, so `miss` measures block decode cost and
not device latency.

| Corpus | Arm | Disk vs lz4 | Load MiB/s | CPU s/GiB (load + drain) | Drain s | Miss kops/s | Miss p99 µs | Warm kops/s |
|---|---|---|---|---|---|---|---|---|
| JSON 150-250 B | lz4 | 779 MiB | 32.6 | 33.8 | 4.6 | 490 | 22 | 873 |
| | graduated | **-12.5%** | 32.2 | 33.7 | 5.0 | 398 | 20 | 909 |
| | lz4,lz4,zstd | **-16.5%** | 32.4 | 35.1 | 4.9 | 374 | 32 | 918 |
| | zstd | -26.5% | 30.8 | 51.1 | 15.5 | 358 | 24 | 956 |
| | none | +73% | 34.3 | 25.5 | 2.8 | 575 | 14 | 883 |
| Text 1-4 KiB (vlog) | lz4 | 1090 MiB | 162 | 20.3 | 22.9 | 209 | 25 | 234 |
| | graduated | **-22.3%** | 154 | 20.6 | 25.5 | 188 | 31 | 194 |
| | lz4,lz4,zstd | **-22.9%** | 155 | 22.9 | 25.9 | 173 | 71 | 198 |
| | zstd | -30.8% | 163 | 39.3 | 45.6 | 161 | 38 | 188 |
| | none | +20% | 128 | 13.0 | 12.7 | 242 | 11 | 244 |
| Hash, 200 short fields | lz4 | 585 MiB | 11.8 | 89.9 | 8.2 | 582 | 13 | 1076 |
| | graduated | **-13.9%** | 11.9 | 90.2 | 8.6 | 449 | 20 | 1092 |
| | lz4,lz4,zstd | **-15.4%** | 12.0 | 91.0 | 9.0 | 449 | 17 | 1091 |
| | zstd | -27.6% | 11.4 | 131.3 | 35.2 | 383 | 25 | 1143 |
| | none | +154% | 13.1 | 66.5 | 5.5 | 626 | 12 | 1056 |
| Random 256-1024 B | lz4 | 1285 MiB | 74.5 | 17.7 | 13.6 | 539 | 17 | 755 |
| | graduated | -0.1% | 75.7 | 21.4 | 19.0 | 542 | 18 | 682 |
| | lz4,lz4,zstd | -0.3% | 77.0 | 21.8 | 19.2 | 349 | 134 | 688 |
| | zstd | -0.4% | 84.7 | 35.0 | 34.5 | 330 | 137 | 670 |
| | none | +2.4% | 72.4 | 15.5 | 10.1 | 546 | 16 | 677 |

What the numbers say:

- **The saving is the zstd-over-lz4 delta at L2+, and it is modest.** The two
  graduated layouts save 12.5-16.5% on klog-sized values and hashes, and 22-23%
  on 1-4 KiB vlog values. Uniform zstd saves 26-31%, at 1.5-2x the CPU per GiB
  ingested and 2-4x the drain time. `lz4,lz4,zstd` beats `graduated` on every
  corpus: it saves slightly more disk because L0 stays lz4, at the same CPU.
- **Point reads that miss the block cache cost more.** Throughput is 15-25%
  lower under the graduated layouts and 25-35% lower under zstd. The p99 figures
  are noisy: a few runs of every codec on the random corpus show background
  stalls of about 130 µs. A cache hit costs the same under every codec, except
  for vlog values, which are decompressed on every read (`warm` drops about 15%
  on the text corpus). The page-cache advantage of smaller files, the one case
  where zstd could win on reads, is not measured here.
- **Load throughput is unchanged** within noise, because the foreground write
  path does not compress. Flush and compaction run in the background. Write
  amplification, measured as process bytes written per logical byte, is about
  the same or lower under zstd (3.0-3.4 against 3.5-4.5), because compaction
  rewrites smaller files.
- **Incompressible data gains nothing and costs CPU**: 20-100% more CPU per GiB
  for under 0.5% disk.

**Against the plan's bar for stage 2** (alter API plus reconcile): the bar is
that `graduated` or `lz4,lz4,zstd` saves at least 25% against lz4 on two of
corpora 1-3, with cold-read p99 no worse than 1.25x and write throughput
within 5%. **Not met.** The best layout reaches 16.5%, 22.9% and 15.4%. Write
throughput passes. The miss-path p99 is mixed: 0.9-1.5x on JSON and hash,
2.8x for `lz4,lz4,zstd` on the text corpus. Only uniform zstd clears 25%, and
it is not the layout the bar names. The results also do not trigger the
plan's "stop below 15%" rule: two of three corpora are above 15% with
`lz4,lz4,zstd`. Whether to build stage 2 anyway is a decision for the user.
These numbers come from a laptop and a storage-level harness; the plan asks
for Linux bare metal with a memory-limited cold read before any layout is
recommended. `bench/compression.sh` runs the server-level version natively
(`redis-cli --pipe` load, `redis-benchmark` GETs).

**Stage 2 arrived with ondaDB 0.23.1, outside that decision.** The engine
shipped `DB::alter_column_family` for its own reasons, and it covers every
maintenance knob, not just the codec. So `cf_config::reconcile` now calls it
at open for every mismatching field marekvs sets that ondaDB can alter. The
bar above was for building the engine API, and that work is now done. It
still applies to the next decision: whether any non-lz4 layout should be
recommended. Existing tables convert as compaction rewrites them.
`DEBUG RECLAIM ALL [FORCE]` (plan 04) converts them at once and rewrites
nearly the whole store.

**MultiGet: adopted, and the win is small.** MGET resolves each shard's keys
through `Txn::multi_get` (`store::read_lww_batch`) instead of one point read per
key. Measured storage-path-only, batch of 64, release build, 10 runs:
**~1.09x**, range 0.98-1.22x, batched never meaningfully slower.

That is far short of ondaDB's headline 2.4-3.4x, and the reason is structural:
that figure comes from batches whose keys share blocks, and marekvs hashes the
user key into the partition id, so one shard's keys scatter across the keyspace
and mostly land in *different* blocks. The per-block fetch-and-decompress saving
therefore never materialises; what is left is the shared snapshot and level-walk
setup, paid once instead of N times.

Kept rather than reverted because it is consistently non-negative rather than
merely on average positive, and because `read_lww_batch` is the primitive the
anti-entropy and bootstrap fetch paths would want. Re-measure with
`cargo test --release -p marekvs-engine --test mget_batch -- --ignored --nocapture`.

**PerfContext: `DEBUG PERFCTX <key> [<key>...]`.** Reports ondaDB's read-path
counters for reading those keys — bloom probes and negatives, memtable and
SSTable probes, index seeks, block-cache hits and misses, bytes decompressed,
vlog reads and cache hits, and `multiget_blocks_deduped`. One key uses the point
path, several the batched one.

This is the instrument for the L0-depth question left open by the 0.8.x
benchmarking: it attributes a slow read to a mechanism instead of inferring it
from wall time. The scope opens on the shard thread because PerfContext is
thread-affine and counts into whatever scope is open on the thread doing the
work.

**Tombstone-density compaction: a knob for sorted-set score churn, default
off.** `MAREKVS_TOMBSTONE_DENSITY_TRIGGER` / `_MIN_ENTRIES` set ondaDB's
`tombstone_density_trigger` on the `data` family. The trigger counts only
**engine point deletes** (`KIND_DELETE` / `KIND_SINGLE_DELETE` in the SST
writer). marekvs expresses DEL, TTL expiry and CRDT tombstones as engine *puts*
carrying a gc_grace TTL, and masks collection elements with a head `del_hlc`, so
none of that is counted; periodic compaction remains the mechanism that
reclaims it. The one steady source of engine deletes is the sorted-set score
index: every score change deletes the old `(score, member)` index key. One
update writes three entries (member put, index delete, index put) and a flush
keeps every version, so a flushed table of pure churn is about **one third**
tombstones: `0.5` never fired on a flushed table in the benchmark, `0.3` does.
`tests/tombstone_density.rs` pins both halves (SET+DEL leaves zero engine
tombstones; score churn fires the trigger). On a local single-node
churn run `0.3` cut mean disk use by 73% and read p50 by 33%, at 9% more bytes
written per op. The default still stays off, because the run was small; see
`docs/investigations/2026-12-06-tombstone-density.md`.

ondaDB persists every field marekvs puts in a column-family config. Up to
ondaDB 0.23.0 a field could be set only when the family was created, so
changing `MAREKVS_PERIODIC_COMPACTION_SECS`, `MAREKVS_PREFIX_DELTA_KEYS` or
`MAREKVS_VLOG_VALUE_CACHE_BYTES` on an existing data directory did nothing,
while the open log printed the new value. `store/cf_config.rs` first made that
visible. With ondaDB 0.23.1 it fixes it: at every open it compares the
requested config with the persisted one, applies each mismatching field that
`alter_column_family` can change (one call, logged at `info` per field, no
call at all when nothing differs), warns about the rest, and exports the
values in force (`INFO persistence` `cf_<family>_<field>`,
`marekvs_db_cf_config`, `marekvs_db_cf_config_mismatch`,
`marekvs_db_cf_config_info`). Create-only settings marekvs does not set, where
the persisted value differs only because ondaDB's defaults moved, are logged
at `info` and counted (`marekvs_db_cf_config_create_only_drift`), not reported
as mismatches. Otherwise every node created under older defaults would warn
forever, and every future default change would light up the fleet.
`MAREKVS_CF_RECONCILE=report` restores the report-only behaviour. That
matters at the upgrade for directories created by marekvs 0.3.0/0.3.1, which
persisted periodic compaction off: applying the 24 h default makes every old
table eligible at once (README, upgrade note).

**Background IO limits and the vlog value cache: knobs only, all default off.**
`MAREKVS_BACKGROUND_IO_BPS` / `_BURST_BYTES` / `MAREKVS_OBSOLETE_DELETE_BPS`
bound background bandwidth so flush and compaction cannot monopolise a shared
PVC; `MAREKVS_VLOG_VALUE_CACHE_BYTES` caches decoded vlog values, which is where
every value above `klog_value_threshold` (512 B) lives.

Both ship off, and deliberately **unmeasured here**, because ondaDB ships them
off too and did not validate either: 0.6's acceptance benchmark is one of
several it records as run under load it does not trust, and 0.5's arm was
S3-gated and never ran at all. Adopting an unvalidated default on the strength
of a plausible mechanism is how a regression gets shipped. Turn them on against
a measurement on the bench box — and use a bracketed A-B-A there, since that box
drifts +/-15% run to run and an ordered sweep has already produced one false
result in this project's history.

The block-cache `BlockDomain` fix that shipped alongside the vlog cache — a klog
block and a vlog frame at the same offset of the same file could alias — is
unconditional and arrived with the 0.9.0 upgrade itself, not with this knob.

Deliberately **not** adopted, with reasons, so nobody re-runs the analysis:

- **Merge operators.** `write_merged` is literally read-modify-write and marekvs
  is a CRDT store, so it looks like a perfect fit. It is not: `write_merged`
  returns *whether the stored bytes changed* and Redis replies depend on that
  (SADD's count, DEL's true/false), which a merge operand cannot answer without
  the read it was meant to remove. ondaDB's headline gain is contention (3.02x,
  zero retries) and marekvs has none by construction — one thread per shard.
  Uncontended it is 1.15x.
- **Pessimistic locking / prepared transactions.** No conflicts to eliminate and
  no coordinator; ondaDB itself reports the 3.3 throughput case as not made.
- **Tailing iterators.** Replication uses the commit hook and ring, not
  iteration, and it is explicitly not a change feed.

### Compaction and backpressure (ondaDB ≥ 0.8.0)

0.8.0 bounded compaction jobs (one source file plus the target files it
overlaps) and split `target_file_size` / `l1_base_bytes` out of
`write_buffer_size`. Before that, L1's capacity *was* `write_buffer_size`, so L1
held exactly one file spanning the keyspace and every push-down rewrote the
level below — work per job grew with the dataset. That is why the
`write_buffer_size = 128 MiB` above was never applied in code: under 0.7.x it
would have made the geometry worse, not better. It is now decoupled and safe to
raise; measure before doing so.

| Knob | Value | Why |
|---|---|---|
| `num_compaction_threads` | default 2, `MAREKVS_COMPACTION_THREADS` | jobs are range-locked and disjoint ones now run concurrently; 2 predates that change |
| `finish_compactions_on_close` | off, `MAREKVS_FINISH_COMPACTIONS_ON_CLOSE` | prompt shutdown inside the 60 s k8s grace, at the cost of a deeper L0 on the restarted pod |
| debt write-stop | 6 GiB / 4 GiB | marekvs refuses client writes below ondaDB's 8 GiB hard pacing ceiling, which blocks the commit *on a shard thread* — see `Engine::compaction_stopped` |

### Disk reclaim after a purge (plan 04)

The purge used to call `excise_covered` right after its `delete_range`, while
the tombstone was still in the memtable; excise only trusts durable
fragments, so it always returned 0. A store-owned reclaim worker
(`store/reclaim.rs`) now owns every manual flush, excise and `compact_range`:
one flush and one excise per purge sweep (`MAREKVS_RECLAIM_MODE=excise`, the
default), plus partition-aligned chunked `compact_range` in mode `compact`,
gated on a running backup (deletion pause), a free-space preflight computed
from `table_metadata()`, and compaction debt. `Store::close` waits for its
in-flight call before `db.close()`.

Measured on a 2 GiB single node with scattered purges
(`tests/reclaim_bench.rs`; docs/disk-reclaim.md has the table): excise frees
nothing at this size (partitions of 0.5 MiB never cover a 16 MiB table);
`compact` frees 99% at 4.6x / 13.9x / 78x bytes written per byte freed for
25% / 10% / 2% purges. Not enough for a default. The dominant cost is
structural: the flush writes one table whose fragments span every purged
partition, and ondaDB's push takes every next-level table overlapping a
source's whole span (`gather_target`), so the first chunk rewrites nearly
everything below it. Cutting bottom tables at partition boundaries (ondaDB's
partitioner) would let excise free a purged partition's bottom tables with no
rewrite; that, or a fragment-aware push in ondaDB, is the way to make
reclamation cheap.

### Memory

- No user data in process heaps beyond transient buffers — ondaDB block cache
  is the cache. The interest table (≤ ~120 MB) and connection buffers are the
  other budgeted consumers.
- Global allocator: mimalloc ([08-build-deploy.md](08-build-deploy.md#static-binary)) —
  musl's malloc measurably degrades multithreaded tail latency.
- `MEMORY USAGE` approximates from envelope + payload length.

### Cluster-level

- Interest replication moves reads next to readers after one fetch —
  steady-state remote-read ratio should approach zero for skewed workloads
  (measure: `fetch_rate / local_hit_rate` gauge).
- Fan-out writes cost `(N-1) + subscribers` frames per write, batched; the
  2 ms linger keeps frame counts low under load.
- Known v1 gaps (documented, future work): zone-aware HRW scoring
  (cross-zone traffic reduction), hot-key H1 offload
  ([00-overview.md](00-overview.md) risky assumption 5), read-only iterator
  offload of large SCANs to a dedicated thread.

## Measured findings (KeyDB comparison harness, 2026-07)

The `just bench` harness (bench/) surfaced three real characteristics:

1. **ondadb iterator construction was O(memtable)** — `Memtable::snapshot()`
   cloned and sorted every live entry on every `new_iterator()` call. Point
   ops were unaffected (0.1 ms), but every prefix scan (SPOP, ZPOPMIN, SCARD,
   SMEMBERS, HGETALL, sweeper ticks) paid milliseconds once the memtable
   held tens of thousands of records: measured 1.3 ms/SPOP at 2 k memtable
   entries → 5.1 ms at ~15 k, while a point SADD stayed at 0.12 ms.

   **Fixed in ondaDB, as requested.** `Memtable::iter` is now lazy: a
   `LazyMemIter` k-way merge (binary heap) directly over the already-sorted
   shard skip lists, no snapshot-collect-sort (`ondadb/src/memtable.rs:13`).
   ondaDB 0.7.2 additionally binary-searches sorted levels when building an
   iterator, and marekvs now passes explicit key bounds (see design/02).
   **The SPOP/ZPOPMIN numbers above predate all three and need re-measuring**;
   the `pop_hints` workaround in `store.rs` should be re-justified or deleted
   on the new numbers.
2. **Scan-shaped pops need early exits** — SPOP/SRANDMEMBER/ZPOPMIN now use
   limit-bounded scans (O(count) visible hits) instead of materializing the
   collection; ZPOPMAX keeps a bounded tail window.
3. **List blobs are quadratic under fixed-key append storms** —
   redis-benchmark pushes every request onto one `mylist`; N pushes cost
   O(N²) blob-rewrite bytes and stall the shard queue (head-of-line). The
   harness runs list tests at n/10; the design answer remains a per-element
   list representation (sequence CRDT, future work).

### Round 3 (2026-07-03): profile-driven point-op + list overhaul

Profiling (`sample` under redis-benchmark SET load) showed the eager
`check_type` gate (3–4 point reads per string op) as the top marekvs cost.
Fixes, with geo-mean vs KeyDB moving 0.29×→0.59× (P=1), 0.19×→0.38× (P=16):

1. **Lazy type gate + string fast paths** — a live string record shadows
   collections, so GET/INCR check the gate only on a miss; plain SET does
   zero reads before its write.
2. **Per-pid placement tables** — `View` precomputes owners/H1 per membership
   change; reads and pump fan-out do lookups instead of HRW re-scoring.
3. **Pipeline batcher** — consecutive parallel-safe commands with disjoint
   argument sets fan out across shards concurrently (per-key ordering kept by
   batch-cutting on arg overlap). GET P=16 reached 114k rps locally.
4. **Per-element lists** — position-keyed element records replaced the LWW
   blob: LPUSH/RPUSH/LPOP at 1.00× KeyDB parity in the harness (were
   0.01–0.17×), 40–80k rps locally.
5. **Replication push robustness** (found by the cluster test): the pump
   MUST NOT advance a peer cursor past entries whose partition has an empty
   owner set — that means the gossip view hasn't converged (peers still
   `Joining` at boot), and skipping silently demotes first-write convergence
   to anti-entropy latency. This was a latent v0.1 bug unmasked by faster
   startup. Ring buffering is now skipped only for statically-configured
   standalone nodes (no seeds, N=1), never gated on runtime connectivity.

Remaining known gaps: SPOP/ZPOPMIN at ~0.15× (per-op iterator construction +
tombstone walk; next lever is ondadb-side), MSET at 0.10× (one command = 10
distributed writes by design).

## Benchmark plan

1. **Micro**: `redis-benchmark` and `memtier_benchmark` against a single node
   (GET/SET/HSET/SADD/ZADD/XADD mixes, pipeline 1/16/64, value sizes
   100 B/1 KiB/16 KiB). Baseline vs Redis on the same hardware
   for context (not a win condition — they are RAM stores).
2. **Storage floor**: ondaDB's own `onda_bench` numbers on the target hardware
   set the ceiling; the gap between server ops/s and engine ops/s is the
   number to optimize (target ≤ 7×).
3. **Cluster**: 3/5/9-node k8s runs — replication propagation latency
   histogram (write at A, poll at B), fetch latency, staleness gauge under
   AE-only repair (kill pushes artificially), bootstrap duration per GiB.
4. **Sustained-write soak**: 24 h at 70 % target throughput watching
   compaction debt, ring occupancy, p99 drift.
5. Rig: the existing multi-engine harness precedent in `../bench` (Go) informs
   methodology; marekvs adds a `criterion` micro-suite for parser/envelope/
   merge code and a `k6`-style cluster driver.
