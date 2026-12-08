---
title: Performance
description: Latency and throughput targets, storage costs, and benchmark results against KeyDB.
status: mixed
---

MareKVS persists writes through the [ondaDB](https://github.com/yannick/ondadb)
LSM engine and can store datasets larger than RAM. SSD storage reduces the need
to provision expensive memory for the full dataset. Caches and write buffers
still need RAM; their size affects latency and throughput.

This page separates design targets from measured results and describes the
storage and replication work performed on each request.

```note
The comparison results are a snapshot from the KeyDB benchmark harness
(`just bench` → `bench/report.md`). Each configuration was run once in Docker
on macOS. See [Benchmark methodology](#benchmark-methodology) for limitations.
```

## Targets

Single node, 16-byte keys / 100-byte values, local NVMe. These are design
targets, verified per release by the [benchmark plan](#benchmark-methodology);
regressions over 10 % fail CI.

| Metric | Target | Rationale |
|---|---|---|
| GET (hot, cached) p50 / p99 | ≤ 100 µs / ≤ 1 ms | memtable/block-cache hit + one shard hop |
| SET p50 / p99 | ≤ 150 µs / ≤ 2 ms | ondaDB put is ~µs; budget is queueing + RESP |
| Throughput, pipelined GET/SET mix | ≥ 500 k ops/s/node | ondaDB raw does 2.7–3.6 M ops/s single-process; server-stack overhead budget ≈ 5–7× |
| Replication propagation (push) | ≤ 5 ms intra-cluster p99 | 2 ms linger + RTT |
| Remote first-read (fetch + subscribe) | ≤ 2 ms p99 | one ctl RTT + local commit |
| Bootstrap streaming | ≥ 64 MiB/s/stream sustained | matches the cap in the defaults table |

## Request processing

### RESP → storage → RESP

- The parser copies each argument into an owned `Vec<u8>`, and the handler
  clones the key it moves into the storage job.
- Shard routing by `pid % S` means **no locks on the data path** — per-key
  operations are serialized by the shard thread, giving free atomic RMW.
- Shard queues are bounded MPSC (crossbeam); a full queue applies backpressure
  to the connection task (stop reading — TCP does the rest).
- Point reads go into a scratch buffer owned by the shard thread (ondaDB's
  `get_into`), and the record envelope is decoded in place. EXISTS, TYPE,
  TTL, PTTL, EXPIRETIME, STRLEN, SETNX and the type check in front of every
  collection command allocate nothing for the value; GET, HGET and the other
  value-returning commands allocate once, at the value's exact size. A shard
  keeps at most 256 KiB of scratch buffer between reads.
- Replies: the shard job returns the reply; the connection serializes it into
  a per-connection reply buffer and writes it once per burst, so pipelines
  amortize syscalls in both directions. The buffer keeps up to 16 KiB of
  capacity between writes; a larger reply's buffer is freed after it is sent.

```note Zero-copy value pass-through
Carrying ondaDB pinned blocks into `writev`, skipping the value copy for large
GETs, is blocked: ondaDB 0.23.0 has no pinned-slice read, only the
caller-buffer read used above.
```

### Replication

- The commit hook does **one ring append** (a per-shard producer segment, no CAS
  contention); sender tasks batch (256 ops / 256 KiB / 2 ms) and write postcard
  frames with the envelope+payload bytes **verbatim** — zero re-serialization.
- The apply path groups a `ReplBatch` into one ondaDB `Txn` per shard, so
  group-commit WAL amortizes fsync.
- Merkle bucket scans run on shard threads at anti-entropy pace (≤ 512 partitions
  / 5 s), bounded by dirty-marking to buckets that actually changed.

### ondaDB tuning (per column-family config)

| Knob | Value | Why |
|---|---|---|
| `sync_mode` | `Interval` 128 ms | fsync-per-commit (`Full`) costs ~10× on writes; AP + N replicas make a ≤128 ms single-node window acceptable (data survives on peers). `None` is too loose for a database server. |
| `compression` | lz4 | cheap CPU, ~2× disk saving; `MAREKVS_COMPRESSION` selects another layout for the `data` family ([below](#compression)) |
| `klog_value_threshold` | 512 B | WiscKey keeps big values out of compaction |
| `enable_bloom_filter` | on, fpr 0.01 | point-read-heavy workload |
| `block_cache_size` | ~50 % of container memory | the main read accelerator; env-tunable |
| `write_buffer_size` | 128 MiB | fewer, larger L0 files under write bursts |
| `unified_memtable` | off | only two CFs (`data`, `meta`) — not needed |

### Compression

`MAREKVS_COMPRESSION` selects how the storage engine compresses the `data`
family on disk. It never changes what clients see, and nodes in one cluster
may use different values: replication, anti-entropy and bootstrap exchange
logical records, and Merkle digests cover logical content.

- `lz4` (default): light compression at every level. Use it unless disk space
  is what you are short of.
- `lz4,lz4,zstd`: lz4 on recent data, zstd from level 2 down. On a 1.25 GiB
  local benchmark it used 15-23% less disk than `lz4`, with the same write
  throughput and CPU. Point reads that miss the block cache were 15-25% slower.
- `graduated`: like `lz4,lz4,zstd`, but the newest level (L0) is stored
  uncompressed. It saved slightly less (12-22%) at the same cost. On a node
  holding less than a few hundred MiB it uses more disk than `lz4`, because
  no level 2 exists yet.
- `zstd`: zstd everywhere. It saved 26-31% disk at about 1.5-2x the
  compaction CPU, and block-cache misses were 25-35% slower. Use it for
  archival or rarely read data.
- `none`: no compression. Use it only for data that is already compressed or
  encrypted. On such data the other layouts save under 0.5% and cost CPU.
- Any comma list of `none`/`lz4`/`zstd` sets the codec per level; the last
  entry repeats for deeper levels. An unknown value refuses to start.

Reads served from the block cache cost the same under every layout. The
layout changes the cost of a read that has to load a block, and of every read
of a value of 512 bytes or more, unless `MAREKVS_VLOG_VALUE_CACHE_BYTES` is
set. If p99 read latency is your constraint and your working set does not fit
`MAREKVS_BLOCK_CACHE_BYTES`, stay on `lz4`.

Changing the variable and restarting applies the new layout to an existing
data directory (unless `MAREKVS_CF_RECONCILE=report`; see the README's
upgrade note): the open logs the change at `info`, and `INFO persistence`
shows `cf_data_compression` (in force). Metrics show the same through
`marekvs_db_cf_config_info{field="compression"}`. The change is reversible
the same way. It affects tables written afterwards, so a node holds a mix of
codecs until compaction has rewritten its older tables. That happens
gradually: the periodic compaction interval revisits every table within a
day by default. To convert at once, run `DEBUG RECLAIM ALL` (add `FORCE` to
waive its backup, free-space and debt gates). It rewrites nearly the whole
store, so check free disk against `MAREKVS_DISK_HIGH_WATER_PCT` first:
moving to a weaker codec grows the data set. Full measurements are in
design/09-performance.md.

### Tombstone-density compaction

`MAREKVS_TOMBSTONE_DENSITY_TRIGGER` (default `0`, off) and
`MAREKVS_TOMBSTONE_DENSITY_MIN_ENTRIES` (default `4096`) set ondaDB's
tombstone-density trigger on the `data` family. The trigger compacts a table as
soon as the share of its entries that are engine tombstones reaches the
threshold.

- **What it sees.** Only engine point deletes. DEL, expiry and CRDT deletes are
  puts in marekvs and are not counted, so the trigger does nothing for them;
  periodic compaction (`MAREKVS_PERIODIC_COMPACTION_SECS`) reclaims those.
  The one source it does see is **sorted-set score churn** (ZINCRBY, ZADD on an
  existing member), which deletes the old score-index entry.
- **Which value.** A flushed table of pure score churn is about one third
  tombstones, so `0.5` never fires on it. `0.3` does. On a local single-node
  run, `0.3` cut mean disk use by 73% and read p50/p99 by 33%/20%, at 9% more
  bytes written per op. Details and caveats are in
  [the investigation](investigations/2026-12-06-tombstone-density.md).
- **When it takes effect.** At the next start, on new and existing data
  directories alike (ondaDB 0.23.1 alters the live family; the open logs the
  change and schedules the family for compaction so an idle node is
  re-evaluated). Clearing the variable switches it off the same way.
  `INFO persistence` and `marekvs_db_cf_config{field="tombstone_density_trigger"}`
  show the value actually in force.
- **Whether it would help.** Check `marekvs_db_tombstones / marekvs_db_entries`
  first. Near zero means it has nothing to do. Once it is on,
  `marekvs_db_tombstone_density_compactions` counts the jobs it picked.

### Disk reclaim after a purge

A cold-partition purge is one range tombstone; the
[reclaim worker](../disk-reclaim/) turns the masked bytes back into free disk.
`MAREKVS_RECLAIM_MODE=excise` (default) flushes once per purge sweep and
unlinks tables wholly covered by the tombstones, at no rewrite cost.
`compact` also runs chunked `compact_range`. On a 2 GiB local store with
scattered purges, excise freed nothing (a 0.5 MiB partition never covers a
16 MiB table), and `compact` freed 99% of the dead bytes in about 25 s at
4.6x bytes written per byte freed for a 25% purge, 13.9x for 10% and 78x
for 2%. That misses the 10x-at-10% bar for a default, so `compact` is
opt-in. The first chunk after a scattered purge rewrites nearly the whole
store, because the flushed tombstone table spans all purged partitions. Full
table and caveats in [Disk reclaim](../disk-reclaim/#measured).

### Read profiling

ondaDB can sum its per-read counters across the whole database while
profiling is on. marekvs exposes the switch per node and leaves it **off**:

- `CONFIG SET read-profiling yes|no` (also `on`/`off`, `1`/`0`), until
  restart. `MAREKVS_READ_PROFILING=1` turns it on at boot. Asking for "on"
  while it is on keeps the counters, so two operators cannot reset each
  other's window.
- `DEBUG READPROFILE` replies with `enabled`, the four operation counts and
  the twenty-two mechanism counters, in the same `[name, value, ...]` shape as
  `DEBUG PERFCTX`. `DEBUG READPROFILE RESET` zeroes them (profiling must be
  on). `DEBUG READPROFILE SAMPLE <seconds>` switches on for a window, switches
  off and replies with that window, and refuses if profiling is already on.
- `INFO readprofile` shows the counters since the last enable or reset, plus
  the ratios in the table below.
- `marekvs_db_read_profile_*_total` mirror the counters as monotonic
  Prometheus counters ([metrics reference](../metrics/#read-profiling-off-by-default)).

`DEBUG PERFCTX` answers "why was this one read slow"; read profiling answers
"what is the read path of this node doing". The always-on series
(`marekvs_db_block_cache_*`, `marekvs_db_bloom_skips_total`,
`marekvs_db_sst_probes_total`, `marekvs_db_point_reads_total`,
`marekvs_db_l0_files`) answer the cache and filter questions at no cost;
switch profiling on when they show a problem they cannot explain.

The counters cover **engine reads**, not client commands: the read before
every merged write, replication apply, anti-entropy and expiry scans, and
`INFO keyspace` all count, and both column families are summed. Divide by
the profiler's own operation counts, never by `marekvs_commands_total`.

With `keys = rate(point_reads) + rate(multi_get_keys)` and
`ops = keys + rate(iterator_ops)`, all from `marekvs_db_read_profile_*_total`
(`INFO readprofile` prints the same ratios as `read_profile_<name>`):

| Symptom | Number to read | Reading |
|---|---|---|
| Block cache too small | `block_cache_hits / (block_cache_hits + block_misses)` (`block_cache_hit_rate`) falling; `block_misses / ops` (`block_fetches_per_op`) and the `block_read_bytes` rate rising while L0 is flat. Always on: `marekvs_db_block_cache_*` with evictions climbing and bytes pinned at capacity. | Raise `MAREKVS_BLOCK_CACHE_BYTES`. A low hit rate with no evictions is a cold cache after a restart, not a small one. |
| Weak or missing filters | `bloom_negatives / bloom_probes` (`bloom_negative_rate`) low while `sstable_probes / keys` (`sstable_probes_per_key`) sits well above 1. | Filters are not ruling tables out. With a 1 % false-positive rate, wasted probes per key are about 1 % of the tables considered. |
| Deep L0, compaction behind | `bloom_probes / keys` (`tables_considered_per_key`) rising with `marekvs_db_l0_files` and `marekvs_db_compaction_debt_bytes`; `index_seeks / keys` with it. | Every L0 file is a candidate for every point read. The fix is compaction capacity (`MAREKVS_COMPACTION_THREADS`), not cache. |
| vlog-heavy reads | `vlog_reads / keys` (`vlog_reads_per_key`) near 1, `vlog_read_bytes / vlog_reads` large, `vlog_cache_hits` at zero. | Most values exceed the 512 B klog threshold and each read pays a second positional read. Consider `MAREKVS_VLOG_VALUE_CACHE_BYTES`; then `vlog_cache_hits` should take over from `vlog_reads`. |
| Long scans | `iterator_steps / iterator_seeks` | Records surfaced per positioned scan; large values mean big collections or wide SCAN/KEYS patterns dominate block traffic. |
| Range-delete build-up | `range_sources` far above `sstable_probes`, `range_masked` non-zero | Cold-purge fragments have accumulated; cross-check `marekvs_db_range_fragments`. |
| Batching pays off | `multiget_blocks_deduped / multi_get_keys` | Share of batch keys that reused a block already fetched. |

The numbers cannot give a true bloom false-positive rate (probe outcomes are
not recorded; `sstable_probes_per_key` also rises when a key's versions span
several tables), nor per-read-type block costs (block, byte and vlog counters
are summed over point reads, batches and iterator steps).

**Overhead, measured** (`tests/read_profile_bench.rs`, in process, Apple
M-series laptop with 12 cores, 400k keys of 100 B over an 8 MiB block cache,
every shard thread reading at once, 5 trials per arm with alternating order,
p50 throughput and the delta of on against off):

| Shards | Hot point reads | Cold point reads | Scans (seek + 100 steps) |
|---|---|---|---|
| 2 | 2.52 M/s → 2.17 M/s (−14 %) | 743 k/s → 717 k/s (−3.5 %, inside spread) | 124 k/s → 88 k/s (−29 %) |
| 8 | 3.19 M/s → 2.95 M/s (−8 %) | 1.29 M/s → 1.26 M/s (−2 %, inside spread) | 256 k/s → 62 k/s (−76 %) |
| 16 | 3.26 M/s → 3.10 M/s (−5 %) | 1.20 M/s → 1.16 M/s (−3 %, inside spread) | 285 k/s → 55 k/s (−81 %) |

16 shards oversubscribes the 12 cores. Scans are the expensive case and get
worse with shard count: every iterator step clones the profiler's `Arc` and
adds to atomics that every shard thread shares, so the cache lines bounce.
Hot point reads lose 5 to 14 %. That fails the bar for default-on (at most
1 % on hot reads and 2 % on scans), so profiling stays a diagnostic you
switch on for a window (`DEBUG READPROFILE SAMPLE`) and is not left on.
Making it cheap enough for always-on needs ondaDB to drop the per-step
`Arc` clone and stripe or pad the profiler's counters. These are
laptop numbers; repeat on Linux with NVMe before quoting them for production.

### Memory

- No user data lives in process heaps beyond transient buffers — the ondaDB block
  cache *is* the cache. The interest table (≤ ~120 MB) and connection buffers are
  the other budgeted consumers.
- Global allocator: mimalloc — musl's malloc measurably degrades multithreaded
  tail latency.
- `MEMORY USAGE` approximates from envelope + payload length.

### Cluster-level

- Interest replication moves reads next to readers after one fetch, so the
  steady-state remote-read ratio approaches zero for skewed workloads.
- Fan-out writes cost `(N-1) + subscribers` frames per write, batched; the 2 ms
  linger keeps frame counts low under load.
- Known v1 gaps (documented, future work): zone-aware HRW scoring, hot-key H1
  offload, read-only iterator offload of large SCANs to a dedicated thread.

## Measured findings vs KeyDB

The `just bench` harness compares single-node MareKVS against
[KeyDB](https://docs.keydb.dev/) with identical `redis-benchmark` workloads.
MareKVS persists writes through ondaDB and processes replication metadata.
KeyDB runs with persistence disabled and holds the dataset in memory.
These configurations have different durability and memory requirements, which
should be considered alongside the throughput results.

Geometric mean of throughput ratios (marekvs ÷ KeyDB), from `bench/report.md`:

| Config | marekvs ÷ keydb |
|---|---|
| 100 B values, pipeline 1 | 0.59× |
| 100 B values, pipeline 16 | 0.38× |
| 1024 B values, pipeline 1 | 0.55× |

```warning Benchmark scope
On these single-node workloads, MareKVS reached 0.55–0.59× KeyDB throughput
without pipelining and 0.38× with pipelining. These results do not measure
multi-node scaling or quantify infrastructure cost savings.
```

Results vary by command:

- **GET, SADD, HSET, and PING:** approximately 1.00× KeyDB throughput at P=1
  within the Docker-on-macOS test environment.
- **SET:** approximately 0.40× at P=1, including LSM writes and merge processing.
- **SPOP and ZPOPMIN:** approximately 0.17× and 0.15× at P=1. Iterator construction
  accounts for much of the overhead; see the optimization history below.
- **MSET:** approximately 0.10×. Each benchmark command performs ten distributed writes.

## Optimization changelog

The following entries record profiling results and the changes measured after
each optimization.

### Round 3 (2026-07-03): profile-driven point-op + list overhaul

Profiling (`sample` under `redis-benchmark` SET load) showed the eager
`check_type` gate (3–4 point reads per string op) as the top marekvs cost.
Geometric mean vs KeyDB moved **0.29× → 0.59× (P=1)** and **0.19× → 0.38× (P=16)**.

1. **Lazy type gate + string fast paths** — a live string record shadows
   collections, so GET/INCR check the gate only on a miss; plain SET does zero
   reads before its write.
2. **Per-pid placement tables** — `View` precomputes owners/H1 per membership
   change; reads and pump fan-out do lookups instead of HRW re-scoring.
3. **Pipeline batcher** — consecutive parallel-safe commands with disjoint
   argument sets fan out across shards concurrently (per-key ordering kept by
   batch-cutting on argument overlap). GET P=16 reached 114 k rps locally.
4. **Per-element lists** — position-keyed element records replaced the LWW blob:
   LPUSH/RPUSH/LPOP reached ~1.00× KeyDB parity in the harness (were 0.01–0.17×),
   40–80 k rps locally.
5. **Replication push robustness** (found by the cluster test) — the pump must
   not advance a peer cursor past entries whose partition has an empty owner set;
   that means the gossip view has not converged yet, and skipping silently
   demoted first-write convergence to anti-entropy latency. Ring buffering is now
   skipped only for statically-configured standalone nodes (no seeds, N=1), never
   gated on runtime connectivity.

Remaining known gaps: SPOP/ZPOPMIN at ~0.15× (per-op iterator construction +
tombstone walk; the next lever is ondaDB-side), MSET at ~0.10× (one command = 10
distributed writes by design).

### Earlier findings surfaced by the harness

1. **ondaDB iterator construction is O(memtable).** `Memtable::snapshot()` clones
   and sorts every live entry on every `new_iterator()` call. Point ops are
   unaffected (0.1 ms), but every prefix scan (SPOP, ZPOPMIN, SCARD, SMEMBERS,
   HGETALL, sweeper ticks) pays milliseconds once the memtable holds tens of
   thousands of records: measured 1.3 ms/SPOP at 2 k memtable entries → 5.1 ms at
   ~15 k, while a point SADD stays at 0.12 ms. The fix belongs in ondaDB: a lazy
   k-way merge over the already-sorted skiplist shards.
2. **Scan-shaped pops need early exits.** SPOP/SRANDMEMBER/ZPOPMIN now use
   limit-bounded scans (O(count) visible hits) instead of materializing the whole
   collection; ZPOPMAX keeps a bounded tail window.
3. **List blobs were quadratic under fixed-key append storms.** `redis-benchmark`
   pushes every request onto one `mylist`; N pushes cost O(N²) blob-rewrite bytes
   and stall the shard queue (head-of-line). Round 3's per-element lists resolved
   this; the harness historically ran list tests at n/10 to keep runs bounded.

## Benchmark methodology

The harness (`bench/`) drives `redis-benchmark` from the host against both
engines in Docker on the same machine and network mode, so the macOS VM overhead
applies equally to both.

- KeyDB runs `--server-threads 4 --appendonly no` — its headline multithreading
  on, persistence off (its fastest sensible config).
- marekvs runs single-node (`MAREKVS_REPLICAS_N=1`) at its default
  `SyncMode::Interval` (128 ms fsync window) — every write still hits the LSM.
- Matrix: 14 command types × {100 B P=1, 100 B P=16, 1 KiB P=1}, 50 clients,
  100 k random-key keyspace, `FLUSHALL` between engines.

```caution Benchmark environment
Docker port mapping and the macOS VM hold absolute throughput well below
bare-metal Linux; only the *relative* comparison is meaningful here. There is one
run per config and no confidence intervals. For deployment sizing, run on Linux
bare metal, repeat ≥ 5×, and alternate engine order.
```

Beyond this comparison harness, the full plan (see design/09) adds: a `criterion`
micro-suite for parser/envelope/merge code; a storage-floor comparison against
ondaDB's own `onda_bench` (the gap to engine ops/s is the number to optimize,
target ≤ 7×); 3/5/9-node cluster runs measuring replication-propagation latency,
fetch latency, and the staleness gauge under AE-only repair; and a 24 h
sustained-write soak watching compaction debt, ring occupancy, and p99 drift.

## Where to go next

- The guarantees behind the numbers: [Consistency & anti-entropy](../consistency/).
- How faults are exercised: [Testing](../testing/).
- System components: [Architecture](../architecture/).
