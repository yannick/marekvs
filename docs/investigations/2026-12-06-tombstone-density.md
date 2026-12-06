# Tombstone-density compaction on sorted-set score churn

Plan 03 step 4: does ondaDB's `tombstone_density_trigger` help marekvs, and
should `MAREKVS_TOMBSTONE_DENSITY_TRIGGER` default on? **Decision: it stays
off (`0`) in this change.** `0.3` beat the control on every measure of the
local run below. That run is too small, too short and single-node to justify a
default that cannot be undone on an existing data directory (see "Why the
default stays off"). `0.5`, the plan's candidate default, never fired.

## What the trigger can see

ondaDB counts only engine point deletes (`KIND_DELETE`, `KIND_SINGLE_DELETE`)
as tombstones. marekvs writes DEL, TTL expiry and CRDT tombstones as engine
*puts* carrying a gc_grace TTL, so none of those are counted.
`tests/tombstone_density.rs::logical_deletes_do_not_fire_the_trigger` pins this:
5000 SET + DEL, flushed, leaves `num_tombstones == 0`. The only steady source
of engine deletes in `data` is the sorted-set score index, where every score
change deletes the old `(score, member)` key.

**A flushed table of pure score churn is one third tombstones.** One update
writes three entries (member put, index delete, index put). The flush keeps
every version, so it does not collapse repeated updates to one key into the
newest version. The churn test measured 12,000 tombstones in 36,000 flushed
entries, and the benchmark's maximum density was 0.30. So `0.5` cannot fire on
a freshly flushed churn table. It could fire only on a compacted non-bottom
table whose puts collapsed while its tombstones survived, and that did not
happen here. `0.3` fires on every churn flush.

## Setup

`crates/marekvs-engine/examples/zset_score_churn.rs`, release build, single
in-process node (4 shard threads), fresh data directory per run, macOS on Apple
silicon (the development laptop, with other work running).

```text
MAREKVS_TOMBSTONE_DENSITY_TRIGGER=<t> READS_PER_SEC=20 \
  zset_score_churn 20 5000 12000 300 8
```

- 20 zsets × 5000 members (100k members), loaded then flushed.
- 8 writers issue ZINCRBY on random members with a random positive delta.
  The target rate was 12,000 ops/s. The achieved rate was 8.7k–10k ops/s,
  because the reader below holds shard threads.
- 1 reader issues `ZRANGEBYSCORE key <random> +inf LIMIT 0 100` at 20/s.
- Each run lasts 300 s, followed by a 10 s quiet period that checks whether
  density work continues after writes stop.
- `MAREKVS_TOMBSTONE_DENSITY_MIN_ENTRIES` stays at its default of 4096.
- Disk bytes written come from `proc_pid_rusage` (`ri_diskio_byteswritten`).

Runs were bracketed: round 1 ran 0, 0.3, 0.5, 0; round 2 ran 0.3, 0, 0.3, 0.
Round 1 predates the disk-bytes counter.

## Results

| Arm | ops/s | read p50 ms | read p99 ms | mean disk MB | end disk MB | density (mean/max) | compactions (density) | CPU µs/op | disk bytes/op |
|---|---:|---:|---:|---:|---:|---|---:|---:|---:|
| 0 (r1) | 8742 | 12.2 | 49.5 | 29.9 | 53.6 | 0.21 / 0.30 | 3 (0) | 98.5 | — |
| 0.3 (r1) | 9775 | 8.1 | 43.0 | 8.1 | 8.4 | 0.002 / 0.24 | 16 (16) | 87.0 | — |
| 0.5 (r1) | 8677 | 12.2 | 47.7 | 30.1 | 53.6 | 0.21 / 0.30 | 3 (0) | 99.4 | — |
| 0 (r1) | 8744 | 12.3 | 54.1 | 30.1 | 53.7 | 0.21 / 0.30 | 3 (0) | 97.0 | — |
| 0.3 (r2) | 9973 | 8.1 | 40.9 | 8.2 | 8.5 | 0.003 / 0.24 | 16 (16) | 85.3 | 384 |
| 0 (r2) | 8757 | 12.5 | 72.6 | 30.2 | 53.6 | 0.21 / 0.30 | 3 (0) | 97.1 | 352 |
| 0.3 (r2) | 9547 | 8.4 | 42.7 | 8.1 | 8.4 | 0.001 / 0.24 | 16 (16) | 88.4 | 391 |
| 0 (r2) | 8979 | 12.5 | 52.3 | 29.2 | 8.4 | 0.20 / 0.30 | 4 (0) | 96.2 | 358 |

Comparing `0.3` with control (`0`) against the plan's bar:

- **Space:** mean disk is 8.1 MB against 29.9 MB, 73% lower (bar: at least
  10%). Control holds flushed churn tables in L0 until the L0 file-count
  trigger fires. The last control run reached that point just before it
  ended, which is why its end size is 8.4 MB. `0.3` pushes every churn
  flush to the bottom level at once, where the tombstones are dropped.
- **Read latency:** p50 is 33% lower. p99 is 41–43 ms against 49–73 ms, a
  median of 53 ms, so about 20% lower. The plan's bar is at least 20%, so
  p99 alone only just meets it.
- **Write amplification:** disk bytes written per client op are 9% higher
  (384/391 against 352/358). The plan allows up to 15%.
- **CPU:** CPU per op is about 10% lower. Fewer tables means less work per
  read and per merge.
- **Stability:** L0 ended at 1 file against 3. Density compactions stayed at
  16 through the quiet period, so the repeated bottom rewrites the plan warned
  about (risk 4) did not appear. No write stop occurred.
- **`0.5`** fired zero times. Every measure is within noise of control.

The plan's mixed SET/GET/DEL control workload was not benchmarked. The trigger
cannot fire on it, because those deletes produce no engine tombstones, and the
test above pins that.

## Why the default stays off

1. **Scale.** The live data set is about 8 MB, much smaller than a memtable.
   That makes "L0 waits for its file-count trigger" the whole difference
   between the arms. On a production-sized `data` family, capacity compaction
   runs continuously, and the space gap should be much smaller. The plan's
   run (100 zsets × 100k members, 30 minutes, three nodes with RF=2, Linux
   `/proc/<pid>/io`) has not been done.
2. **No way back.** ondaDB persists the setting when the family is created
   and has no API to change it later. A data directory created with the
   trigger on keeps it until the directory is rebuilt. A default should not
   be one-way until the upstream alter API exists (plan step 5; request in
   `ondadb:docs/requests/2026-12-06-alter-column-family-config.md`).
3. **Narrow benefit.** Only workloads that churn sorted-set scores gain
   anything. Every other workload pays nothing, but gains nothing either.

**Recommendation.** Use `0.3`, not `0.5`, as the candidate default. Turn it on
in a separate change after the production-scale run, preferably once the alter
API makes the setting reversible. Operators with leaderboard-style workloads
can set it on new nodes today.

## Found along the way (not fixed here)

`ZRANGEBYSCORE` and `ZRANGE` walk the **whole** score index of the key. They
also do a point read of the member record for every index entry. Only after
that do they apply min/max and `LIMIT` (`cmd/zset.rs`, `scored_members`). A
`LIMIT 0 100` read of a 5000-member zset took 8–12 ms and held its shard
thread for that long, which capped the writers below the target rate. This
is a far larger read cost than any tombstone effect, and it is a separate fix:
seek to the encoded `min` and stop after `offset + count`.
