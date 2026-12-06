use super::catalog::{LocalState, ParentRec, PendingPrune, TableRec, FORMAT};
use super::*;
use std::collections::HashMap;

struct MapEnv(HashMap<&'static str, &'static str>);
impl Env for MapEnv {
    fn var(&self, name: &str) -> Option<String> {
        self.0.get(name).map(|v| v.to_string())
    }
}
fn env(pairs: &[(&'static str, &'static str)]) -> MapEnv {
    MapEnv(pairs.iter().copied().collect())
}

fn table(cf: &str, id: u64, klog: u64) -> CheckpointTable {
    CheckpointTable {
        cf: cf.into(),
        id,
        level: 1,
        max_seq: id,
        klog_size: klog,
        vlog_size: 0,
    }
}

fn state(gen: &str, started_ms: u64, tables: &[CheckpointTable]) -> LocalState {
    LocalState {
        format: FORMAT,
        destination: "file:///b".into(),
        cluster: "c".into(),
        node_id: 1,
        store_epoch: 7,
        generation: gen.into(),
        generation_started_ms: started_ms,
        sequence: 2,
        last_success_ms: started_ms,
        parent: ParentRec {
            global_seq: 10,
            next_file_id: 100,
            tables: tables.iter().map(TableRec::from).collect(),
        },
        pending_prune: Vec::new(),
    }
}

const DAY: Duration = Duration::from_secs(86_400);

fn inputs<'a>(
    st: Option<&'a LocalState>,
    live: &'a [CheckpointTable],
    now_ms: u64,
) -> GenInputs<'a> {
    GenInputs {
        state: st,
        destination: "file:///b",
        cluster: "c",
        node_id: 1,
        store_epoch: 7,
        live,
        now_ms,
        full_interval: DAY,
        force_full: false,
    }
}

// 2026-12-06T00:00:00Z
const T0: u64 = 1_796_515_200_000;

#[test]
fn config_off_without_url_and_restore_needs_url() {
    assert!(BackupConfig::from_env_with(&env(&[]), 1).unwrap().is_none());
    assert!(BackupConfig::from_env_with(&env(&[("MAREKVS_RESTORE_FROM", "latest")]), 1).is_err());
}

#[test]
fn config_defaults() {
    let c = BackupConfig::from_env_with(&env(&[("MAREKVS_BACKUP_URL", "file:///b")]), 4)
        .unwrap()
        .unwrap();
    assert_eq!(c.cluster, "marekvs");
    assert_eq!(c.node_prefix(), "/b/marekvs/node-4");
    assert_eq!(c.interval, Duration::ZERO);
    assert_eq!(c.full_interval, Duration::from_secs(604_800));
    assert_eq!(c.retain_generations, 2);
    assert_eq!(c.upload_concurrency, 4);
    assert_eq!(c.bytes_per_second, 0);
    assert_eq!(c.abort_disk_pct, store::disk_water_marks().0 - 3);
    assert_eq!(c.prune_grace, DAY);
    assert_eq!(c.max_object_bytes, DEFAULT_MAX_OBJECT_BYTES);
    assert_eq!(c.memory_bytes, DEFAULT_MEMORY_BYTES);
    assert!(c.restore.is_none());
    // The prune grace never undercuts the backup interval.
    let mut long = c.clone();
    long.interval = 2 * DAY;
    assert_eq!(long.effective_prune_grace(), 2 * DAY);
}

#[test]
fn config_parses_every_knob() {
    let c = BackupConfig::from_env_with(
        &env(&[
            ("MAREKVS_BACKUP_URL", "file:///b"),
            ("MAREKVS_CLUSTER", "prod"),
            ("MAREKVS_BACKUP_INTERVAL_SECS", "3600"),
            ("MAREKVS_BACKUP_FULL_INTERVAL_SECS", "86400"),
            ("MAREKVS_BACKUP_RETAIN_GENERATIONS", "0"),
            ("MAREKVS_BACKUP_UPLOAD_CONCURRENCY", "8"),
            ("MAREKVS_BACKUP_BPS", "1048576"),
            ("MAREKVS_BACKUP_ABORT_DISK_PCT", "80"),
            ("MAREKVS_BACKUP_PRUNE_GRACE_SECS", "60"),
            ("MAREKVS_RESTORE_FROM", "gen-20261206T000000Z"),
            ("MAREKVS_RESTORE_MODE", "cluster"),
            ("MAREKVS_RESTORE_ID", "r1"),
            ("MAREKVS_RESTORE_ONLY", "true"),
        ]),
        0,
    )
    .unwrap()
    .unwrap();
    assert_eq!(c.node_prefix(), "/b/prod/node-0");
    assert_eq!(c.interval, Duration::from_secs(3600));
    assert_eq!(c.full_interval, DAY);
    assert_eq!(c.retain_generations, 0);
    assert_eq!(c.upload_concurrency, 8);
    assert_eq!(c.bytes_per_second, 1 << 20);
    assert_eq!(c.abort_disk_pct, 80);
    assert_eq!(c.prune_grace, Duration::from_secs(60));
    assert_eq!(c.effective_prune_grace(), Duration::from_secs(3600));
    let r = c.restore.unwrap();
    assert_eq!(
        r.from,
        RestoreFrom::Generation("gen-20261206T000000Z".into())
    );
    assert_eq!(r.mode, RestoreMode::Cluster);
    assert!(r.only);
}

#[test]
fn config_rejects_garbage() {
    for bad in [
        ("MAREKVS_BACKUP_INTERVAL_SECS", "1h"),
        ("MAREKVS_BACKUP_FULL_INTERVAL_SECS", "0"),
        ("MAREKVS_BACKUP_ABORT_DISK_PCT", "0"),
        ("MAREKVS_BACKUP_ABORT_DISK_PCT", "101"),
        ("MAREKVS_RESTORE_FROM", "yesterday"),
        ("MAREKVS_CLUSTER", "a/b"),
    ] {
        let e = env(&[("MAREKVS_BACKUP_URL", "file:///b"), bad]);
        assert!(
            BackupConfig::from_env_with(&e, 0).is_err(),
            "{bad:?} accepted"
        );
    }
    let e = env(&[
        ("MAREKVS_BACKUP_URL", "file:///b"),
        ("MAREKVS_RESTORE_FROM", "latest"),
        ("MAREKVS_RESTORE_MODE", "cluster"),
        ("MAREKVS_RESTORE_ID", "r1"),
        ("MAREKVS_RESTORE_ONLY", "perhaps"),
    ]);
    assert!(BackupConfig::from_env_with(&e, 0).is_err());
}

#[test]
fn new_generation_without_state() {
    let live = [table("data", 3, 10)];
    match plan_generation(&inputs(None, &live, T0)) {
        GenPlan::New { name, .. } => assert_eq!(name, "gen-20261206T000000Z"),
        p => panic!("{p:?}"),
    }
}

#[test]
fn continues_a_matching_generation() {
    let live = [table("data", 3, 10), table("data", 9, 5)];
    let st = state("gen-20261205T000000Z", T0 - 3_600_000, &live[..1]);
    match plan_generation(&inputs(Some(&st), &live, T0)) {
        GenPlan::Continue {
            name,
            sequence,
            parent,
            started_ms,
        } => {
            assert_eq!(name, "gen-20261205T000000Z");
            assert_eq!(sequence, 3);
            assert_eq!(parent, st.parent);
            assert_eq!(started_ms, T0 - 3_600_000);
        }
        p => panic!("{p:?}"),
    }
}

#[test]
fn new_generation_reasons() {
    let live = [table("data", 3, 10)];
    let base = state("gen-20261205T000000Z", T0 - 3_600_000, &live);
    let reason = |st: &LocalState, live: &[CheckpointTable], force: bool, now: u64| {
        let mut i = inputs(Some(st), live, now);
        i.force_full = force;
        match plan_generation(&i) {
            GenPlan::New { reason, .. } => reason,
            p => panic!("{p:?}"),
        }
    };
    assert_eq!(reason(&base, &live, true, T0), "BACKUP FULL requested");
    let mut s = base.clone();
    s.store_epoch = 8;
    assert!(reason(&s, &live, false, T0).contains("epoch"));
    let mut s = base.clone();
    s.destination = "s3://other".into();
    assert!(reason(&s, &live, false, T0).contains("destination"));
    let mut s = base.clone();
    s.node_id = 2;
    assert!(reason(&s, &live, false, T0).contains("destination"));
    // Full interval elapsed.
    assert!(
        reason(&base, &live, false, T0 - 3_600_000 + DAY.as_millis() as u64)
            .contains("full interval")
    );
    // A live table reusing a parent id with different bytes: the database was
    // rolled back (restored) under the state.
    let reused = [table("data", 3, 11)];
    assert!(reason(&base, &reused, false, T0).contains("does not match"));
    let mut s = base.clone();
    s.generation = "bogus".into();
    assert!(reason(&s, &live, false, T0).contains("no valid generation"));
}

#[test]
fn generation_names_strictly_increase() {
    let live = [table("data", 3, 10)];
    // FULL in the same second as the current generation started.
    let st = state("gen-20261206T000000Z", T0, &live);
    let mut i = inputs(Some(&st), &live, T0 + 400);
    i.force_full = true;
    assert_eq!(plan_generation(&i).name(), "gen-20261206T000001Z");
    // A clock that stepped back an hour.
    let mut i = inputs(Some(&st), &live, T0 - 3_600_000);
    i.force_full = true;
    assert_eq!(plan_generation(&i).name(), "gen-20261206T000001Z");
}

fn gens(spec: &[(&str, bool)]) -> Vec<GenInfo> {
    spec.iter()
        .map(|(n, c)| GenInfo {
            name: n.to_string(),
            complete: *c,
            has_sidecar: *c,
        })
        .collect()
}

#[test]
fn retention_keeps_the_newest_and_the_current() {
    let g = gens(&[
        ("gen-20261201T000000Z", true),
        ("gen-20261202T000000Z", true),
        ("gen-20261203T000000Z", true),
        ("gen-20261204T000000Z", true),
    ]);
    let now = T0 / 1000;
    assert_eq!(
        retention_victims(&g, Some("gen-20261204T000000Z"), 2, now, DAY),
        vec!["gen-20261202T000000Z", "gen-20261201T000000Z"]
    );
    // 0 keeps everything.
    assert!(retention_victims(&g, Some("gen-20261204T000000Z"), 0, now, DAY).is_empty());
    // The current generation survives even when it is not the newest.
    let v = retention_victims(&g, Some("gen-20261201T000000Z"), 1, now, DAY);
    assert_eq!(v, vec!["gen-20261203T000000Z", "gen-20261202T000000Z"]);
}

#[test]
fn retention_spares_young_incomplete_generations() {
    let g = gens(&[
        ("gen-20261201T000000Z", false), // old and incomplete: removed
        ("gen-20261203T000000Z", true),
        ("gen-20261205T120000Z", false), // younger than a full interval: kept
        ("gen-20261206T000000Z", true),
    ]);
    let now = T0 / 1000;
    let v = retention_victims(&g, Some("gen-20261206T000000Z"), 2, now, DAY);
    assert_eq!(v, vec!["gen-20261201T000000Z"]);
    // An incomplete *current* generation is never removed.
    let g = gens(&[("gen-20261101T000000Z", false)]);
    assert!(retention_victims(&g, Some("gen-20261101T000000Z"), 1, now, DAY).is_empty());
}

#[test]
fn prunes_only_after_the_grace() {
    let p = |key: &str, since_ms| PendingPrune {
        key: key.into(),
        since_ms,
    };
    let (due, keep) = split_due_prunes(
        vec![p("a", 1_000), p("b", 5_000), p("c", 9_000)],
        10_000,
        Duration::from_secs(5),
    );
    assert_eq!(due, vec![p("a", 1_000), p("b", 5_000)]);
    assert_eq!(keep, vec![p("c", 9_000)]);
}

#[test]
fn schedule_ticks_align_to_wall_clock_multiples() {
    let h = Duration::from_secs(3600);
    assert_eq!(next_aligned_tick(0, h), 3_600_000);
    assert_eq!(next_aligned_tick(3_599_999, h), 3_600_000);
    // Exactly on a tick: the next one, never the same tick twice.
    assert_eq!(next_aligned_tick(3_600_000, h), 7_200_000);
    // Two nodes a few hundred ms apart pick the same tick.
    assert_eq!(
        next_aligned_tick(T0 + 10, h),
        next_aligned_tick(T0 + 900, h)
    );
}

#[test]
fn table_keys_follow_ondadb_layout() {
    let t = TableRec {
        cf: "data".into(),
        id: 12,
        level: 0,
        max_seq: 1,
        klog_size: 1,
        vlog_size: 1,
    };
    assert_eq!(
        table_keys("p/gen-x", &t),
        vec!["p/gen-x/cf-data/12.klog", "p/gen-x/cf-data/12.vlog"]
    );
}

#[test]
fn concurrency_fits_the_memory_budget() {
    let mib = 1u64 << 20;
    assert_eq!(effective_concurrency(4, 512 * mib, 64 * mib), 4);
    assert_eq!(effective_concurrency(4, 512 * mib, 200 * mib), 2);
    assert_eq!(
        effective_concurrency(4, 512 * mib, 900 * mib),
        1,
        "never below one"
    );
    assert_eq!(effective_concurrency(4, 512 * mib, 0), 4);
}

#[test]
fn restore_needs_an_id() {
    let base = [
        ("MAREKVS_BACKUP_URL", "file:///b"),
        ("MAREKVS_RESTORE_FROM", "latest"),
        ("MAREKVS_RESTORE_MODE", "cluster"),
    ];
    let err = BackupConfig::from_env_with(&env(&base), 0)
        .unwrap_err()
        .to_string();
    assert!(err.contains("MAREKVS_RESTORE_ID"), "{err}");
    let mut with_id = base.to_vec();
    with_id.push(("MAREKVS_RESTORE_ID", "2026-12-06"));
    let c = BackupConfig::from_env_with(&env(&with_id), 0)
        .unwrap()
        .unwrap();
    let r = c.restore.unwrap();
    assert_eq!(r.id, "2026-12-06");
    assert!(!r.allow_expired_tombstones);
    let mut bad = base.to_vec();
    bad.push(("MAREKVS_RESTORE_ID", "a/b"));
    assert!(BackupConfig::from_env_with(&env(&bad), 0).is_err());
    let mut allow = with_id.clone();
    allow.push(("MAREKVS_RESTORE_ALLOW_EXPIRED_TOMBSTONES", "true"));
    assert!(
        BackupConfig::from_env_with(&env(&allow), 0)
            .unwrap()
            .unwrap()
            .restore
            .unwrap()
            .allow_expired_tombstones
    );
}

#[test]
fn seed_mode_parses_its_knobs_and_needs_no_restore_id() {
    use super::seed_source::SeedSource;
    let c = BackupConfig::from_env_with(
        &env(&[
            ("MAREKVS_BACKUP_URL", "file:///b"),
            ("MAREKVS_RESTORE_FROM", "latest"),
            ("MAREKVS_RESTORE_MODE", "seed"),
            ("MAREKVS_SEED_SOURCE", "2"),
            ("MAREKVS_SEED_MAX_AGE_SECS", "600"),
            ("MAREKVS_SEED_MIN_COVERAGE_PCT", "10"),
        ]),
        4,
    )
    .unwrap()
    .unwrap();
    let r = c.restore.unwrap();
    assert_eq!(r.mode, RestoreMode::Seed);
    assert!(r.id.is_empty());
    let s = r.seed.unwrap();
    assert_eq!(s.source, SeedSource::Node(2));
    assert_eq!(s.max_age, Duration::from_secs(600));
    assert_eq!(s.min_coverage_pct, 10);

    // Defaults.
    let c = BackupConfig::from_env_with(
        &env(&[
            ("MAREKVS_BACKUP_URL", "file:///b"),
            ("MAREKVS_RESTORE_FROM", "latest"),
            ("MAREKVS_RESTORE_MODE", "seed"),
        ]),
        4,
    )
    .unwrap()
    .unwrap();
    let s = c.restore.unwrap().seed.unwrap();
    assert_eq!(s.source, SeedSource::Auto);
    assert_eq!(s.max_age, Duration::from_secs(86_400));
    assert_eq!(s.min_coverage_pct, 50);

    // `node` is seed mode from this node's own backups.
    let c = BackupConfig::from_env_with(
        &env(&[
            ("MAREKVS_BACKUP_URL", "file:///b"),
            ("MAREKVS_RESTORE_FROM", "gen-20261206T000000Z"),
            ("MAREKVS_RESTORE_MODE", "node"),
        ]),
        4,
    )
    .unwrap()
    .unwrap();
    let r = c.restore.unwrap();
    assert_eq!(r.mode, RestoreMode::Seed);
    assert_eq!(r.seed.unwrap().source, SeedSource::SelfNode);

    for bad in [
        // A generation belongs to one node.
        vec![
            ("MAREKVS_RESTORE_FROM", "gen-20261206T000000Z"),
            ("MAREKVS_RESTORE_MODE", "seed"),
        ],
        // `node` means self.
        vec![
            ("MAREKVS_RESTORE_FROM", "latest"),
            ("MAREKVS_RESTORE_MODE", "node"),
            ("MAREKVS_SEED_SOURCE", "3"),
        ],
        vec![
            ("MAREKVS_RESTORE_FROM", "latest"),
            ("MAREKVS_RESTORE_MODE", "seed"),
            ("MAREKVS_SEED_MIN_COVERAGE_PCT", "101"),
        ],
        vec![
            ("MAREKVS_RESTORE_FROM", "latest"),
            ("MAREKVS_RESTORE_MODE", "seed"),
            ("MAREKVS_SEED_SOURCE", "node-3"),
        ],
    ] {
        let mut e = vec![("MAREKVS_BACKUP_URL", "file:///b")];
        e.extend(bad.iter().copied());
        assert!(
            BackupConfig::from_env_with(&env(&e), 4).is_err(),
            "{bad:?} accepted"
        );
    }
}
