//! Requested versus effective column-family configuration, reconciled at open.
//!
//! ondaDB persists a column family's [`ColumnFamilyConfig`] in the manifest
//! when the family is created and restores it from there on every later open.
//! Since ondaDB 0.23.1, `DB::alter_column_family` changes a defined subset of
//! it on a live family, durably (`ColumnFamilyTuning`): the maintenance
//! triggers, the codec layout, prefix-delta keys, the vlog value cache limit
//! and write pacing. Everything else stays fixed at creation.
//!
//! [`reconcile`] runs once per family in `Store::open`. It reads back the
//! persisted config and compares every field marekvs sets ([`FIELDS`]) with
//! what the environment asks for. Each differing field that ondaDB can alter
//! ([`CfField::tune`]) is applied in one `alter_column_family` call and logged
//! at `info` with its old and new value. Each differing field it cannot alter
//! is warned about once, naming the persisted value as the one in effect. A
//! family that already matches is left alone, so an unchanged environment
//! writes no catalog edit. `MAREKVS_CF_RECONCILE=report` turns the alter off
//! and restores marekvs 0.4.0's report-only behaviour ([`ReconcileMode`]).
//! Create-only settings marekvs does not set itself, whose persisted value
//! differs only because this ondaDB's defaults moved, are logged at `info`
//! and counted ([`CreateOnlyDrift`]), never reported as mismatches.
//!
//! The resulting [`FieldReport`]s are kept on the `Store` and feed INFO
//! (`# Persistence`) and the `marekvs_db_cf_config*` gauges, so the number an
//! operator reads is always the one in force, never the environment's.
//!
//! Write-side settings (the codec layout, prefix-delta keys) apply to tables
//! written after the change; nothing is rewritten. Existing tables convert as
//! compaction reaches them, or all at once with `DEBUG RECLAIM ALL [FORCE]`
//! (plan 04), which rewrites nearly the whole store.
//!
//! To report a new field, add one row to [`FIELDS`]; logging, INFO and metrics
//! pick it up.

use std::sync::Arc;

use ondadb::{ColumnFamily, ColumnFamilyConfig, ColumnFamilyTuning, OndaError, SyncMode, DB};

/// One column-family field that marekvs sets.
pub struct CfField {
    /// Stable field name, used as the INFO key suffix and the metric label.
    pub name: &'static str,
    /// The variable that requests it, and the families it applies to. A
    /// family outside the list gets a value fixed in code (still reported:
    /// a directory created by an older binary can persist a different one).
    pub env: Option<(&'static str, &'static [&'static str])>,
    /// Human-readable rendering for logs and INFO. Two configs whose
    /// renderings are equal are treated as equal.
    pub display: fn(&ColumnFamilyConfig) -> String,
    /// Numeric rendering for the `marekvs_db_cf_config` gauge; `None` for a
    /// field without a natural number (it goes to `marekvs_db_cf_config_info`).
    pub numeric: Option<fn(&ColumnFamilyConfig) -> f64>,
    /// Copy this field from the requested config into an alter request.
    /// `Some` exactly for the fields ondaDB's `ColumnFamilyTuning` covers;
    /// `None` means create-only.
    pub tune: Option<fn(&mut ColumnFamilyTuning, &ColumnFamilyConfig)>,
}

impl CfField {
    /// The variable behind this field for `family`, if any.
    pub fn env_for(&self, family: &str) -> Option<&'static str> {
        self.env
            .filter(|(_, families)| families.contains(&family))
            .map(|(var, _)| var)
    }

    pub fn alterable(&self) -> bool {
        self.tune.is_some()
    }
}

fn sync_mode_name(m: SyncMode) -> String {
    format!("{m:?}").to_lowercase()
}

const BOTH: &[&str] = &["data", "meta"];
const DATA: &[&str] = &["data"];

/// Every field marekvs sets, in report order.
pub const FIELDS: &[CfField] = &[
    CfField {
        name: "sync_mode",
        env: None,
        display: |c| sync_mode_name(c.sync_mode),
        numeric: None,
        tune: None,
    },
    // `compression` and `compression_per_level` as one field, in the
    // canonical `MAREKVS_COMPRESSION` spelling, so two spellings of the same
    // per-level behaviour never count as a mismatch. Only `data` follows the
    // variable; `meta` always requests uniform LZ4.
    CfField {
        name: "compression",
        env: Some((super::compression::ENV, DATA)),
        display: |c| super::compression::CompressionLayout::of(c).to_string(),
        numeric: None,
        tune: Some(|t, c| {
            t.compression = Some(c.compression);
            t.compression_per_level = Some(c.compression_per_level.clone());
        }),
    },
    CfField {
        name: "periodic_compaction_secs",
        env: Some(("MAREKVS_PERIODIC_COMPACTION_SECS", BOTH)),
        display: |c| c.periodic_compaction_interval.as_secs().to_string(),
        numeric: Some(|c| c.periodic_compaction_interval.as_secs_f64()),
        tune: Some(|t, c| t.periodic_compaction_interval = Some(c.periodic_compaction_interval)),
    },
    CfField {
        name: "prefix_delta_keys",
        env: Some(("MAREKVS_PREFIX_DELTA_KEYS", BOTH)),
        display: |c| u8::from(c.enable_prefix_delta_keys).to_string(),
        numeric: Some(|c| f64::from(u8::from(c.enable_prefix_delta_keys))),
        tune: Some(|t, c| t.enable_prefix_delta_keys = Some(c.enable_prefix_delta_keys)),
    },
    CfField {
        name: "vlog_value_cache_bytes",
        env: Some(("MAREKVS_VLOG_VALUE_CACHE_BYTES", BOTH)),
        display: |c| c.max_cached_vlog_value_bytes.to_string(),
        numeric: Some(|c| c.max_cached_vlog_value_bytes as f64),
        tune: Some(|t, c| t.max_cached_vlog_value_bytes = Some(c.max_cached_vlog_value_bytes)),
    },
    CfField {
        name: "tombstone_density_trigger",
        env: Some(("MAREKVS_TOMBSTONE_DENSITY_TRIGGER", DATA)),
        display: |c| c.tombstone_density_trigger.to_string(),
        numeric: Some(|c| c.tombstone_density_trigger),
        tune: Some(|t, c| t.tombstone_density_trigger = Some(c.tombstone_density_trigger)),
    },
    CfField {
        name: "tombstone_density_min_entries",
        env: Some(("MAREKVS_TOMBSTONE_DENSITY_MIN_ENTRIES", DATA)),
        display: |c| c.tombstone_density_min_entries.to_string(),
        numeric: Some(|c| c.tombstone_density_min_entries as f64),
        tune: Some(|t, c| t.tombstone_density_min_entries = Some(c.tombstone_density_min_entries)),
    },
];

/// One field of one family: what was requested and what is in force.
#[derive(Debug, Clone, PartialEq)]
pub struct FieldReport {
    pub family: &'static str,
    pub field: &'static str,
    pub env: Option<&'static str>,
    pub requested: String,
    /// The persisted value: the one the engine actually uses.
    pub effective: String,
    pub effective_numeric: Option<f64>,
    /// The value persisted before this open altered it; `None` when this
    /// open did not change the field.
    pub altered_from: Option<String>,
}

impl FieldReport {
    pub fn mismatch(&self) -> bool {
        self.requested != self.effective
    }
}

/// Compare `requested` with `effective` field by field. Pure, so the rule is
/// testable without an environment or a database.
pub fn compare(
    family: &'static str,
    requested: &ColumnFamilyConfig,
    effective: &ColumnFamilyConfig,
) -> Vec<FieldReport> {
    FIELDS
        .iter()
        .map(|f| FieldReport {
            family,
            field: f.name,
            env: f.env_for(family),
            requested: (f.display)(requested),
            effective: (f.display)(effective),
            effective_numeric: f.numeric.map(|n| n(effective)),
            altered_from: None,
        })
        .collect()
}

/// The alter request that moves the mismatching alterable fields of
/// `report` to `requested`. Fields marekvs does not set are never touched,
/// even where ondaDB could alter them (write pacing), so a reopen never
/// changes a setting no knob asked for.
pub fn tuning_for(report: &[FieldReport], requested: &ColumnFamilyConfig) -> ColumnFamilyTuning {
    let mut t = ColumnFamilyTuning::default();
    for r in report.iter().filter(|r| r.mismatch()) {
        if let Some(tune) = FIELDS
            .iter()
            .find(|f| f.name == r.field)
            .and_then(|f| f.tune)
        {
            tune(&mut t, requested);
        }
    }
    t
}

/// Whether [`reconcile`] alters a family or only reports
/// (`MAREKVS_CF_RECONCILE`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReconcileMode {
    /// Apply every alterable field the environment changed (the default).
    Apply,
    /// Report only, as marekvs 0.4.0 did: the persisted values stay in force
    /// and every difference is a mismatch. The escape hatch for an upgrade
    /// that would otherwise switch on a setting the directory never had, such
    /// as periodic compaction on a directory created by marekvs 0.3.0/0.3.1.
    Report,
}

/// The variable that selects the [`ReconcileMode`].
pub const RECONCILE_ENV: &str = "MAREKVS_CF_RECONCILE";

impl ReconcileMode {
    pub fn parse(raw: &str) -> anyhow::Result<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "" | "apply" => Ok(Self::Apply),
            "report" => Ok(Self::Report),
            _ => anyhow::bail!("{RECONCILE_ENV} must be `apply` or `report` (got {raw:?})"),
        }
    }

    pub fn from_env() -> anyhow::Result<Self> {
        match std::env::var(RECONCILE_ENV) {
            Ok(v) => Self::parse(&v),
            Err(std::env::VarError::NotPresent) => Ok(Self::Apply),
            Err(e) => anyhow::bail!("{RECONCILE_ENV}: {e}"),
        }
    }
}

/// A create-only setting marekvs does not set itself whose persisted value
/// differs from this build's ondaDB default: typically a directory created
/// under an older ondaDB whose defaults have since moved. Informational, not a
/// mismatch: no knob asked for the new value, so there is nothing to fix.
#[derive(Debug, Clone, PartialEq)]
pub struct CreateOnlyDrift {
    pub family: &'static str,
    pub field: &'static str,
    pub persisted: String,
    pub default: String,
}

/// What [`reconcile`] found and did for one family.
#[derive(Debug, Clone, Default)]
pub struct Reconciled {
    pub report: Vec<FieldReport>,
    pub create_only_drift: Vec<CreateOnlyDrift>,
}

/// Read back the persisted config of `family`, apply every alterable field
/// the environment changed (in [`ReconcileMode::Apply`]), and warn about the
/// rest (module docs).
pub fn reconcile(
    db: &DB,
    cf: &Arc<ColumnFamily>,
    family: &'static str,
    requested: &ColumnFamilyConfig,
    mode: ReconcileMode,
) -> anyhow::Result<Reconciled> {
    let before = db
        .column_family_config(family)
        .map_err(|e| anyhow::anyhow!("reading back the {family} column family config: {e:?}"))?;
    let mut effective = before.clone();
    // Why an alterable field still differs after this function, by field.
    let mut not_applied: Vec<(&'static str, String)> = Vec::new();
    let tuning = tuning_for(&compare(family, requested, &before), requested);
    if !tuning.is_empty() {
        let all = |why: &str| {
            compare(family, requested, &before)
                .into_iter()
                .filter(|r| r.mismatch())
                .map(|r| (r.field, why.to_string()))
                .collect::<Vec<_>>()
        };
        match mode {
            ReconcileMode::Report => {
                not_applied = all(&format!("{RECONCILE_ENV}=report"));
            }
            ReconcileMode::Apply => match db.alter_column_family(cf, tuning) {
                Ok(cfg) => effective = cfg,
                // A refused value (prefix-delta without its capability, a vlog
                // limit below the separation threshold) must not hold back
                // the other fields: apply them one by one.
                Err(OndaError::InvalidArgs(why)) => {
                    tracing::warn!(family, %why, "column-family alter refused; applying fields one at a time");
                    let (cfg, refused) = alter_each(db, cf, family, requested, &before)?;
                    effective = cfg;
                    not_applied = refused;
                }
                // Not reachable today: marekvs never opens read-only and
                // never drops these families. Handled so a future read-only
                // tool degrades to reporting instead of failing to open.
                Err(e @ (OndaError::ReadOnly(_) | OndaError::NotFound)) => {
                    not_applied = all(&format!("the database cannot alter it ({e:?})"));
                }
                Err(e) => anyhow::bail!("altering the {family} column family config: {e:?}"),
            },
        }
    }

    let mut report = compare(family, requested, &effective);
    let old = compare(family, requested, &before);
    for (r, o) in report.iter_mut().zip(&old) {
        if r.effective != o.effective {
            tracing::info!(
                family,
                field = r.field,
                from = %o.effective,
                to = %r.effective,
                "{} changed the {} column family's {} from {} to {}",
                r.env.unwrap_or("this marekvs build"),
                family,
                r.field,
                o.effective,
                r.effective,
            );
            r.altered_from = Some(o.effective.clone());
        }
    }
    for r in report.iter().filter(|r| r.mismatch()) {
        let source = r.env.unwrap_or("this marekvs build");
        match not_applied.iter().find(|(f, _)| *f == r.field) {
            Some((_, why)) => tracing::warn!(
                family = r.family,
                field = r.field,
                requested = %r.requested,
                in_effect = %r.effective,
                reason = %why,
                "{source} asks for {}={} but the {} column family keeps {}: not applied \
                 ({why}). Fix the value, or set {RECONCILE_ENV}=apply.",
                r.field,
                r.requested,
                r.family,
                r.effective,
            ),
            None => tracing::warn!(
                family = r.family,
                field = r.field,
                requested = %r.requested,
                in_effect = %r.effective,
                "{source} asks for {}={} but the {} column family keeps {}: it is fixed \
                 when the family is created. Rebuild the data directory to apply it.",
                r.field,
                r.requested,
                r.family,
                r.effective,
            ),
        }
    }
    // Create-only settings marekvs does not set itself (rows in FIELDS, such
    // as sync_mode, are already reported above). Informational only.
    let (_, create_only) = ColumnFamilyTuning::diff(&effective, requested);
    let create_only_drift: Vec<_> = create_only
        .into_iter()
        .filter(|name| !FIELDS.iter().any(|f| f.name == *name))
        .map(|name| CreateOnlyDrift {
            family,
            field: name,
            persisted: render_create_only(&effective, name),
            default: render_create_only(requested, name),
        })
        .collect();
    for d in &create_only_drift {
        tracing::info!(
            family,
            field = d.field,
            persisted = %d.persisted,
            default = %d.default,
            "the {family} column family keeps its persisted {} (this build's default \
             differs; it is fixed at creation and no marekvs setting asks for it)",
            d.field
        );
    }
    tracing::info!(
        family,
        config = %summary(&report),
        "ondaDB column-family config in effect"
    );
    Ok(Reconciled {
        report,
        create_only_drift,
    })
}

/// The value of a create-only field named as `ColumnFamilyTuning::diff`
/// names it, for logs.
fn render_create_only(c: &ColumnFamilyConfig, name: &str) -> String {
    match name {
        "write_buffer_size" => format!("{:?}", c.write_buffer_size),
        "level_size_ratio" => format!("{:?}", c.level_size_ratio),
        "min_levels" => format!("{:?}", c.min_levels),
        "dividing_level_offset" => format!("{:?}", c.dividing_level_offset),
        "klog_value_threshold" => format!("{:?}", c.klog_value_threshold),
        "data_block_size" => format!("{:?}", c.data_block_size),
        "block_restart_interval" => format!("{:?}", c.block_restart_interval),
        "enable_bloom_filter" => format!("{:?}", c.enable_bloom_filter),
        "bloom_fpr" => format!("{:?}", c.bloom_fpr),
        "bloom_fpr_per_level" => format!("{:?}", c.bloom_fpr_per_level),
        "optimize_filters_for_hits" => format!("{:?}", c.optimize_filters_for_hits),
        "bloom_auto_allocate" => format!("{:?}", c.bloom_auto_allocate),
        "enable_block_indexes" => format!("{:?}", c.enable_block_indexes),
        "index_sample_ratio" => format!("{:?}", c.index_sample_ratio),
        "block_index_prefix_len" => format!("{:?}", c.block_index_prefix_len),
        "sync_interval" => format!("{:?}", c.sync_interval),
        "comparator_name" => format!("{:?}", c.comparator_name),
        "skip_list_max_level" => format!("{:?}", c.skip_list_max_level),
        "skip_list_probability" => format!("{:?}", c.skip_list_probability),
        "min_disk_space" => format!("{:?}", c.min_disk_space),
        "l1_file_count_trigger" => format!("{:?}", c.l1_file_count_trigger),
        "l0_queue_stall_threshold" => format!("{:?}", c.l0_queue_stall_threshold),
        "use_btree" => format!("{:?}", c.use_btree),
        "target_file_size" => format!("{:?}", c.target_file_size),
        "l1_base_bytes" => format!("{:?}", c.l1_base_bytes),
        _ => "(differs)".to_string(),
    }
}

/// Apply each mismatching alterable field in its own call, collecting the
/// ones ondaDB refuses with their reason. Returns the resulting config.
fn alter_each(
    db: &DB,
    cf: &Arc<ColumnFamily>,
    family: &'static str,
    requested: &ColumnFamilyConfig,
    before: &ColumnFamilyConfig,
) -> anyhow::Result<(ColumnFamilyConfig, Vec<(&'static str, String)>)> {
    let mut current = before.clone();
    let mut applied = Vec::new();
    let mut refused = Vec::new();
    for r in compare(family, requested, before)
        .iter()
        .filter(|r| r.mismatch())
    {
        let Some(tune) = FIELDS
            .iter()
            .find(|f| f.name == r.field)
            .and_then(|f| f.tune)
        else {
            continue;
        };
        let mut t = ColumnFamilyTuning::default();
        tune(&mut t, requested);
        match db.alter_column_family(cf, t) {
            Ok(cfg) => {
                current = cfg;
                applied.push(r.field);
            }
            Err(OndaError::InvalidArgs(why)) => {
                tracing::warn!(family, field = r.field, %why, "ondaDB refused the change");
                refused.push((r.field, format!("ondaDB refused it: {why}")));
            }
            Err(e) => anyhow::bail!(
                "altering the {family} column family's {} (already applied: {}): {e:?}",
                r.field,
                if applied.is_empty() {
                    "none".to_string()
                } else {
                    applied.join(", ")
                }
            ),
        }
    }
    Ok((current, refused))
}

/// `field=value` pairs of the effective config, space separated.
pub fn summary(report: &[FieldReport]) -> String {
    report
        .iter()
        .map(|r| format!("{}={}", r.field, r.effective))
        .collect::<Vec<_>>()
        .join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn equal_configs_report_no_mismatch() {
        let c = ColumnFamilyConfig::default();
        let r = compare("data", &c, &c);
        assert_eq!(r.len(), FIELDS.len());
        assert!(r.iter().all(|f| !f.mismatch()));
    }

    #[test]
    fn differing_fields_are_flagged_with_the_persisted_value() {
        let effective = ColumnFamilyConfig {
            periodic_compaction_interval: Duration::from_secs(86_400),
            ..ColumnFamilyConfig::default()
        };
        let requested = ColumnFamilyConfig {
            periodic_compaction_interval: Duration::from_secs(3_600),
            tombstone_density_trigger: 0.5,
            tombstone_density_min_entries: 4096,
            ..effective.clone()
        };
        let r = compare("data", &requested, &effective);
        let bad: Vec<_> = r.iter().filter(|f| f.mismatch()).collect();
        assert_eq!(
            bad.iter().map(|f| f.field).collect::<Vec<_>>(),
            [
                "periodic_compaction_secs",
                "tombstone_density_trigger",
                "tombstone_density_min_entries"
            ]
        );
        let periodic = bad[0];
        assert_eq!(periodic.requested, "3600");
        assert_eq!(periodic.effective, "86400");
        assert_eq!(periodic.effective_numeric, Some(86_400.0));
        assert_eq!(bad[1].effective_numeric, Some(0.0));
    }

    #[test]
    fn compression_compares_by_resolved_layout() {
        use ondadb::Compression::{Lz4, None as Raw, Zstd};
        let with = |compression, per_level: Vec<_>| ColumnFamilyConfig {
            compression,
            compression_per_level: per_level,
            ..ColumnFamilyConfig::default()
        };
        let field = |req: &ColumnFamilyConfig, eff: &ColumnFamilyConfig| {
            compare("data", req, eff)
                .into_iter()
                .find(|r| r.field == "compression")
                .unwrap()
        };
        // Same per-level behaviour, different spelling: not drift.
        let r = field(
            &with(Lz4, vec![Raw, Lz4, Zstd]),
            &with(Raw, vec![Raw, Lz4, Zstd, Zstd]),
        );
        assert!(!r.mismatch(), "{r:?}");
        assert_eq!(r.effective, "graduated");
        let r = field(&with(Zstd, vec![]), &with(Lz4, vec![Zstd]));
        assert!(!r.mismatch(), "{r:?}");
        // Different behaviour: drift, shown as knob values.
        let r = field(&with(Lz4, vec![Lz4, Lz4, Zstd]), &with(Lz4, vec![]));
        assert!(r.mismatch());
        assert_eq!(
            (r.requested.as_str(), r.effective.as_str()),
            ("lz4,lz4,zstd", "lz4")
        );
    }

    /// `tune` is set exactly for the rows ondaDB's `ColumnFamilyTuning`
    /// covers: changing a row's value shows up in `diff`'s tuning for an
    /// alterable row and in its create-only list otherwise.
    #[test]
    fn alterable_rows_match_ondadb() {
        let base = ColumnFamilyConfig {
            compression_per_level: Vec::new(),
            ..ColumnFamilyConfig::default()
        };
        for f in FIELDS {
            let mut m = base.clone();
            match f.name {
                "sync_mode" => m.sync_mode = SyncMode::Full,
                "compression" => m.compression = ondadb::Compression::Zstd,
                "periodic_compaction_secs" => {
                    m.periodic_compaction_interval = Duration::from_secs(60)
                }
                "prefix_delta_keys" => m.enable_prefix_delta_keys = !m.enable_prefix_delta_keys,
                "vlog_value_cache_bytes" => m.max_cached_vlog_value_bytes = 1 << 20,
                "tombstone_density_trigger" => m.tombstone_density_trigger = 0.5,
                "tombstone_density_min_entries" => m.tombstone_density_min_entries = 7,
                other => panic!("add {other} to this test"),
            }
            let (tuning, create_only) = ColumnFamilyTuning::diff(&base, &m);
            assert_eq!(f.alterable(), !tuning.is_empty(), "{}", f.name);
            assert_eq!(
                f.alterable(),
                create_only.is_empty(),
                "{}: {create_only:?}",
                f.name
            );
            let ours = tuning_for(&compare("data", &m, &base), &m);
            assert_eq!(ours.is_empty(), !f.alterable(), "{}", f.name);
        }
    }

    #[test]
    fn env_attribution_is_per_family() {
        let by_name = |n: &str| FIELDS.iter().find(|f| f.name == n).unwrap();
        let c = by_name("compression");
        assert_eq!(c.env_for("data"), Some("MAREKVS_COMPRESSION"));
        assert_eq!(c.env_for("meta"), None);
        let p = by_name("periodic_compaction_secs");
        assert_eq!(p.env_for("meta"), Some("MAREKVS_PERIODIC_COMPACTION_SECS"));
        assert_eq!(by_name("tombstone_density_trigger").env_for("meta"), None);
        assert_eq!(by_name("sync_mode").env_for("data"), None);
    }

    #[test]
    fn every_field_name_is_unique() {
        let mut names: Vec<_> = FIELDS.iter().map(|f| f.name).collect();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), FIELDS.len());
    }
}
