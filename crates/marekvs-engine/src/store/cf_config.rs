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
//! writes no catalog edit.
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

/// Read back the persisted config of `family`, apply every alterable field
/// the environment changed, and warn about the rest (module docs).
pub fn reconcile(
    db: &DB,
    cf: &Arc<ColumnFamily>,
    family: &'static str,
    requested: &ColumnFamilyConfig,
) -> anyhow::Result<Vec<FieldReport>> {
    let before = db
        .column_family_config(family)
        .map_err(|e| anyhow::anyhow!("reading back the {family} column family config: {e:?}"))?;
    let mut effective = before.clone();
    let tuning = tuning_for(&compare(family, requested, &before), requested);
    if !tuning.is_empty() {
        effective = match db.alter_column_family(cf, tuning.clone()) {
            Ok(cfg) => cfg,
            // A refused prefix-delta switch (its capability is not held)
            // must not hold back the other fields: apply them one by one.
            Err(OndaError::InvalidArgs(why)) => {
                tracing::warn!(family, %why, "column-family alter refused; applying fields one at a time");
                alter_each(db, cf, family, requested, &before)?
            }
            Err(e @ (OndaError::ReadOnly(_) | OndaError::NotFound)) => {
                tracing::warn!(family, error = ?e, "cannot alter the column family config; the persisted values stay in effect");
                before.clone()
            }
            Err(e) => anyhow::bail!("altering the {family} column family config: {e:?}"),
        };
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
        tracing::warn!(
            family = r.family,
            field = r.field,
            requested = %r.requested,
            in_effect = %r.effective,
            "{source} asks for {}={} but the {} column family keeps {}: ondaDB cannot \
             change it on an existing family (or refused the change). Rebuild the data \
             directory to apply the new value.",
            r.field,
            r.requested,
            r.family,
            r.effective,
        );
    }
    // Create-only settings marekvs does not set itself (ondaDB defaults that
    // differ from the ones the directory was created with). Reported, not
    // changed: this build never asked for them explicitly.
    let (_, create_only) = ColumnFamilyTuning::diff(&effective, requested);
    for name in create_only {
        if FIELDS.iter().any(|f| f.name == name) {
            continue;
        }
        tracing::warn!(
            family,
            field = name,
            "the {family} column family persisted a {name} other than this build's \
             default; ondaDB cannot change it on an existing family, so the persisted \
             value stays in effect"
        );
        report.push(FieldReport {
            family,
            field: name,
            env: None,
            requested: "default".into(),
            effective: "persisted".into(),
            effective_numeric: None,
            altered_from: None,
        });
    }
    tracing::info!(
        family,
        config = %summary(&report),
        "ondaDB column-family config in effect"
    );
    Ok(report)
}

/// Apply each mismatching alterable field in its own call, skipping the ones
/// ondaDB refuses. Returns the resulting config.
fn alter_each(
    db: &DB,
    cf: &Arc<ColumnFamily>,
    family: &'static str,
    requested: &ColumnFamilyConfig,
    before: &ColumnFamilyConfig,
) -> anyhow::Result<ColumnFamilyConfig> {
    let mut current = before.clone();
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
            Ok(cfg) => current = cfg,
            Err(OndaError::InvalidArgs(why)) => {
                tracing::warn!(family, field = r.field, %why, "ondaDB refused the change");
            }
            Err(e) => anyhow::bail!("altering the {family} column family's {}: {e:?}", r.field),
        }
    }
    Ok(current)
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
