//! Requested versus effective column-family configuration.
//!
//! ondaDB persists a column family's [`ColumnFamilyConfig`] in the manifest
//! when the family is created and restores it from there on every later
//! open; it has no API to change it afterwards (`create_column_family` on an
//! existing name is `Exists`, and `Options` has no per-family override). So
//! every field marekvs derives from the environment — the periodic interval,
//! prefix-delta keys, the vlog value cache, the tombstone-density trigger —
//! takes effect only on a data directory created with it. Changing the
//! variable on an existing node and restarting silently does nothing.
//!
//! This module makes that visible. [`reconcile`] runs once per family at open:
//! it reads back the persisted config, compares each create-only field with
//! what the environment asked for, logs what is actually in force, and warns
//! once per field that differs. The resulting [`FieldReport`]s are kept on the
//! `Store` and feed INFO (`# Storage`) and the `marekvs_db_cf_config` /
//! `marekvs_db_cf_config_mismatch` gauges, so the number an operator reads is
//! always the persisted one, never the environment's.
//!
//! To report a new create-only field (compression in plan 07, anything else
//! later), add one row to [`CREATE_ONLY_FIELDS`]; logging, INFO and metrics
//! pick it up.
//!
//! **Reconcile hook.** Once ondaDB gains an API to alter the safe-to-change
//! maintenance fields of an existing family (the upstream request
//! `ondadb:docs/requests/2026-12-06-alter-column-family-config.md`),
//! [`reconcile`] is where marekvs calls it: for each mismatching field marked
//! [`CfField::alterable`], apply the requested value, re-read the config, and
//! log the change at `info` instead of warning.

use ondadb::{ColumnFamilyConfig, SyncMode, DB};

/// One create-only field of [`ColumnFamilyConfig`] that marekvs sets.
pub struct CfField {
    /// Stable field name, used as the INFO key suffix and the metric label.
    pub name: &'static str,
    /// The variable that requests it, or `None` when marekvs fixes the value
    /// in code (it is still reported: a directory created by an older
    /// binary can persist a different one).
    pub env: Option<&'static str>,
    /// Human-readable rendering for logs and INFO.
    pub display: fn(&ColumnFamilyConfig) -> String,
    /// Numeric rendering for the `marekvs_db_cf_config` gauge; `None` for a
    /// field without a natural number (it still gets a mismatch gauge).
    pub numeric: Option<fn(&ColumnFamilyConfig) -> f64>,
    /// True for fields the planned ondaDB alter API is expected to allow
    /// changing on a live family (maintenance knobs that change no stored
    /// bytes). Unused until that API exists; see the module docs.
    pub alterable: bool,
}

fn sync_mode_name(m: SyncMode) -> String {
    format!("{m:?}").to_lowercase()
}

/// Every create-only field marekvs sets, in report order.
pub const CREATE_ONLY_FIELDS: &[CfField] = &[
    CfField {
        name: "sync_mode",
        env: None,
        display: |c| sync_mode_name(c.sync_mode),
        numeric: None,
        alterable: false,
    },
    CfField {
        name: "compression",
        env: None,
        display: |c| {
            if c.compression_per_level.is_empty() {
                c.compression.as_str().to_string()
            } else {
                c.compression_per_level
                    .iter()
                    .map(|c| c.as_str())
                    .collect::<Vec<_>>()
                    .join(",")
            }
        },
        numeric: None,
        alterable: false,
    },
    CfField {
        name: "periodic_compaction_secs",
        env: Some("MAREKVS_PERIODIC_COMPACTION_SECS"),
        display: |c| c.periodic_compaction_interval.as_secs().to_string(),
        numeric: Some(|c| c.periodic_compaction_interval.as_secs_f64()),
        alterable: true,
    },
    CfField {
        name: "prefix_delta_keys",
        env: Some("MAREKVS_PREFIX_DELTA_KEYS"),
        display: |c| u8::from(c.enable_prefix_delta_keys).to_string(),
        numeric: Some(|c| f64::from(u8::from(c.enable_prefix_delta_keys))),
        alterable: false,
    },
    CfField {
        name: "vlog_value_cache_bytes",
        env: Some("MAREKVS_VLOG_VALUE_CACHE_BYTES"),
        display: |c| c.max_cached_vlog_value_bytes.to_string(),
        numeric: Some(|c| c.max_cached_vlog_value_bytes as f64),
        alterable: false,
    },
    CfField {
        name: "tombstone_density_trigger",
        env: Some("MAREKVS_TOMBSTONE_DENSITY_TRIGGER"),
        display: |c| c.tombstone_density_trigger.to_string(),
        numeric: Some(|c| c.tombstone_density_trigger),
        alterable: true,
    },
    CfField {
        name: "tombstone_density_min_entries",
        env: Some("MAREKVS_TOMBSTONE_DENSITY_MIN_ENTRIES"),
        display: |c| c.tombstone_density_min_entries.to_string(),
        numeric: Some(|c| c.tombstone_density_min_entries as f64),
        alterable: true,
    },
];

/// One field of one family: what was requested and what is in force.
#[derive(Debug, Clone, PartialEq)]
pub struct FieldReport {
    pub family: &'static str,
    pub field: &'static str,
    pub env: Option<&'static str>,
    pub requested: String,
    /// The persisted value — the one the engine actually uses.
    pub effective: String,
    pub effective_numeric: Option<f64>,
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
    CREATE_ONLY_FIELDS
        .iter()
        .map(|f| FieldReport {
            family,
            field: f.name,
            env: f.env,
            requested: (f.display)(requested),
            effective: (f.display)(effective),
            effective_numeric: f.numeric.map(|n| n(effective)),
        })
        .collect()
}

/// Read back the persisted config of `family`, report it, and warn once per
/// create-only field that differs from `requested`. This is the hook where a
/// future ondaDB alter API is applied (module docs).
pub fn reconcile(
    db: &DB,
    family: &'static str,
    requested: &ColumnFamilyConfig,
) -> anyhow::Result<Vec<FieldReport>> {
    let effective = db
        .column_family_config(family)
        .map_err(|e| anyhow::anyhow!("reading back the {family} column family config: {e:?}"))?;
    let report = compare(family, requested, &effective);
    for r in report.iter().filter(|r| r.mismatch()) {
        let source = r.env.unwrap_or("this marekvs build");
        tracing::warn!(
            family = r.family,
            field = r.field,
            requested = %r.requested,
            in_effect = %r.effective,
            "{source} asks for {}={} but the {} column family persisted {} when it was \
             created; ondaDB cannot change an existing family's config, so {} stays in \
             effect. Rebuild the data directory to apply the new value.",
            r.field,
            r.requested,
            r.family,
            r.effective,
            r.effective,
        );
    }
    tracing::info!(
        family,
        config = %summary(&report),
        "ondaDB column-family config in effect"
    );
    Ok(report)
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
        assert_eq!(r.len(), CREATE_ONLY_FIELDS.len());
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
    fn every_field_name_is_unique() {
        let mut names: Vec<_> = CREATE_ONLY_FIELDS.iter().map(|f| f.name).collect();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), CREATE_ONLY_FIELDS.len());
    }
}
