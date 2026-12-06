//! `MAREKVS_COMPRESSION`: the codec layout of the `data` column family.
//!
//! ondaDB resolves a family's codec per level: an empty
//! `compression_per_level` means `compression` at every level; otherwise
//! level N uses entry N and the last entry repeats for every deeper level
//! (`ColumnFamilyConfig::compression_for_level`). Flushes write L0, so entry 0
//! is also the flush codec. Blocks and vlog frames carry their own codec byte,
//! so tables written under different layouts coexist and read back the same.
//!
//! The knob, like every family setting, is applied only when the family is
//! created; [`super::cf_config`] reports the persisted layout and warns when
//! the environment asks for another one. The `meta` family is always uniform
//! LZ4.
//!
//! | Value | `compression` | `compression_per_level` |
//! |---|---|---|
//! | unset, empty, `lz4` | `Lz4` | `[]` |
//! | `graduated` | `Lz4` | `[None, Lz4, Zstd]` (ondaDB's default layout) |
//! | `zstd` | `Zstd` | `[]` |
//! | `none` | `None` | `[]` |
//! | a comma list such as `lz4,lz4,zstd` | `Lz4` | the list |

use std::fmt;

use ondadb::{ColumnFamilyConfig, Compression};

/// The environment variable that selects the `data` family's layout.
pub const ENV: &str = "MAREKVS_COMPRESSION";

/// ondaDB's default per-level list since 0.10: L0 raw, L1 LZ4, L2+ Zstd.
const GRADUATED: [Compression; 3] = [Compression::None, Compression::Lz4, Compression::Zstd];

/// A codec layout in canonical form, so that two spellings of the same
/// behaviour compare and print equal: trailing repeats of the last entry are
/// dropped (they change nothing), a one-entry list becomes the uniform form,
/// and a list form always carries `Lz4` as its (unreachable) uniform codec.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompressionLayout {
    pub compression: Compression,
    pub per_level: Vec<Compression>,
}

impl Default for CompressionLayout {
    /// Uniform LZ4: what every marekvs release before the knob persisted.
    fn default() -> Self {
        Self::uniform(Compression::Lz4)
    }
}

impl CompressionLayout {
    pub fn uniform(codec: Compression) -> Self {
        CompressionLayout {
            compression: codec,
            per_level: Vec::new(),
        }
    }

    /// Canonicalise `(compression, per_level)` as ondaDB would resolve it.
    pub fn new(compression: Compression, mut per_level: Vec<Compression>) -> Self {
        while per_level.len() > 1
            && per_level[per_level.len() - 1] == per_level[per_level.len() - 2]
        {
            per_level.pop();
        }
        match per_level.as_slice() {
            [] => Self::uniform(compression),
            [only] => Self::uniform(*only),
            _ => CompressionLayout {
                compression: Compression::Lz4,
                per_level,
            },
        }
    }

    /// The layout a family config resolves to.
    pub fn of(config: &ColumnFamilyConfig) -> Self {
        Self::new(config.compression, config.compression_per_level.clone())
    }

    /// Parse a knob value. Unknown values are an error, never a fallback: a
    /// typo must not silently pick LZ4.
    pub fn parse(raw: &str) -> anyhow::Result<Self> {
        let value = raw.trim().to_ascii_lowercase();
        if value.is_empty() {
            return Ok(Self::default());
        }
        if value == "graduated" {
            return Ok(Self::new(Compression::Lz4, GRADUATED.to_vec()));
        }
        let mut list = Vec::new();
        for name in value.split(',') {
            list.push(match name.trim() {
                "none" => Compression::None,
                "lz4" => Compression::Lz4,
                "zstd" => Compression::Zstd,
                _ => anyhow::bail!(
                    "{ENV} must be `lz4`, `graduated`, `zstd`, `none`, or a comma-separated \
                     per-level list of `none`/`lz4`/`zstd` such as `lz4,lz4,zstd` (got {raw:?})"
                ),
            });
        }
        Ok(Self::new(Compression::Lz4, list))
    }

    /// Read [`ENV`]; unset means the default.
    pub fn from_env() -> anyhow::Result<Self> {
        match std::env::var(ENV) {
            Ok(v) => Self::parse(&v),
            Err(std::env::VarError::NotPresent) => Ok(Self::default()),
            Err(e) => anyhow::bail!("{ENV}: {e}"),
        }
    }

    /// Write this layout into a family config.
    pub fn apply(&self, config: &mut ColumnFamilyConfig) {
        config.compression = self.compression;
        config.compression_per_level = self.per_level.clone();
    }

    /// The codec ondaDB writes at `level` (L0 is also the flush codec).
    pub fn for_level(&self, level: usize) -> Compression {
        match self.per_level.as_slice() {
            [] => self.compression,
            v => v[level.min(v.len() - 1)],
        }
    }
}

impl fmt::Display for CompressionLayout {
    /// The canonical knob value: parsing it yields the same layout.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.per_level.as_slice() {
            [] => f.write_str(self.compression.as_str()),
            l if l == GRADUATED => f.write_str("graduated"),
            l => {
                let names: Vec<_> = l.iter().map(|c| c.as_str()).collect();
                f.write_str(&names.join(","))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use Compression::{Lz4, None as Raw, Zstd};

    fn layout(s: &str) -> CompressionLayout {
        CompressionLayout::parse(s).unwrap()
    }

    #[test]
    fn presets() {
        for (input, compression, per_level) in [
            ("", Lz4, vec![]),
            ("  ", Lz4, vec![]),
            ("lz4", Lz4, vec![]),
            ("LZ4", Lz4, vec![]),
            ("zstd", Zstd, vec![]),
            ("none", Raw, vec![]),
            ("graduated", Lz4, vec![Raw, Lz4, Zstd]),
            (" Graduated ", Lz4, vec![Raw, Lz4, Zstd]),
            ("lz4,lz4,zstd", Lz4, vec![Lz4, Lz4, Zstd]),
            ("none, lz4 ,zstd", Lz4, vec![Raw, Lz4, Zstd]),
        ] {
            assert_eq!(
                layout(input),
                CompressionLayout {
                    compression,
                    per_level
                },
                "{input:?}"
            );
        }
    }

    #[test]
    fn equivalent_spellings_canonicalise_to_one_form() {
        // A one-entry list is the uniform form, so both persist identically.
        assert_eq!(layout("zstd,zstd"), layout("zstd"));
        assert_eq!(layout("lz4,zstd,zstd,zstd"), layout("lz4,zstd"));
        assert_eq!(layout("none,lz4,zstd,zstd"), layout("graduated"));
    }

    #[test]
    fn display_round_trips() {
        for (input, shown) in [
            ("", "lz4"),
            ("zstd", "zstd"),
            ("none", "none"),
            ("graduated", "graduated"),
            ("none,lz4,zstd", "graduated"),
            ("lz4,lz4,zstd", "lz4,lz4,zstd"),
            ("zstd,zstd", "zstd"),
        ] {
            let l = layout(input);
            assert_eq!(l.to_string(), shown, "{input:?}");
            assert_eq!(layout(shown), l, "{shown:?} must parse back");
        }
    }

    #[test]
    fn bad_values() {
        for bad in [
            "lz5",
            "snappy",
            "deflate",
            "lz4fast",
            "lz4,,zstd",
            ",",
            "gradual",
        ] {
            let err = CompressionLayout::parse(bad).unwrap_err().to_string();
            assert!(
                err.contains(ENV) && err.contains("graduated"),
                "{bad:?}: {err}"
            );
        }
    }

    #[test]
    fn levels_resolve_like_ondadb() {
        let mut config = ColumnFamilyConfig::default();
        for input in ["lz4", "graduated", "lz4,lz4,zstd", "zstd", "none"] {
            let l = layout(input);
            l.apply(&mut config);
            assert_eq!(CompressionLayout::of(&config), l, "{input:?}");
            for level in 0..8u32 {
                assert_eq!(
                    l.for_level(level as usize),
                    config.compression_for_level(level),
                    "{input:?} L{level}"
                );
            }
        }
    }

    #[test]
    fn persisted_list_ignores_the_unreachable_uniform_codec() {
        // ondaDB's own default config: `compression: None` with the graduated
        // list. The list wins, so it reads as `graduated`.
        assert_eq!(
            CompressionLayout::of(&ColumnFamilyConfig::default()).to_string(),
            "graduated"
        );
    }
}
