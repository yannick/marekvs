//! ondaDB 0.10 changed every on-disk identifier (yoloDB format epoch 1). A
//! data directory written by marekvs <= 0.3.6 is rebuilt on its first open;
//! it must come up with every record, tombstones included, and keep the old
//! directory as a backup unless told otherwise.

use std::path::Path;
use std::sync::Arc;

use marekvs_engine::store::format_upgrade::pre_upgrade_backup_bytes;
use marekvs_engine::store::{layout::DB_SUBDIR, Store, StoreConfig};
use ondadb::SyncMode;

fn open(dir: &Path) -> anyhow::Result<Arc<Store>> {
    Store::open(&StoreConfig {
        data_dir: dir.to_string_lossy().into_owned(),
        node_id: 3,
        shard_threads: 2,
        sync_mode: SyncMode::Full,
    })
}

/// A private copy of the frozen 0.9.1 data directory.
fn fixture() -> tempfile::TempDir {
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/onda09-data-dir/db");
    let dir = tempfile::tempdir().unwrap();
    copy_dir(&src, &dir.path().join(DB_SUBDIR));
    dir
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        if e.file_type().unwrap().is_dir() {
            copy_dir(&e.path(), &to.join(e.file_name()));
        } else {
            std::fs::copy(e.path(), to.join(e.file_name())).unwrap();
        }
    }
}

fn backups(dir: &Path) -> Vec<String> {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| n.contains("pre-yolo"))
        .collect()
}

fn assert_contents(store: &Store) {
    for i in 0..400u32 {
        let key = format!("upgrade:{i:04}");
        let got = store.db.get(&store.data, key.as_bytes());
        match i {
            0..=299 if i % 10 == 0 => assert!(
                matches!(got, Err(ondadb::OndaError::NotFound)),
                "{key} was deleted before the upgrade: {got:?}"
            ),
            0..=299 => assert_eq!(got.unwrap(), format!("v{i}").into_bytes(), "{key}"),
            300..=349 => assert_eq!(got.unwrap(), vec![b'x'; 2000], "{key}"),
            _ => assert_eq!(got.unwrap(), b"tail", "{key}"),
        }
    }
}

// One test: the knobs are process environment, so the cases must not run
// concurrently.
#[test]
fn a_0_3_6_data_directory_is_upgraded_with_every_record() {
    // `forbid` refuses to start and leaves the directory as it was.
    let dir = fixture();
    let before = std::fs::read(dir.path().join(DB_SUBDIR).join("MANIFEST")).unwrap();
    std::env::set_var("MAREKVS_FORMAT_UPGRADE", "forbid");
    assert!(
        open(dir.path()).is_err(),
        "forbid must refuse a 0.9 database"
    );
    assert_eq!(
        std::fs::read(dir.path().join(DB_SUBDIR).join("MANIFEST")).unwrap(),
        before
    );
    std::env::remove_var("MAREKVS_FORMAT_UPGRADE");

    // The default upgrades, keeps the old directory next to `db/`, and the
    // epoch of the store (kept in the meta family) survives.
    let store = open(dir.path()).unwrap();
    assert!(store.db.last_format_upgrade().is_some());
    assert!(!store.epoch_fresh, "the store epoch was minted again");
    let epoch = store.epoch;
    assert_contents(&store);
    // The report is kept for the metrics (plan 09).
    let info = store.format_upgrade.expect("the conversion is recorded");
    assert!(info.source_bytes > 0 && info.upgraded_bytes > 0, "{info:?}");
    assert!(info.tables > 0 && info.entries > 0, "{info:?}");
    assert_eq!(info.column_families, 2, "{info:?}");
    assert!(info.verify_scan && !info.resumed, "{info:?}");
    assert!(info.completed_unix_ms > 0);
    drop(store);
    assert_eq!(backups(dir.path()).len(), 1, "the 0.9 directory is kept");
    assert!(pre_upgrade_backup_bytes(dir.path()) > 0);
    assert_ne!(
        std::fs::read(dir.path().join(DB_SUBDIR).join("MANIFEST")).unwrap(),
        before
    );

    // A second open is an ordinary one.
    let store = open(dir.path()).unwrap();
    assert!(store.db.last_format_upgrade().is_none());
    assert_eq!(
        store.format_upgrade,
        Some(info),
        "the report outlives the open that converted"
    );
    assert_eq!(store.epoch, epoch);
    assert_contents(&store);
    drop(store);

    // Keep-backup off deletes the old directory once the new one has opened.
    let dir = fixture();
    std::env::set_var("MAREKVS_FORMAT_UPGRADE_KEEP_BACKUP", "0");
    let store = open(dir.path()).unwrap();
    std::env::remove_var("MAREKVS_FORMAT_UPGRADE_KEEP_BACKUP");
    assert_contents(&store);
    assert!(
        store.format_upgrade.is_some(),
        "recorded without a backup too"
    );
    drop(store);
    assert!(backups(dir.path()).is_empty());
    assert_eq!(pre_upgrade_backup_bytes(dir.path()), 0);
}
