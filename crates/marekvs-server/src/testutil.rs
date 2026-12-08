//! Test helpers shared by the server's unit tests.

use std::sync::Arc;

use marekvs_engine::store::{Store, StoreConfig};
use marekvs_engine::Engine;

/// Removes the engine's data directory when dropped.
pub struct TestDir(std::path::PathBuf);

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A single-node engine over a fresh temporary directory.
pub fn test_engine(tag: &str) -> (Arc<Engine>, TestDir) {
    let dir = std::env::temp_dir().join(format!(
        "marekvs-server-test-{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let store = Store::open(&StoreConfig {
        data_dir: dir.to_string_lossy().into_owned(),
        node_id: 7,
        shard_threads: 2,
        ..StoreConfig::default()
    })
    .unwrap();
    (Engine::new(store), TestDir(dir))
}
