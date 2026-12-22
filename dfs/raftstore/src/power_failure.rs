//! Power failures for tests: a copy of a database's files whose write-ahead
//! log ends somewhere after the last sync. RocksDB hands each write to the
//! operating system at once, so the length of the file after a write says
//! where that write ends.

use rocksdb::DB;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, Mutex};

/// The length of each open database's write-ahead log at its last sync.
static SYNCED: LazyLock<Mutex<HashMap<PathBuf, u64>>> = LazyLock::new(Default::default);

/// Opens a database whose files `copy_cut` can copy while it is open: nothing
/// rewrites them in the background.
pub(crate) fn open(dir: &Path) -> DB {
    let mut options = rocksdb::Options::default();
    options.create_if_missing(true);
    options.set_disable_auto_compactions(true);
    options.set_level_zero_slowdown_writes_trigger(1_000);
    options.set_level_zero_stop_writes_trigger(1_000);
    DB::open(&options, dir).unwrap()
}

pub(crate) fn wal(dir: &Path) -> PathBuf {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == "log"))
        .max()
        .expect("a write-ahead log")
}

pub(crate) fn wal_len(dir: &Path) -> u64 {
    std::fs::metadata(wal(dir)).unwrap().len()
}

/// Called after each synced write.
pub(crate) fn synced(db: &DB) {
    let dir = db.path().to_path_buf();
    let len = wal_len(&dir);
    SYNCED.lock().unwrap().insert(dir, len);
}

/// Bytes of the write-ahead log of the database in `dir` that a power failure
/// keeps for certain.
pub(crate) fn synced_len(dir: &Path) -> u64 {
    SYNCED.lock().unwrap().get(dir).copied().unwrap_or(0)
}

/// Copies the database in `from` to the new directory `to`, with the
/// write-ahead log cut at `end`.
pub(crate) fn copy_cut(from: &Path, to: &Path, end: u64) {
    let log = wal(from);
    std::fs::create_dir(to).unwrap();
    for file in std::fs::read_dir(from).unwrap() {
        let file = file.unwrap();
        match std::fs::copy(file.path(), to.join(file.file_name())) {
            Ok(_) => {}
            // RocksDB deletes files it no longer needs in the background.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => panic!("{e}"),
        }
    }
    std::fs::OpenOptions::new()
        .write(true)
        .open(to.join(log.file_name().unwrap()))
        .unwrap()
        .set_len(end)
        .unwrap();
}
