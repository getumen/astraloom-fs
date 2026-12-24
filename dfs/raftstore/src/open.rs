use anyhow::{Context, Result};
use rocksdb::DB;
use std::path::Path;
use std::time::{Duration, Instant};

/// How long to wait for a process that is about to end.
const WAIT: Duration = Duration::from_secs(10);

/// Opens the database. A new process may start before the old one has ended,
/// as when a pod is deleted by force: it waits for the lock then.
pub fn open_db(path: impl AsRef<Path>) -> Result<DB> {
    open_within(path.as_ref(), WAIT)
}

fn open_within(path: &Path, wait: Duration) -> Result<DB> {
    let started = Instant::now();
    loop {
        match DB::open_default(path) {
            Ok(db) => return Ok(db),
            Err(e) if is_locked(&e) && started.elapsed() < wait => {
                tracing::warn!("{} is in use, waiting: {e}", path.display());
                std::thread::sleep(Duration::from_millis(200));
            }
            Err(e) => return Err(e).with_context(|| format!("opening {}", path.display())),
        }
    }
}

/// RocksDB has no code of its own for this. Both messages, for a lock of
/// another process and of this one, name the file.
fn is_locked(e: &rocksdb::Error) -> bool {
    e.kind() == rocksdb::ErrorKind::IOError && e.to_string().contains("/LOCK: ")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Runs this test again as the process that has the database.
    const HELD: &str = "OPEN_DB_TEST_HOLDS";

    #[test]
    fn the_database_of_a_process_that_ends_is_waited_for() {
        if let Some(path) = std::env::var_os(HELD) {
            let _db = DB::open_default(&path).unwrap();
            std::fs::write(Path::new(&path).join("held"), "").unwrap();
            std::thread::sleep(Duration::from_secs(2));
            // As if killed: nothing is closed.
            std::process::exit(0);
        }
        let dir = tempfile::tempdir().unwrap();
        let test = "open::tests::the_database_of_a_process_that_ends_is_waited_for";
        let mut holder = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", test])
            .env(HELD, dir.path())
            .spawn()
            .unwrap();
        while !dir.path().join("held").exists() {
            assert!(holder.try_wait().unwrap().is_none());
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(open_within(dir.path(), Duration::ZERO).is_err());
        let _db = open_db(dir.path()).unwrap();
        holder.wait().unwrap();
        // Nor for ever: this process has it now.
        assert!(open_within(dir.path(), Duration::from_millis(300)).is_err());
    }

    #[test]
    fn another_fault_is_not_waited_for() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("file");
        std::fs::write(&file, "").unwrap();
        let started = Instant::now();
        assert!(open_db(file).is_err());
        assert!(started.elapsed() < WAIT / 2);
    }
}
