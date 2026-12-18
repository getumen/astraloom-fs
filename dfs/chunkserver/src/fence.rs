use crate::epoch::{classify, Admission, Epoch};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
#[cfg(test)]
use std::sync::Mutex;
use tokio::sync::{Notify, OwnedRwLockReadGuard, RwLock};
use vstd::prelude::*;

verus! {
// Trusted boundary: Tokio supplies mutual exclusion and the read guard keeps
// the snapshot stable until the guard is dropped, including after transfer to
// a blocking task. These external bodies are NOT verified by Verus.
#[verifier::external_body]
pub(crate) struct Fence {
    gate: Arc<RwLock<()>>,
    epoch: Epoch,
    /// Where the highest term is stored, so that a restart does not forget
    /// it and admit a write from a leader it had already fenced off.
    term_file: PathBuf,
    /// Woken when the term advances, for requests waiting for a term.
    advanced: Notify,
}

/// Why a request was not admitted, with the term known when it was refused.
pub(crate) enum Refusal {
    /// Term 0, or below the known term: from a deposed leader.
    Stale(u64),
    /// Above the known term. Only a Master's response raises the term (a
    /// data RPC may come from any client), so the request must wait until
    /// the ChunkServer learns the term from a Master.
    Ahead(u64),
}

/// Whether `term` comes from a Master's response (a heartbeat). Nothing in
/// the proof establishes it, so verified code cannot call `Fence::advance`:
/// in particular the admission of data RPCs cannot raise the term. The
/// heartbeat loop, outside the proof, is its only caller.
pub uninterp spec fn from_master(term: u64) -> bool;

#[verifier::external_body]
pub(crate) struct Lease {
    _guard: OwnedRwLockReadGuard<()>,
    known: u64,
}

#[verifier::external_type_specification]
#[verifier::external_body]
#[allow(dead_code)]
pub struct ExIoError(std::io::Error);

#[verifier::external_type_specification]
#[verifier::external_body]
#[allow(dead_code)]
pub struct ExPathBuf(PathBuf);

/// The creation of a block: its data, and its hash file (the BLAKE3 the
/// ChunkServer computed of the data, and the outboard, see
/// `dfs_common::integrity`). Blocks are write-once: the write creates the
/// block or fails, it never replaces one, unless `replace` is set: the
/// restore of a corrupt copy with the bytes the Master recorded (the caller
/// checked that the existing copy fails `expected`, which `data` has).
#[verifier::external_body]
pub(crate) struct DiskWrite {
    path: PathBuf,
    hash_path: PathBuf,
    data: Vec<u8>,
    hashes: Vec<u8>,
    /// The BLAKE3 the writer sent, and the one computed of `data`.
    expected: [u8; 32],
    actual: [u8; 32],
    replace: bool,
    #[cfg(test)]
    queued: Option<Arc<Mutex<Option<tokio::sync::oneshot::Sender<()>>>>>,
}

pub(crate) enum WriteOutcome {
    Written,
    /// The data's BLAKE3 is not the one the writer sent.
    HashMismatch,
    /// The block exists (sealed): blocks are never rewritten.
    Exists,
    IoError(std::io::Error),
}

impl DiskWrite {
    // Trusted meaning: this write completed synchronously while lease was held.
    pub uninterp spec fn completed_under(&self, lease: &Lease, result: std::io::Result<()>) -> bool;

    #[verifier::external_body]
    pub(crate) fn new(path: PathBuf, hash_path: PathBuf, data: Vec<u8>, hashes: Vec<u8>, expected: [u8; 32], actual: [u8; 32], replace: bool) -> Self {
        Self { path, hash_path, data, hashes, expected, actual, replace, #[cfg(test)] queued: None }
    }

    // A successful or failed attempt performs no disk mutation outside a
    // valid lease. A hash mismatch performs no disk mutation at all.
    pub uninterp spec fn fenced_attempt(&self, fence: &Fence, term: u64, outcome: WriteOutcome) -> bool;

    #[cfg(test)]
    #[verifier::external_body]
    pub(crate) fn set_queued(&mut self, queued: Arc<Mutex<Option<tokio::sync::oneshot::Sender<()>>>>) {
        self.queued = Some(queued);
    }

    // Trusted synchronous I/O boundary: this function starts no detached writes.
    #[verifier::external_body]
    fn persist_guarded(&self, _lease: &Lease) -> (result: std::io::Result<()>)
        requires _lease.held()
        ensures self.completed_under(_lease, result)
    {
        self.persist_unfenced()
    }

    /// Creates the block: fails with `AlreadyExists`, changing nothing, if
    /// it exists. Both files are written and synced under temporary names;
    /// linking the data file to its name (which never replaces a file) is
    /// the step that creates the block, so of concurrent writes of one id
    /// exactly one succeeds, and only it then installs its hash file. A
    /// crash leaves temporary files, or a block without its hash file; the
    /// ChunkServer cleans up both at startup (`recover_storage`). With
    /// `replace`, the data file is renamed over the existing one instead.
    #[verifier::external_body]
    pub(crate) fn persist_unfenced(&self) -> std::io::Result<()> {
        let tmp_data = temporary(&self.path);
        let tmp_hashes = temporary(&self.hash_path);
        let result = (|| {
            write_synced(&tmp_data, &self.data)?;
            write_synced(&tmp_hashes, &self.hashes)?;
            if self.replace {
                std::fs::rename(&tmp_data, &self.path)?;
            } else {
                std::fs::hard_link(&tmp_data, &self.path)?;
            }
            std::fs::rename(&tmp_hashes, &self.hash_path)?;
            // A new file's name is in its directory: sync that too, or a power
            // failure can lose a block the pipeline already acknowledged.
            sync_parent(&self.path)?;
            if self.hash_path.parent() != self.path.parent() {
                sync_parent(&self.hash_path)?;
            }
            Ok(())
        })();
        let _ = std::fs::remove_file(&tmp_data);
        let _ = std::fs::remove_file(&tmp_hashes);
        result
    }
}

impl Lease {
    pub uninterp spec fn snapshot(&self) -> u64;
    pub uninterp spec fn holds(&self, fence: &Fence) -> bool;
    pub uninterp spec fn held(&self) -> bool;

    /// Run synchronous disk I/O while retaining ownership of the lease.
    pub(crate) fn persist(self, write: DiskWrite) -> (result: std::io::Result<()>)
        requires self.held()
        ensures write.completed_under(&self, result)
    {
        write.persist_guarded(&self)
    }

    #[verifier::external_body]
    fn snapshot_exec(&self) -> (known: u64)
        ensures known == self.snapshot()
    {
        self.known
    }

    #[verifier::external_body]
    fn release(self) { drop(self); }
}

impl Fence {
    /// Opens a fence backed by `term_file`, starting from the term it stored.
    /// A missing file is term 0; an unreadable or malformed one is an error,
    /// since starting from 0 would drop the fence.
    #[verifier::external_body]
    pub(crate) fn open(term_file: PathBuf) -> std::io::Result<Self> {
        let term = match std::fs::read_to_string(&term_file) {
            Ok(text) => text.trim().parse::<u64>().map_err(|e| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("{}: {}", term_file.display(), e),
                )
            })?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
            Err(e) => return Err(e),
        };
        Ok(Self {
            gate: Arc::new(RwLock::new(())),
            epoch: Epoch::starting_at(term),
            term_file,
            advanced: Notify::new(),
        })
    }

    #[verifier::external_body]
    pub(crate) fn current(&self) -> u64 { self.epoch.load() }

    /// Raises the term to `term`, a Master's term from its heartbeat
    /// response, once the writes admitted under the old term finish.
    #[verifier::external_body]
    pub(crate) async fn advance(&self, term: u64) -> u64
        requires from_master(term)
    {
        let known = self.epoch.load();
        if term <= known { return known; }
        let _guard = self.gate.write().await;
        let known = self.epoch.load();
        if term <= known { return known; }
        // The term is on disk before any write is admitted under it. A
        // ChunkServer that cannot store it cannot keep its fence across a
        // restart, so it stops rather than run unfenced.
        if let Err(e) = store_term(&self.term_file, term) {
            eprintln!("fatal: cannot store the fence term {} in {}: {}", term, self.term_file.display(), e);
            std::process::abort();
        }
        let old = self.epoch.observe(term);
        self.advanced.notify_waiters();
        old
    }

    /// Waits until the term is at least `term`, for at most `timeout`.
    /// Returns whether it is.
    #[verifier::external_body]
    pub(crate) async fn wait_for(&self, term: u64, timeout: std::time::Duration) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let advanced = self.advanced.notified();
            tokio::pin!(advanced);
            advanced.as_mut().enable();
            if self.epoch.load() >= term {
                return true;
            }
            if tokio::time::timeout_at(deadline, advanced).await.is_err() {
                return self.epoch.load() >= term;
            }
        }
    }

    #[verifier::external_body]
    async fn acquire(&self) -> (lease: Lease)
        ensures lease.holds(self), lease.held()
    {
        let guard = self.gate.clone().read_owned().await;
        let known = self.epoch.load();
        Lease { _guard: guard, known }
    }

    // Trusted runtime boundary: Tokio owns the lease inside the blocking task,
    // including if the awaiting RPC is cancelled. The hash comparison and I/O
    // are performed by ordinary Rust code below.
    #[verifier::external_body]
    async fn submit(&self, _term: u64, lease: Lease, write: DiskWrite) -> (outcome: WriteOutcome)
        requires lease.holds(self), lease.held(), _term != 0, _term == lease.snapshot()
        ensures write.fenced_attempt(self, _term, outcome)
    {
        if write.actual != write.expected {
            return WriteOutcome::HashMismatch;
        }
        #[cfg(test)]
        let queued = write.queued.clone();
        let task = tokio::task::spawn_blocking(move || lease.persist(write));
        #[cfg(test)]
        if let Some(queued) = queued {
            if let Some(notify) = queued.lock().unwrap().take() { let _ = notify.send(()); }
        }
        match task.await {
            Ok(Ok(())) => WriteOutcome::Written,
            Ok(Err(error)) if error.kind() == std::io::ErrorKind::AlreadyExists => WriteOutcome::Exists,
            Ok(Err(error)) => WriteOutcome::IoError(error),
            Err(error) => WriteOutcome::IoError(std::io::Error::other(error.to_string())),
        }
    }

    /// Admit the term and submit the actual write under the resulting lease.
    pub(crate) async fn admit_and_write(&self, term: u64, write: DiskWrite)
        -> (result: Result<WriteOutcome, Refusal>)
        ensures match result {
            Ok(outcome) => write.fenced_attempt(self, term, outcome),
            Err(Refusal::Stale(known)) => term == 0 || term < known,
            Err(Refusal::Ahead(known)) => term > known,
        }
    {
        match self.admit(term).await {
            Ok(lease) => Ok(self.submit(term, lease, write).await),
            Err(refusal) => Err(refusal),
        }
    }

    /// Admits a request of term `term`: a lease if the term is the known
    /// one. It never raises the term (it cannot call `advance`).
    pub(crate) async fn admit(&self, term: u64) -> (result: Result<Lease, Refusal>)
        ensures match result {
            Ok(lease) => lease.holds(self) && lease.held() && term != 0 && term == lease.snapshot(),
            Err(Refusal::Stale(known)) => term == 0 || term < known,
            Err(Refusal::Ahead(known)) => term > known,
        }
    {
        let lease = self.acquire().await;
        let known = lease.snapshot_exec();
        match classify(known, term) {
            Admission::Ahead => {
                lease.release();
                Err(Refusal::Ahead(known))
            }
            Admission::Stale => {
                lease.release();
                Err(Refusal::Stale(known))
            }
            Admission::Accept => Ok(lease),
        }
    }
}
}

/// Syncs the directory holding `path`, so that a file created or renamed in
/// it survives a power failure.
pub(crate) fn sync_parent(path: &Path) -> std::io::Result<()> {
    let dir = path.parent().unwrap_or_else(|| Path::new("."));
    std::fs::File::open(dir)?.sync_all()
}

/// A fresh temporary name beside `path` (unique in this process).
pub(crate) fn temporary(path: &Path) -> PathBuf {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(format!(".{}.{}.tmp", std::process::id(), n));
    path.with_file_name(name)
}

/// Writes `data` to a new file at `path` and syncs it.
pub(crate) fn write_synced(path: &Path, data: &[u8]) -> std::io::Result<()> {
    let mut file = std::fs::File::create(path)?;
    file.write_all(data)?;
    file.sync_all()
}

/// Replaces the stored term durably: a temporary file, synced, renamed over
/// the old one, and the directory synced.
fn store_term(term_file: &Path, term: u64) -> std::io::Result<()> {
    let tmp = term_file.with_extension("tmp");
    let mut file = std::fs::File::create(&tmp)?;
    file.write_all(term.to_string().as_bytes())?;
    file.sync_all()?;
    std::fs::rename(&tmp, term_file)?;
    sync_parent(term_file)
}

impl std::fmt::Debug for Fence {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Fence")
            .field("term", &self.current())
            .finish()
    }
}
