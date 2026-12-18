use crate::fence::{sync_parent, Fence};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, RwLock};
use tokio::sync::Notify;

/// Per-shard epoch fences backed by Verus-verified [`Fence`] instances.
///
/// Each shard has its own independent Raft election history, so Raft terms are
/// comparable only within the same shard. Each shard's highest seen term is
/// persisted at `<storage>/.state/shards/<hex(shard_id)>.term`.
///
/// Only [`ShardFences::advance`] (called from the trusted Master heartbeat
/// loop) creates or raises a shard's fence; client data RPCs never allocate
/// map entries or disk files for unknown shard IDs.
pub(crate) struct ShardFences {
    shards_dir: PathBuf,
    shards: RwLock<HashMap<String, Arc<Fence>>>,
    shard_added: Notify,
}

impl ShardFences {
    pub(crate) fn open(storage_dir: PathBuf) -> std::io::Result<Self> {
        let state_dir = storage_dir.join(".state");
        let shards_dir = state_dir.join("shards");
        let mut shards = HashMap::new();

        match std::fs::read_dir(&shards_dir) {
            Ok(entries) => {
                for entry in entries {
                    let entry = entry?;
                    let path = entry.path();
                    match path.extension().and_then(|e| e.to_str()) {
                        Some("term") => {}
                        // Left by a store interrupted before its rename.
                        Some("tmp") => continue,
                        _ => {
                            return Err(std::io::Error::new(
                                std::io::ErrorKind::InvalidData,
                                format!(
                                    "unexpected file in shard fence directory: {}",
                                    path.display()
                                ),
                            ))
                        }
                    }
                    let stem = path.file_stem().and_then(|s| s.to_str()).ok_or_else(|| {
                        std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            format!("invalid shard fence file name: {}", path.display()),
                        )
                    })?;
                    let raw = decode_hex(stem).map_err(|e| {
                        std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            format!("{}: {}", path.display(), e),
                        )
                    })?;
                    let shard_id = String::from_utf8(raw).map_err(|e| {
                        std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            format!("{}: {}", path.display(), e),
                        )
                    })?;
                    if shard_id.is_empty() {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            format!("{}: empty shard id", path.display()),
                        ));
                    }
                    let fence = Fence::open(path)?;
                    shards.insert(shard_id, Arc::new(fence));
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                std::fs::create_dir_all(&shards_dir)?;
                sync_parent(&shards_dir)?;
                sync_parent(&state_dir)?;
            }
            Err(e) => return Err(e),
        }

        Ok(Self {
            shards_dir,
            shards: RwLock::new(shards),
            shard_added: Notify::new(),
        })
    }

    pub(crate) fn get(&self, shard_id: &str) -> Option<Arc<Fence>> {
        self.shards
            .read()
            .expect("RwLock poisoned")
            .get(shard_id)
            .cloned()
    }

    pub(crate) fn current(&self, shard_id: &str) -> u64 {
        self.get(shard_id).map(|f| f.current()).unwrap_or(0)
    }

    /// Raises `shard_id`'s fence term to `term`, from a Master's heartbeat
    /// response, once writes admitted under the old term finish locally.
    pub(crate) async fn advance(&self, shard_id: &str, term: u64) -> u64 {
        if shard_id.is_empty() || term == 0 {
            return self.current(shard_id);
        }
        let fence = self.get_or_create_for_master(shard_id);
        fence.advance(term).await
    }

    /// Waits until `shard_id`'s fence term is at least `term`, for at most
    /// `timeout`. Does not create a fence for an unseen shard.
    pub(crate) async fn wait_for(
        &self,
        shard_id: &str,
        term: u64,
        timeout: std::time::Duration,
    ) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if let Some(fence) = self.get(shard_id) {
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                return fence.wait_for(term, remaining).await;
            }
            let notified = self.shard_added.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(fence) = self.get(shard_id) {
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                return fence.wait_for(term, remaining).await;
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                return self.current(shard_id) >= term;
            }
        }
    }

    fn get_or_create_for_master(&self, shard_id: &str) -> Arc<Fence> {
        debug_assert!(!shard_id.is_empty());
        if let Some(fence) = self
            .shards
            .read()
            .expect("RwLock poisoned")
            .get(shard_id)
            .cloned()
        {
            return fence;
        }
        let mut shards = self.shards.write().expect("RwLock poisoned");
        if let Some(fence) = shards.get(shard_id).cloned() {
            return fence;
        }
        let term_file = self
            .shards_dir
            .join(format!("{}.term", encode_hex(shard_id.as_bytes())));
        let fence = Arc::new(Fence::open(term_file.clone()).unwrap_or_else(|e| {
            eprintln!(
                "fatal: cannot open shard fence {}: {}",
                term_file.display(),
                e
            );
            std::process::abort();
        }));
        shards.insert(shard_id.to_string(), Arc::clone(&fence));
        drop(shards);
        self.shard_added.notify_waiters();
        fence
    }
}

impl std::fmt::Debug for ShardFences {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let shards = self.shards.read().expect("RwLock poisoned");
        let per_shard: HashMap<&str, u64> = shards
            .iter()
            .map(|(k, v)| (k.as_str(), v.current()))
            .collect();
        f.debug_struct("ShardFences")
            .field("shards", &per_shard)
            .finish()
    }
}

fn encode_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

/// Decodes the file name `encode_hex` makes, and only that: lowercase digits.
/// Accepting another spelling of the same bytes (uppercase) would let two
/// files hold terms of one shard.
fn decode_hex(s: &str) -> Result<Vec<u8>, &'static str> {
    let (pairs, rem) = s.as_bytes().as_chunks::<2>();
    if !rem.is_empty() {
        return Err("odd hex length");
    }
    let mut out = Vec::with_capacity(pairs.len());
    for &[hi, lo] in pairs {
        let hi = from_hex_digit(hi)?;
        let lo = from_hex_digit(lo)?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

fn from_hex_digit(b: u8) -> Result<u8, &'static str> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        _ => Err("not a lowercase hex digit"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn open_with(files: &[(&str, &str)]) -> std::io::Result<ShardFences> {
        let dir = tempfile::tempdir().unwrap();
        let shards = dir.path().join(".state/shards");
        std::fs::create_dir_all(&shards).unwrap();
        for (name, content) in files {
            std::fs::write(shards.join(name), content).unwrap();
        }
        ShardFences::open(dir.path().to_path_buf())
    }

    #[test]
    fn only_the_canonical_file_name_of_a_shard_is_accepted() {
        let canonical = encode_hex(b"shard-1");
        assert_eq!(canonical, "73686172642d31");
        let fences = open_with(&[(&format!("{canonical}.term"), "7")]).unwrap();
        assert_eq!(fences.current("shard-1"), 7);

        // Another spelling of the same shard id: two files could hold
        // different terms of one shard, and either would win.
        let upper = canonical.to_uppercase();
        assert!(open_with(&[(&format!("{upper}.term"), "3")]).is_err());
        assert!(open_with(&[
            (&format!("{canonical}.term"), "7"),
            (&format!("{upper}.term"), "3"),
        ])
        .is_err());
    }

    #[test]
    fn an_unexpected_file_is_an_error_and_a_leftover_temporary_is_not() {
        let canonical = encode_hex(b"shard-1");
        assert!(open_with(&[("notes.txt", "")]).is_err());
        assert!(open_with(&[("zz.term", "1")]).is_err());
        let fences = open_with(&[
            (&format!("{canonical}.term"), "7"),
            (&format!("{canonical}.tmp"), "8"),
        ])
        .unwrap();
        assert_eq!(fences.current("shard-1"), 7);
    }
}
