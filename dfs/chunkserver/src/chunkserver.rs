use crate::copy_name;
use crate::dfs::chunk_server_service_server::ChunkServerService;
use crate::dfs::{ReadBlockRequest, ReadBlockResponse, WriteBlockRequest, WriteBlockResponse};
use std::fs;
use std::io::Read;
use std::path::PathBuf;
use tonic::{Request, Response, Status};
use tracing::Instrument;

use crate::fence::{DiskWrite, Refusal, WriteOutcome};
use crate::shard_fences::ShardFences;
use dfs_common::ids;
use dfs_common::integrity::{self, Hash};
use dfs_common::security::{ClusterTls, Role};
use dfs_common::sharding::ShardMap;
use lru::LruCache;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};

pub const MAX_GRPC_MESSAGE_SIZE: usize = 100 * 1024 * 1024;

/// Limit for connecting to the next server of a write's pipeline: past it
/// the server is skipped.
const FORWARD_CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(3);

/// The servers that wrote a block of a pipeline, from this one on.
struct Stored {
    /// The BLAKE3 each computed, this server's first.
    hashes: Vec<Vec<u8>>,
    /// The addresses of those after this server.
    downstream: Vec<String>,
}

/// Cached block data with metadata
#[derive(Clone, Debug)]
struct CachedBlock {
    data: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct MyChunkServer {
    storage_dir: PathBuf,
    cold_storage_dir: Option<PathBuf>, // None = tiering disabled
    config_server_addrs: Vec<String>,
    /// The Config Server that last answered the shard map, asked first.
    config_leader: Arc<Mutex<Option<String>>>,
    pub shard_map: Arc<Mutex<ShardMap>>,
    // LRU cache for frequently accessed blocks
    // Cache size is in number of blocks (not bytes)
    block_cache: Arc<Mutex<LruCache<String, CachedBlock>>>,
    /// This ChunkServer's identity for mutual TLS with the rest of the cluster.
    tls: ClusterTls,
    /// Corrupted block IDs detected by the scrubber, waiting to be reported to Master.
    pub pending_bad_blocks: Arc<Mutex<Vec<String>>>,
    /// Copies created on a Master's command, keyed by that Master's address,
    /// waiting to be reported in the next heartbeat to it.
    /// ENCODE_EC reports awaiting the next heartbeat, by Master address.
    pub pending_encode_reports:
        Arc<Mutex<std::collections::HashMap<String, Vec<crate::dfs::EcEncodeReport>>>>,
    /// VERIFY_EC reports awaiting the next heartbeat, by Master address.
    pub pending_verify_reports:
        Arc<Mutex<std::collections::HashMap<String, Vec<crate::dfs::EcVerifyReport>>>>,
    pub pending_replica_reports:
        Arc<Mutex<std::collections::HashMap<String, Vec<crate::dfs::ReplicaReport>>>>,
    /// Blocks deleted for each Master's DELETE commands, to confirm in the
    /// next heartbeat to that Master.
    pub pending_deleted_blocks: Arc<Mutex<std::collections::HashMap<String, Vec<String>>>>,
    /// Blocks each Master asked for (CHECK) that this server does not hold,
    /// to say so in the next heartbeat to that Master.
    pending_absent_blocks: Arc<Mutex<std::collections::HashMap<String, Vec<String>>>>,
    /// Blocks that passed each Master's VERIFY.
    pending_verified_blocks: Arc<Mutex<std::collections::HashMap<String, Vec<String>>>>,
    /// The address the Masters know this server by.
    advertise_addr: String,
    /// Taken (the one for the block's id) by every change to an existing
    /// block: a repair, a REPLICATE's restore, DELETE and MOVE_TO_COLD, so
    /// that, e.g., a repair cannot bring back a block a DELETE removed.
    block_locks: Arc<Vec<tokio::sync::Mutex<()>>>,
    /// Highest Raft term seen per shard. Used for epoch-based fencing
    /// to reject write/replicate/delete requests from stale (pre-partition) leaders.
    fences: Arc<ShardFences>,
    /// Signalled when a request carries a term above the known one, so that
    /// the heartbeat loop asks the Masters for their term at once.
    term_wanted: Arc<tokio::sync::Notify>,
    /// How long such a request waits for the term before it is refused.
    term_wait: std::time::Duration,
    #[cfg(test)]
    write_queued: Arc<Mutex<Option<tokio::sync::oneshot::Sender<()>>>>,
}

impl MyChunkServer {
    /// Raises the known term to a Master's term, from the Master's successful
    /// heartbeat response, once the writes admitted under the old term finish
    /// locally. Only a leader answers with success and its term: a follower's
    /// or candidate's term may be one no leader has, and would refuse the
    /// leader's writes. Only a Master's response may raise it: data RPCs
    /// come from clients, and a term they make up would fence off the real
    /// leader for good.
    pub async fn observe_master_term(&self, shard_id: &str, term: u64) -> u64 {
        if !dfs_common::ids::is_shard_id(shard_id) {
            tracing::warn!("Ignoring the term of invalid shard id {:?}", shard_id);
            return 0;
        }
        self.fences.advance(shard_id, term).await
    }

    pub fn new(
        storage_dir: PathBuf,
        cold_storage_dir: Option<PathBuf>,
        config_server_addrs: Vec<String>,
        tls: ClusterTls,
    ) -> Self {
        fs::create_dir_all(&storage_dir).expect("Failed to create storage directory");
        let fences = ShardFences::open(storage_dir.clone()).expect("Failed to open fence terms");
        if let Some(ref cold) = cold_storage_dir {
            fs::create_dir_all(cold).expect("Failed to create cold storage directory");
        }
        for dir in std::iter::once(&storage_dir).chain(cold_storage_dir.as_ref()) {
            recover_storage(dir).expect("Failed to recover the block files");
        }
        recover_names(&storage_dir, cold_storage_dir.as_deref())
            .expect("Failed to recover the names of the copies");

        // Filled from the Config Servers.
        let shard_map = Arc::new(Mutex::new(ShardMap::new()));

        // Initialize block cache with capacity for 100 blocks
        // This can be made configurable via environment variable
        let cache_capacity = std::env::var("BLOCK_CACHE_SIZE")
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .unwrap_or(100);

        let block_cache = Arc::new(Mutex::new(LruCache::new(
            NonZeroUsize::new(cache_capacity).unwrap(),
        )));

        tracing::info!(
            "Initialized block cache with capacity: {} blocks",
            cache_capacity
        );

        MyChunkServer {
            storage_dir,
            cold_storage_dir,
            config_server_addrs,
            config_leader: Arc::new(Mutex::new(None)),
            shard_map,
            block_cache,
            tls,
            pending_bad_blocks: Arc::new(Mutex::new(Vec::new())),
            pending_replica_reports: Arc::new(Mutex::new(std::collections::HashMap::new())),
            pending_deleted_blocks: Arc::new(Mutex::new(std::collections::HashMap::new())),
            pending_absent_blocks: Arc::new(Mutex::new(std::collections::HashMap::new())),
            pending_verified_blocks: Arc::new(Mutex::new(std::collections::HashMap::new())),
            advertise_addr: String::new(),
            block_locks: Arc::new((0..BLOCK_LOCKS).map(|_| Default::default()).collect()),
            pending_encode_reports: Arc::new(Mutex::new(std::collections::HashMap::new())),
            pending_verify_reports: Arc::new(Mutex::new(std::collections::HashMap::new())),
            fences: Arc::new(fences),
            term_wanted: Arc::new(tokio::sync::Notify::new()),
            term_wait: TERM_WAIT,
            #[cfg(test)]
            write_queued: Arc::new(Mutex::new(None)),
        }
    }

    /// Sets the address the Masters know this server by, so that it does not
    /// look for a good copy of a block on itself.
    pub fn advertised_as(mut self, addr: &str) -> Self {
        self.advertise_addr = addr.to_string();
        self
    }

    /// Signalled when a request waits for a term the Masters have not told
    /// this ChunkServer yet; the heartbeat loop then runs at once.
    pub fn term_wanted(&self) -> Arc<tokio::sync::Notify> {
        self.term_wanted.clone()
    }

    /// Sets how long a request with a term above the known one waits for a
    /// heartbeat to bring that term (TERM_WAIT by default).
    pub fn with_term_wait(mut self, wait: std::time::Duration) -> Self {
        self.term_wait = wait;
        self
    }

    async fn connect_endpoint(
        &self,
        addr: &str,
        server: Role,
    ) -> anyhow::Result<tonic::transport::Channel> {
        self.tls.connect(addr, server).await
    }

    pub fn tls(&self) -> &ClusterTls {
        &self.tls
    }

    pub fn get_storage_dir(&self) -> PathBuf {
        self.storage_dir.clone()
    }

    /// Returns the path to a block file, checking hot dir first then cold dir.
    fn block_path(&self, block_id: &str) -> PathBuf {
        debug_assert!(
            ids::is_block_id(block_id),
            "unchecked block id {:?}",
            block_id
        );
        let hot = self.storage_dir.join(block_id);
        if hot.exists() {
            return hot;
        }
        if let Some(ref cold) = self.cold_storage_dir {
            let cold_path = cold.join(block_id);
            if cold_path.exists() {
                return cold_path;
            }
        }
        hot // fallback — will produce NotFound naturally on read
    }

    /// Whether this server holds a copy of `block_id`, in either tier.
    fn holds(&self, block_id: &str) -> bool {
        self.storage_dir.join(block_id).exists()
            || self
                .cold_storage_dir
                .as_ref()
                .is_some_and(|cold| cold.join(block_id).exists())
    }

    /// The lock of `block_id` (see `block_locks`).
    fn block_lock(&self, block_id: &str) -> &tokio::sync::Mutex<()> {
        use std::hash::{Hash as _, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        block_id.hash(&mut hasher);
        &self.block_locks[(hasher.finish() % BLOCK_LOCKS as u64) as usize]
    }

    /// The hash file of a block (its BLAKE3 and outboard, see `hash_file`),
    /// in the hot dir or else the cold dir.
    fn hash_path(&self, block_id: &str) -> PathBuf {
        let name = format!("{}.b3", block_id);
        let hot = self.storage_dir.join(&name);
        match &self.cold_storage_dir {
            Some(cold) if !hot.exists() && cold.join(&name).exists() => cold.join(&name),
            _ => hot,
        }
    }

    /// Queues a report of a new block copy for the next heartbeat to `master`.
    pub fn queue_replica_report(&self, master: &str, report: crate::dfs::ReplicaReport) {
        self.pending_replica_reports
            .lock()
            .expect("Mutex poisoned")
            .entry(master.to_string())
            .or_default()
            .push(report);
    }

    /// Queues the report of a completed ENCODE_EC for the next heartbeat to
    /// `master`.
    pub fn queue_encode_report(&self, master: &str, report: crate::dfs::EcEncodeReport) {
        self.pending_encode_reports
            .lock()
            .expect("Mutex poisoned")
            .entry(master.to_string())
            .or_default()
            .push(report);
    }

    /// Takes the ENCODE_EC reports queued for `master`.
    pub fn take_encode_reports(&self, master: &str) -> Vec<crate::dfs::EcEncodeReport> {
        self.pending_encode_reports
            .lock()
            .expect("Mutex poisoned")
            .remove(master)
            .unwrap_or_default()
    }

    /// Queues the outcome of a VERIFY_EC for the next heartbeat to `master`.
    pub fn queue_verify_report(&self, master: &str, report: crate::dfs::EcVerifyReport) {
        self.pending_verify_reports
            .lock()
            .expect("Mutex poisoned")
            .entry(master.to_string())
            .or_default()
            .push(report);
    }

    /// Takes the VERIFY_EC reports queued for `master`.
    pub fn take_verify_reports(&self, master: &str) -> Vec<crate::dfs::EcVerifyReport> {
        self.pending_verify_reports
            .lock()
            .expect("Mutex poisoned")
            .remove(master)
            .unwrap_or_default()
    }

    /// Queues the confirmation that `block_id` was deleted for `master`.
    pub fn queue_deleted_block(&self, master: &str, block_id: String) {
        self.pending_deleted_blocks
            .lock()
            .expect("Mutex poisoned")
            .entry(master.to_string())
            .or_default()
            .push(block_id);
    }

    /// Takes the deletion confirmations queued for `master`.
    pub fn take_deleted_blocks(&self, master: &str) -> Vec<String> {
        self.pending_deleted_blocks
            .lock()
            .expect("Mutex poisoned")
            .remove(master)
            .unwrap_or_default()
    }

    /// CHECK: notes which of `block_ids`, listed on this server by `master`,
    /// it does not hold.
    pub fn check_held(&self, master: &str, block_ids: &[String]) {
        let absent: Vec<String> = block_ids
            .iter()
            .filter(|id| ids::is_block_id(id) && !self.holds(id))
            .cloned()
            .collect();
        if absent.is_empty() {
            return;
        }
        tracing::warn!("{} block(s) listed here are gone", absent.len());
        self.pending_absent_blocks
            .lock()
            .expect("Mutex poisoned")
            .entry(master.to_string())
            .or_default()
            .extend(absent);
    }

    /// Takes the blocks found absent for `master`.
    pub fn take_absent_blocks(&self, master: &str) -> Vec<String> {
        self.pending_absent_blocks
            .lock()
            .expect("Mutex poisoned")
            .remove(master)
            .unwrap_or_default()
    }

    /// Queues for `master` that the copy of `block_id` passed its VERIFY.
    pub fn queue_verified_block(&self, master: &str, block_id: String) {
        self.pending_verified_blocks
            .lock()
            .expect("Mutex poisoned")
            .entry(master.to_string())
            .or_default()
            .push(block_id);
    }

    /// Takes the blocks that passed `master`'s VERIFY.
    pub fn take_verified_blocks(&self, master: &str) -> Vec<String> {
        self.pending_verified_blocks
            .lock()
            .expect("Mutex poisoned")
            .remove(master)
            .unwrap_or_default()
    }

    /// Takes the reports queued for `master`.
    pub fn take_replica_reports(&self, master: &str) -> Vec<crate::dfs::ReplicaReport> {
        self.pending_replica_reports
            .lock()
            .expect("Mutex poisoned")
            .remove(master)
            .unwrap_or_default()
    }

    /// Deletes the local copy of a block (hot and cold tier, with its hash
    /// file) for a Master's DELETE command issued at `term`. Returns
    /// Ok(false), deleting nothing, if a newer Master term has been seen: an
    /// old leader's DELETE must not remove a copy a newer leader placed here.
    /// The deletion runs under a fence lease, like writes, so the known term
    /// cannot advance (and a newer leader's copy cannot be written) meanwhile.
    pub async fn delete_block(
        &self,
        shard_id: &str,
        term: u64,
        block_id: &str,
    ) -> std::io::Result<bool> {
        self.delete_copy(shard_id, term, block_id, None).await
    }

    /// Like `delete_block`, but with a `name` only the copy that has it: a
    /// newer one stays, and that is Ok(true), too (copy_name.rs).
    pub async fn delete_copy(
        &self,
        shard_id: &str,
        term: u64,
        block_id: &str,
        name: Option<u64>,
    ) -> std::io::Result<bool> {
        check_ids(shard_id, block_id).map_err(invalid_input)?;
        let Some(fence) = self.fences.get(shard_id) else {
            tracing::warn!(
                "Ignoring DELETE of block {} from unknown shard '{}' term {}",
                block_id,
                shard_id,
                term
            );
            return Ok(false);
        };
        let lease = match fence.admit(term).await {
            Ok(lease) => lease,
            Err(Refusal::Stale(known) | Refusal::Ahead(known)) => {
                tracing::warn!(
                    "Ignoring DELETE of block {} from shard '{}' term {} (known term {})",
                    block_id,
                    shard_id,
                    term,
                    known
                );
                return Ok(false);
            }
        };
        let _block = self.block_lock(block_id).lock().await;
        if let Some(name) = name {
            let held = copy_name::read(&self.storage_dir, block_id)?;
            if held != name {
                tracing::info!(
                    "A DELETE of copy {} of block {} does nothing to copy {}",
                    name,
                    block_id,
                    held
                );
                return Ok(true);
            }
        }
        if let Ok(mut cache) = self.block_cache.lock() {
            cache.pop(block_id);
        }
        let (names, id) = (self.storage_dir.clone(), block_id.to_string());
        let mut paths = vec![
            self.storage_dir.join(block_id),
            self.storage_dir.join(format!("{}.b3", block_id)),
        ];
        if let Some(cold) = &self.cold_storage_dir {
            paths.push(cold.join(block_id));
            paths.push(cold.join(format!("{}.b3", block_id)));
        }
        tokio::task::spawn_blocking(move || {
            let _lease = lease;
            for path in paths {
                match std::fs::remove_file(&path) {
                    Ok(()) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e),
                }
            }
            copy_name::remove(&names, &id)?;
            Ok(true)
        })
        .await
        .map_err(|e| std::io::Error::other(e.to_string()))?
    }

    /// Atomically moves a block (and its hash file) from hot to cold storage.
    pub async fn move_block_to_cold(&self, block_id: &str) -> std::io::Result<()> {
        ids::check_block_id(block_id).map_err(invalid_input)?;
        let cold_dir = self
            .cold_storage_dir
            .as_ref()
            .ok_or_else(|| std::io::Error::other("cold_storage_dir not configured"))?;
        let src = self.storage_dir.join(block_id);
        let src_meta = self.storage_dir.join(format!("{}.b3", block_id));
        let dst = cold_dir.join(block_id);
        let dst_meta = cold_dir.join(format!("{}.b3", block_id));
        let _block = self.block_lock(block_id).lock().await;
        tokio::task::spawn_blocking(move || {
            std::fs::rename(&src, &dst)?;
            if src_meta.exists() {
                std::fs::rename(&src_meta, &dst_meta)?;
            }
            // A rename is durable once both directories are synced.
            crate::fence::sync_parent(&dst)?;
            crate::fence::sync_parent(&src)?;
            Ok::<(), std::io::Error>(())
        })
        .await
        .map_err(|e| std::io::Error::other(e.to_string()))?
    }

    /// Fetches the shard map from the Config Server leader: the one that
    /// answered last first, then the others; a follower's "Not Leader|addr"
    /// refusal sends the request to the leader it names next.
    pub async fn refresh_shard_map(&self) -> Result<(), String> {
        let mut order: std::collections::VecDeque<String> = self
            .config_leader
            .lock()
            .unwrap()
            .iter()
            .chain(self.config_server_addrs.iter())
            .cloned()
            .collect();
        let mut tried = std::collections::HashSet::new();
        while let Some(config_addr) = order.pop_front() {
            if !tried.insert(config_addr.clone()) {
                continue;
            }
            let config_addr = &config_addr;
            use crate::dfs::config_service_client::ConfigServiceClient;
            match self.connect_endpoint(config_addr, Role::ConfigServer).await {
                Ok(channel) => {
                    let mut client = ConfigServiceClient::new(channel);
                    let request = tonic::Request::new(crate::dfs::FetchShardMapRequest {});
                    match client.fetch_shard_map(request).await {
                        Ok(response) => {
                            let resp = response.into_inner();
                            let num_shards = resp.shards.len();
                            let peers = resp
                                .shards
                                .into_iter()
                                .map(|(id, p)| (id, p.peers))
                                .collect();
                            let new_map = ShardMap::from_parts(
                                resp.range_starts.into_iter().collect(),
                                peers,
                            )
                            .map_err(|e| format!("Invalid shard map: {}", e))?;
                            let mut shard_map = self.shard_map.lock().unwrap();
                            *shard_map = new_map;
                            let num_masters = shard_map.get_all_masters().len();
                            tracing::debug!(
                                "Refreshed shard map: {} shards, {} total masters found",
                                num_shards,
                                num_masters
                            );
                            *self.config_leader.lock().unwrap() = Some(config_addr.clone());
                            return Ok(());
                        }
                        Err(e) => match not_leader_hint(&e) {
                            Some(leader) => {
                                tracing::debug!(
                                    "Config Server {} is not the leader; asking {}",
                                    config_addr,
                                    leader
                                );
                                order.push_front(leader);
                            }
                            None => tracing::warn!(
                                "Failed to fetch shard map from {}: {}",
                                config_addr,
                                e
                            ),
                        },
                    }
                }
                Err(e) => {
                    tracing::warn!("Failed to connect to config server {}: {}", config_addr, e)
                }
            }
        }
        Err("Failed to refresh shard map from any config server".to_string())
    }

    /// The hash file of `data`: its BLAKE3, then its outboard (the chaining
    /// value of each group, see `dfs_common::integrity`), with which a range
    /// of the block can be verified.
    fn hash_file(data: &[u8]) -> (Hash, Vec<u8>) {
        let (root, outboard) = integrity::outboard(data);
        let mut file = root.to_vec();
        file.extend_from_slice(&outboard);
        (root, file)
    }

    /// Gives the copy of `block_id` that is `held`, or is to be written next,
    /// its name. One with a higher name keeps it: the command is an old one.
    /// The caller holds the block's lock.
    async fn name_copy(&self, block_id: &str, name: u64, held: bool) -> Result<(), Status> {
        let (dir, id) = (self.storage_dir.clone(), block_id.to_string());
        let named = tokio::task::spawn_blocking(move || {
            let now = copy_name::read(&dir, &id)?;
            if held && now > name {
                return Ok(Err(now));
            }
            copy_name::write(&dir, &id, name).map(Ok)
        });
        let named = named.await.map_err(|e| Status::internal(e.to_string()))?;
        named
            .map_err(|e: std::io::Error| Status::internal(e.to_string()))?
            .map_err(|now| {
                Status::failed_precondition(format!(
                    "NEWER_COPY: this server holds copy {now} of block {block_id}, not older than {name}"
                ))
            })
    }

    /// The creation of `block_id` with `data`, whose writer sent the BLAKE3
    /// `expected` (with `replace`, the restore of a corrupt copy, see
    /// `DiskWrite`); and the BLAKE3 this server computed of `data`.
    fn prepare_disk_write(
        &self,
        block_id: &str,
        data: &[u8],
        expected: Hash,
        replace: bool,
    ) -> (DiskWrite, Hash) {
        let (actual, hashes) = Self::hash_file(data);
        let path = if replace {
            self.block_path(block_id)
        } else {
            self.storage_dir.join(block_id)
        };
        let hash_path = path.with_file_name(format!("{}.b3", block_id));
        let write = DiskWrite::new(
            path,
            hash_path,
            data.to_vec(),
            hashes,
            expected,
            actual,
            replace,
        );
        #[cfg(test)]
        let write = {
            let mut write = write;
            write.set_queued(self.write_queued.clone());
            write
        };
        (write, actual)
    }

    /// Creates `block_id` with `data`, unfenced (a reconstructed EC shard):
    /// write-once and checked against `expected` like a fenced write.
    async fn create_unfenced(
        &self,
        block_id: &str,
        data: &[u8],
        expected: Hash,
    ) -> Result<(), String> {
        if self.holds(block_id) {
            return Err(block_exists(block_id));
        }
        let (write, actual) = self.prepare_disk_write(block_id, data, expected, false);
        if actual != expected {
            return Err(hash_mismatch(&expected, &actual));
        }
        match tokio::task::spawn_blocking(move || write.persist_unfenced()).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                Err(block_exists(block_id))
            }
            Ok(Err(e)) => Err(e.to_string()),
            Err(e) => Err(e.to_string()),
        }
    }

    /// Replaces the local copy of `block_id`, found corrupt, by `data`, which
    /// must have the BLAKE3 the Master recorded for the block (`expected`):
    /// a repair restores a sealed block's bytes, it never changes them.
    ///
    /// It is not fenced: it runs on this server's own finding, not on a
    /// Master's command, and has no term. It needs none: it writes only the
    /// recorded bytes of a block this server holds, and under the block's
    /// lock it checks that it still does, so it cannot bring back a block a
    /// DELETE removed (DELETE takes the same lock) or create one.
    async fn repair(&self, block_id: &str, data: Vec<u8>, expected: &Hash) -> Result<(), String> {
        let _block = self.block_lock(block_id).lock().await;
        self.replace_block(block_id, data, expected).await
    }

    /// `repair`, by a caller that holds the block's lock.
    async fn replace_block(
        &self,
        block_id: &str,
        data: Vec<u8>,
        expected: &Hash,
    ) -> Result<(), String> {
        let (actual, hashes) = Self::hash_file(&data);
        if &actual != expected {
            return Err(hash_mismatch(expected, &actual));
        }
        if !self.holds(block_id) {
            return Err(format!(
                "block {} is gone (deleted): not repaired",
                block_id
            ));
        }
        if let Ok(mut cache) = self.block_cache.lock() {
            cache.pop(block_id);
        }
        let path = self.block_path(block_id);
        let hash_path = path.with_file_name(format!("{}.b3", block_id));
        tokio::task::spawn_blocking(move || {
            let tmp_data = crate::fence::temporary(&path);
            let tmp_hashes = crate::fence::temporary(&hash_path);
            let result = (|| {
                crate::fence::write_synced(&tmp_data, &data)?;
                crate::fence::write_synced(&tmp_hashes, &hashes)?;
                std::fs::rename(&tmp_data, &path)?;
                std::fs::rename(&tmp_hashes, &hash_path)?;
                crate::fence::sync_parent(&path)
            })();
            let _ = std::fs::remove_file(&tmp_data);
            let _ = std::fs::remove_file(&tmp_hashes);
            result
        })
        .await
        .map_err(|e| e.to_string())?
        .map_err(|e| e.to_string())
    }

    /// Creates `block_id` with `data` for a write of the Master term `term`
    /// of `shard_id`, under that shard's fence; and the BLAKE3 this server
    /// computed of `data`. A block this server holds is not written
    /// (`Exists`), unless `restore` (a REPLICATE: `expected` is the Master's
    /// record): then a copy with `expected` is kept as it is (`Written`), and
    /// one without it, being corrupt, is replaced by `data`, which must have
    /// `expected`. The number in `restore` is the name of the copy.
    async fn write_fenced(
        &self,
        shard_id: &str,
        term: u64,
        block_id: &str,
        data: &[u8],
        expected: &[u8],
        restore: Option<u64>,
    ) -> Result<(WriteOutcome, Hash), Status> {
        // A monotonic snapshot is sufficient to reject a stale request early;
        // admission still rechecks under the gate before any disk mutation.
        check_ids(shard_id, block_id).map_err(Status::invalid_argument)?;
        if term == 0 {
            return Err(Status::invalid_argument("master_term is required"));
        }
        let known = self.fences.current(shard_id);
        if term < known {
            return Err(stale_term(shard_id, term, known));
        }
        // A term above the known one is a new leader's (or made up: any
        // client may send a data RPC). Do not take it from the request; ask
        // the Masters by a heartbeat now, and wait for it a while.
        if term > known {
            self.term_wanted.notify_one();
            if !self.fences.wait_for(shard_id, term, self.term_wait).await {
                return Err(term_ahead(shard_id, term, self.fences.current(shard_id)));
            }
        }
        let Some(fence) = self.fences.get(shard_id) else {
            return Err(term_ahead(shard_id, term, 0));
        };
        let expected = integrity::parse(expected)
            .ok_or_else(|| Status::invalid_argument("expected_blake3 must be 32 bytes"))?;
        let _block = if restore.is_some() {
            Some(self.block_lock(block_id).lock().await)
        } else {
            None
        };
        // The hot tier is checked atomically when the block is created.
        let replace = self.holds(block_id);
        if let Some(name) = restore {
            self.name_copy(block_id, name, replace).await?;
        }
        if replace {
            if restore.is_none() {
                return Ok((WriteOutcome::Exists, expected));
            }
            let server = self.clone();
            let id = block_id.to_string();
            let held = tokio::task::spawn_blocking(move || server.read_verified(&id))
                .await
                .map_err(|e| Status::internal(e.to_string()))?;
            match held {
                Ok((_, held)) if held == expected => return Ok((WriteOutcome::Written, held)),
                Ok((_, held)) => tracing::warn!(
                    "Replacing the copy of block {}: {}",
                    block_id,
                    hash_mismatch(&expected, &held)
                ),
                Err(e) => tracing::warn!("Replacing the copy of block {}: {}", block_id, e),
            }
        }
        let (write, actual) = self.prepare_disk_write(block_id, data, expected, replace);
        let outcome =
            fence
                .admit_and_write(term, write)
                .await
                .map_err(|refusal| match refusal {
                    Refusal::Stale(known) => stale_term(shard_id, term, known),
                    Refusal::Ahead(known) => term_ahead(shard_id, term, known),
                })?;
        if matches!(outcome, WriteOutcome::Written) {
            if let Ok(mut cache) = self.block_cache.lock() {
                cache.pop(block_id);
            }
            if replace {
                self.pending_bad_blocks
                    .lock()
                    .expect("Mutex poisoned")
                    .retain(|b| b != block_id);
            }
        }
        Ok((outcome, actual))
    }

    /// Writes a block of a WriteBlock or ReplicateBlock locally and forwards
    /// it to the rest of the pipeline. Returns the error that failed the
    /// local write, or which servers wrote it. A next server that cannot be
    /// reached or refuses the block is skipped.
    #[allow(clippy::too_many_arguments)]
    async fn store_and_forward(
        &self,
        request_id: String,
        shard_id: String,
        master_term: u64,
        block_id: String,
        data: Vec<u8>,
        expected: Vec<u8>,
        next_servers: Vec<String>,
        restore: Option<u64>,
    ) -> Result<Result<Stored, String>, Status> {
        let (outcome, actual) = self
            .write_fenced(&shard_id, master_term, &block_id, &data, &expected, restore)
            .await?;
        match outcome {
            WriteOutcome::Written => {}
            WriteOutcome::HashMismatch => {
                tracing::error!(
                    "Refusing block {}: {}",
                    block_id,
                    hash_mismatch(&expected, &actual)
                );
                return Ok(Err(hash_mismatch(&expected, &actual)));
            }
            WriteOutcome::Exists => {
                tracing::warn!("Refusing to rewrite sealed block {}", block_id);
                return Ok(Err(block_exists(&block_id)));
            }
            WriteOutcome::IoError(error) => return Ok(Err(error.to_string())),
        }
        let mut stored = Stored {
            hashes: vec![actual.to_vec()],
            downstream: vec![],
        };
        let mut rest = &next_servers[..];
        while let Some((next_server, after)) = rest.split_first() {
            rest = after;
            let replicate_req = crate::dfs::ReplicateBlockRequest {
                block_id: block_id.clone(),
                data: data.clone(),
                next_servers: rest.to_vec(),
                expected_blake3: expected.clone(),
                master_term,
                shard_id: shard_id.clone(),
                restore: false,
                copy_name: 0,
            };
            match self
                .forward_block(&request_id, next_server, replicate_req)
                .await
            {
                // It has forwarded the block to the rest.
                Ok(resp) => {
                    stored.hashes.extend(resp.replica_blake3);
                    stored.downstream.push(next_server.clone());
                    stored.downstream.extend(resp.downstream);
                    break;
                }
                // Without it the block still gets the copies after it.
                Err(e) => tracing::error!("Failed to replicate to {}: {:#}", next_server, e),
            }
        }
        Ok(Ok(stored))
    }

    /// Sends a block to the next server of its pipeline; an error if that
    /// server did not acknowledge its copy.
    async fn forward_block(
        &self,
        request_id: &str,
        server: &str,
        request: crate::dfs::ReplicateBlockRequest,
    ) -> anyhow::Result<crate::dfs::ReplicateBlockResponse> {
        let channel = self
            .tls
            .grpc_endpoint(server, Role::ChunkServer)?
            .connect_timeout(FORWARD_CONNECT_TIMEOUT)
            .connect()
            .await?;
        let mut client =
            crate::dfs::chunk_server_service_client::ChunkServerServiceClient::with_interceptor(
                channel,
                dfs_common::telemetry::propagation_interceptor(request_id.to_string()),
            )
            .max_decoding_message_size(MAX_GRPC_MESSAGE_SIZE);
        let resp = client.replicate_block(request).await?.into_inner();
        anyhow::ensure!(resp.success, "refused: {}", resp.error_message);
        Ok(resp)
    }

    async fn read_block_async(
        &self,
        block_id: &str,
        offset: u64,
        length: u64,
    ) -> Result<Vec<u8>, std::io::Error> {
        use std::io::{Seek, SeekFrom};
        let path = self.block_path(block_id);
        let total_size = std::fs::metadata(&path)?.len();
        let bytes_to_read =
            crate::read_bounds::read_length(total_size, offset, length).ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!("Offset {} exceeds file size {}", offset, total_size),
                )
            })? as usize;
        tokio::task::spawn_blocking(move || {
            let mut file = std::fs::File::open(&path)?;
            file.seek(SeekFrom::Start(offset))?;
            let mut buf = vec![0u8; bytes_to_read];
            file.read_exact(&mut buf)?;
            Ok::<Vec<u8>, std::io::Error>(buf)
        })
        .await
        .map_err(|e| std::io::Error::other(e.to_string()))?
    }

    /// The BLAKE3 and outboard written with the local copy of `block_id`.
    fn read_hash_file(&self, block_id: &str) -> Result<(Hash, Vec<u8>), String> {
        let file = fs::read(self.hash_path(block_id))
            .map_err(|e| format!("hash file of block {}: {}", block_id, e))?;
        if file.len() < integrity::HASH_LEN {
            return Err(format!("hash file of block {} is truncated", block_id));
        }
        let (root, outboard) = file.split_at(integrity::HASH_LEN);
        Ok((
            integrity::parse(root).expect("HASH_LEN bytes"),
            outboard.to_vec(),
        ))
    }

    /// Reads the whole local copy of `block_id` and checks it against the
    /// hash file written with it (its BLAKE3 and its outboard). Returns the
    /// data and its BLAKE3.
    fn read_verified(&self, block_id: &str) -> Result<(Vec<u8>, Hash), String> {
        let data = fs::read(self.block_path(block_id))
            .map_err(|e| format!("block {}: {}", block_id, e))?;
        let stored = fs::read(self.hash_path(block_id))
            .map_err(|e| format!("hash file of block {}: {}", block_id, e))?;
        let (root, file) = Self::hash_file(&data);
        if file != stored {
            return Err(format!(
                "block {} does not match the hash file written with it",
                block_id
            ));
        }
        Ok((data, root))
    }

    /// The local copy of `block_id` failed verification: report it to the
    /// Masters in the next heartbeat (they schedule a good copy elsewhere)
    /// and try to repair it from another replica.
    fn corrupt(&self, block_id: &str) {
        if let Ok(mut cache) = self.block_cache.lock() {
            cache.pop(block_id);
        }
        {
            let mut pending = self.pending_bad_blocks.lock().expect("Mutex poisoned");
            if !pending.iter().any(|b| b == block_id) {
                pending.push(block_id.to_string());
            }
        }
        let server = self.clone();
        let block_id = block_id.to_string();
        tokio::spawn(async move {
            if let Err(e) = server.recover_block(&block_id).await {
                tracing::warn!("Recovery of block {} failed: {}", block_id, e);
            }
        });
    }

    /// VERIFY: checks the local copy of `block_id` against the BLAKE3 the
    /// Master recorded for it (`expected`), after a reader reported the copy.
    /// A copy that fails, or is missing, is reported as bad in the next
    /// heartbeat (see `corrupt`). Returns whether the copy is good.
    pub async fn verify_copy(&self, block_id: &str, expected: &[u8]) -> Result<bool, String> {
        ids::check_block_id(block_id)?;
        let expected = integrity::parse(expected)
            .ok_or_else(|| format!("VERIFY of block {} has no BLAKE3", block_id))?;
        let server = self.clone();
        let id = block_id.to_string();
        let local = tokio::task::spawn_blocking(move || server.read_verified(&id))
            .await
            .map_err(|e| e.to_string())?;
        match local {
            Ok((_, actual)) if actual == expected => Ok(true),
            Ok((_, actual)) => {
                tracing::warn!(
                    "VERIFY of block {}: {}",
                    block_id,
                    hash_mismatch(&expected, &actual)
                );
                self.corrupt(block_id);
                Ok(false)
            }
            Err(e) => {
                tracing::warn!("VERIFY of block {}: {}", block_id, e);
                self.corrupt(block_id);
                Ok(false)
            }
        }
    }

    /// Where to look for a good copy of a block listed on `locations`.
    fn repair_sources(&self, locations: Vec<String>) -> Vec<String> {
        locations
            .into_iter()
            .filter(|l| *l != self.advertise_addr)
            .collect()
    }

    async fn recover_block(&self, block_id: &str) -> Result<(), String> {
        ids::check_block_id(block_id)?;
        tracing::info!(
            "Attempting to recover block {} from healthy replica",
            block_id
        );

        // 1. Query Master for block locations and the block's BLAKE3
        let mut locations = Vec::new();
        let mut expected = Vec::new();
        let masters = {
            let shard_map = self.shard_map.lock().unwrap();
            shard_map.get_all_masters()
        };

        for master_addr in masters {
            match self.connect_endpoint(&master_addr, Role::Master).await {
                Ok(channel) => {
                    let mut client =
                        crate::dfs::master_service_client::MasterServiceClient::new(channel);
                    let request = tonic::Request::new(crate::dfs::GetBlockLocationsRequest {
                        block_id: block_id.to_string(),
                    });

                    match client.get_block_locations(request).await {
                        Ok(response) => {
                            let resp = response.into_inner();
                            if resp.found {
                                locations = resp.locations;
                                expected = resp.blake3;
                                break;
                            }
                        }
                        Err(e) => {
                            tracing::error!(
                                "Failed to get block locations from {}: {}",
                                master_addr,
                                e
                            );
                        }
                    }
                }
                Err(e) => {
                    tracing::error!("Failed to connect to master {}: {}", master_addr, e);
                }
            }
        }

        if locations.is_empty() {
            return Err("No replica locations found for block".to_string());
        }
        // The shards of an EC block differ from each other: the Master
        // reconstructs a corrupt one (RECONSTRUCT_EC_SHARD).
        let Some(expected) = integrity::parse(&expected) else {
            return Err("not a replicated block: left to the Master's healer".to_string());
        };

        // 2. Try to fetch from each replica (excluding ourselves)
        for location in self.repair_sources(locations) {
            tracing::info!("Trying to fetch block {} from {}", block_id, location);

            match self.connect_endpoint(&location, Role::ChunkServer).await {
                Ok(channel) => {
                    let mut client =
                        crate::dfs::chunk_server_service_client::ChunkServerServiceClient::new(
                            channel,
                        )
                        .max_decoding_message_size(MAX_GRPC_MESSAGE_SIZE);
                    let request = tonic::Request::new(crate::dfs::ReadBlockRequest {
                        block_id: block_id.to_string(),
                        offset: 0,
                        length: 0, // Read entire block
                    });

                    match client.read_block(request).await {
                        Ok(response) => {
                            let data = response.into_inner().data;

                            // 3. Verify the fetched data against the Master's BLAKE3
                            if integrity::hash(&data) == expected {
                                // 4. Replace corrupted block
                                if let Err(e) = self.repair(block_id, data, &expected).await {
                                    tracing::error!("Failed to write recovered block: {}", e);
                                    continue;
                                }

                                tracing::info!(
                                    "Successfully recovered block {} from {}",
                                    block_id,
                                    location
                                );
                                return Ok(());
                            } else {
                                tracing::error!(
                                    "Fetched block from {} is also corrupted",
                                    location
                                );
                            }
                        }
                        Err(e) => {
                            tracing::error!("Failed to read block from {}: {}", location, e);
                        }
                    }
                }
                Err(e) => {
                    tracing::error!("Failed to connect to {}: {}", location, e);
                }
            }
        }

        Err("Failed to recover block from any replica".to_string())
    }

    /// Copies `block_id` to `target_addr` for a Master's REPLICATE command
    /// from `issuer`. The local copy is sent only if it has the BLAKE3 the
    /// Master recorded (`expected`), and the target checks it again on
    /// receipt. The copy carries the command's term, not this server's
    /// latest: the target's fence must judge the Master that sent the
    /// command, so a deposed leader's command is refused there.
    pub async fn initiate_replication(
        &self,
        issuer: Issuer<'_>,
        block_id: &str,
        target_addr: &str,
        expected: &[u8],
        copy_name: u64,
    ) -> Result<(), String> {
        check_ids(issuer.shard_id, block_id)?;
        let expected = integrity::parse(expected)
            .ok_or_else(|| format!("REPLICATE of block {} has no BLAKE3", block_id))?;
        // 1. Read the local copy and verify it
        let server = self.clone();
        let id = block_id.to_string();
        let local = tokio::task::spawn_blocking(move || server.read_verified(&id))
            .await
            .map_err(|e| e.to_string())?;
        let data = match local {
            Ok((data, actual)) if actual == expected => data,
            Ok((_, actual)) => {
                self.corrupt(block_id);
                return Err(hash_mismatch(&expected, &actual));
            }
            Err(e) => {
                self.corrupt(block_id);
                return Err(e);
            }
        };

        // 2. Send ReplicateBlock RPC to target
        let mut client = match self.connect_endpoint(target_addr, Role::ChunkServer).await {
            Ok(channel) => {
                crate::dfs::chunk_server_service_client::ChunkServerServiceClient::new(channel)
            }
            Err(e) => {
                return Err(format!(
                    "Failed to connect to target {}: {}",
                    target_addr, e
                ))
            }
        };

        let request = tonic::Request::new(crate::dfs::ReplicateBlockRequest {
            block_id: block_id.to_string(),
            data,
            next_servers: vec![], // No further forwarding
            expected_blake3: expected.to_vec(),
            master_term: issuer.term,
            shard_id: issuer.shard_id.to_string(),
            restore: true,
            copy_name,
        });

        let resp = client
            .replicate_block(request)
            .await
            .map_err(|e| format!("Replication failed: {}", e))?
            .into_inner();
        if !resp.success {
            return Err(format!("Replication failed: {}", resp.error_message));
        }
        if resp.replica_blake3 != [expected.to_vec()] {
            return Err(format!(
                "Replication of block {} to {}: the target did not acknowledge its BLAKE3",
                block_id, target_addr
            ));
        }
        Ok(())
    }

    /// Encodes the local copy of `block_id` into `data_shards +
    /// parity_shards` shards and writes shard i, as block `ec_block_id`, to
    /// `targets[i]` (ENCODE_EC). Succeeds only if the copy has the BLAKE3 the
    /// Master recorded (`expected`) and every target acknowledges its shard
    /// with the shard's BLAKE3; returns those, for the Master to record. The
    /// shards carry the `issuer`'s term, so a deposed leader's command is
    /// refused by the targets' fences.
    #[allow(clippy::too_many_arguments)]
    pub async fn encode_to_ec(
        &self,
        issuer: Issuer<'_>,
        block_id: &str,
        ec_block_id: &str,
        data_shards: usize,
        parity_shards: usize,
        targets: &[String],
        expected: &[u8],
    ) -> Result<Vec<Vec<u8>>, String> {
        check_ids(issuer.shard_id, block_id)?;
        ids::check_block_id(ec_block_id)?;
        if targets.len() != data_shards + parity_shards {
            return Err(format!(
                "{} targets for EC({},{})",
                targets.len(),
                data_shards,
                parity_shards
            ));
        }
        let expected = integrity::parse(expected)
            .ok_or_else(|| format!("ENCODE_EC of block {} has no BLAKE3", block_id))?;
        let server = self.clone();
        let id = block_id.to_string();
        let data = match tokio::task::spawn_blocking(move || server.read_verified(&id))
            .await
            .map_err(|e| e.to_string())?
        {
            Ok((data, actual)) if actual == expected => data,
            Ok((_, actual)) => {
                self.corrupt(block_id);
                return Err(hash_mismatch(&expected, &actual));
            }
            Err(e) => {
                self.corrupt(block_id);
                return Err(e);
            }
        };
        let shards = dfs_common::erasure::encode(&data, data_shards, parity_shards)
            .map_err(|e| e.to_string())?;
        let shard_hashes: Vec<Vec<u8>> =
            shards.iter().map(|s| integrity::hash(s).to_vec()).collect();
        let term = issuer.term;
        let shard_id_owned = issuer.shard_id.to_string();
        let writes = shards
            .into_iter()
            .zip(targets)
            .zip(&shard_hashes)
            .enumerate()
            .map(|(i, ((shard, target), hash))| {
                let shard_id = shard_id_owned.clone();
                async move {
                    let channel = self
                        .connect_endpoint(target, Role::ChunkServer)
                        .await
                        .map_err(|e| format!("connect to {}: {}", target, e))?;
                    let mut client =
                        crate::dfs::chunk_server_service_client::ChunkServerServiceClient::new(
                            channel,
                        )
                        .max_decoding_message_size(MAX_GRPC_MESSAGE_SIZE);
                    let resp = client
                        .write_block(crate::dfs::WriteBlockRequest {
                            block_id: ec_block_id.to_string(),
                            data: shard,
                            next_servers: vec![],
                            expected_blake3: hash.clone(),
                            shard_index: i as i32,
                            master_term: term,
                            shard_id,
                        })
                        .await
                        .map_err(|e| format!("shard {} to {}: {}", i, target, e))?
                        .into_inner();
                    if !resp.success {
                        return Err(format!("shard {} to {}: {}", i, target, resp.error_message));
                    }
                    if resp.replica_blake3 != [hash.clone()] {
                        return Err(format!(
                            "shard {} to {}: the target did not acknowledge its BLAKE3",
                            i, target
                        ));
                    }
                    Ok(())
                }
            });
        futures_util::future::join_all(writes)
            .await
            .into_iter()
            .collect::<Result<Vec<()>, String>>()?;
        Ok(shard_hashes)
    }

    /// Reads shard i of `block_id` from `sources[i]`, for every i but `skip`
    /// and the unavailable (empty) sources, concurrently.
    async fn fetch_shards(
        &self,
        block_id: &str,
        sources: &[String],
        skip: Option<usize>,
    ) -> Vec<(usize, anyhow::Result<Vec<u8>>)> {
        let fetches = sources
            .iter()
            .enumerate()
            .filter(|(i, addr)| !addr.is_empty() && Some(*i) != skip)
            .map(|(i, addr)| async move {
                let result = async {
                    let channel = self
                        .tls
                        .connect(addr, Role::ChunkServer)
                        .await
                        .map_err(|e| anyhow::anyhow!("Connect failed to {}: {}", addr, e))?;
                    let mut client =
                        crate::dfs::chunk_server_service_client::ChunkServerServiceClient::new(
                            channel,
                        )
                        .max_decoding_message_size(MAX_GRPC_MESSAGE_SIZE);
                    let resp = client
                        .read_block(crate::dfs::ReadBlockRequest {
                            block_id: block_id.to_string(),
                            offset: 0,
                            length: 0, // read entire block
                        })
                        .await
                        .map_err(|e| anyhow::anyhow!("ReadBlock failed from {}: {}", addr, e))?;
                    Ok(resp.into_inner().data)
                }
                .await;
                (i, result)
            });
        futures_util::future::join_all(fetches).await
    }

    /// Checks the shards an ENCODE_EC wrote, for the Master, before it
    /// records the EC block and deletes the source replicas (VERIFY_EC).
    /// Reads shard i of `block_id` from `sources[i]` and returns whether
    /// every shard has its BLAKE3 in `record.shard_blake3` (as the encoder
    /// reported it), the data shards decode to `record.blake3` (the source
    /// block's, recorded by the Master before the encode), and encoding that
    /// data gives every shard's BLAKE3, so that any k of the shards decode to
    /// the source block. Errs, deciding nothing, if a shard cannot be read.
    pub async fn verify_ec_encode(
        &self,
        block_id: &str,
        data_shards: usize,
        parity_shards: usize,
        sources: &[String],
        record: &EcRecord,
    ) -> Result<bool, String> {
        ids::check_block_id(block_id)?;
        let total = data_shards + parity_shards;
        let block_hash = integrity::parse(&record.blake3)
            .ok_or_else(|| format!("VERIFY_EC of block {} has no BLAKE3", block_id))?;
        let shard_hashes: Vec<Hash> = record
            .shard_blake3
            .iter()
            .filter_map(|h| integrity::parse(h))
            .collect();
        if data_shards == 0
            || parity_shards == 0
            || sources.len() != total
            || sources.iter().any(|s| s.is_empty())
            || shard_hashes.len() != total
        {
            return Err(format!(
                "VERIFY_EC of block {} needs the server and BLAKE3 of all {} shards",
                block_id, total
            ));
        }
        let mut shards = Vec::with_capacity(total);
        for (i, result) in self.fetch_shards(block_id, sources, None).await {
            let shard = result.map_err(|e| format!("shard {}: {}", i, e))?;
            if integrity::hash(&shard) != shard_hashes[i] {
                tracing::error!(
                    "VERIFY_EC of block {}: shard {} on {} does not have its reported BLAKE3",
                    block_id,
                    i,
                    sources[i]
                );
                return Ok(false);
            }
            shards.push(shard);
        }
        let size = record.original_size as usize;
        let shard_len = shards[0].len();
        if size == 0
            || shards.iter().any(|s| s.len() != shard_len)
            || dfs_common::erasure::shard_len(size, data_shards) != shard_len
        {
            tracing::error!("VERIFY_EC of block {}: shards of the wrong size", block_id);
            return Ok(false);
        }
        let mut data = shards[..data_shards].concat();
        data.truncate(size);
        let actual = integrity::hash(&data);
        if actual != block_hash {
            tracing::error!(
                "VERIFY_EC of block {}: the shards do not decode to the source block: {}",
                block_id,
                hash_mismatch(&block_hash, &actual)
            );
            return Ok(false);
        }
        let encoded = dfs_common::erasure::encode(&data, data_shards, parity_shards)
            .map_err(|e| e.to_string())?;
        if encoded
            .iter()
            .zip(&shard_hashes)
            .any(|(s, h)| integrity::hash(s) != *h)
        {
            tracing::error!(
                "VERIFY_EC of block {}: the parity shards are not the source block's",
                block_id
            );
            return Ok(false);
        }
        Ok(true)
    }

    /// Reconstruct an EC shard using Reed-Solomon from available peer shards.
    /// Called when Master issues a RECONSTRUCT_EC_SHARD command. Only source
    /// shards with the BLAKE3 the Master recorded (`shard_hashes`, one per
    /// shard) are used, and the reconstructed shard is written only if it
    /// has its recorded BLAKE3.
    #[allow(clippy::too_many_arguments)]
    pub async fn reconstruct_ec_shard(
        &self,
        block_id: String,
        shard_index: usize,
        data_shards: usize,
        parity_shards: usize,
        sources: Vec<String>, // one address per shard slot; empty = unavailable
        record: EcRecord,
        copy_name: u64,
    ) -> anyhow::Result<()> {
        ids::check_block_id(&block_id).map_err(anyhow::Error::msg)?;
        let block_hash = integrity::parse(&record.blake3).ok_or_else(|| {
            anyhow::anyhow!("RECONSTRUCT_EC_SHARD of block {} has no BLAKE3", block_id)
        })?;
        let shard_hashes = record.shard_blake3;
        let total = data_shards + parity_shards;
        if sources.len() != total {
            return Err(anyhow::anyhow!(
                "ec_shard_sources length {} != total shards {}",
                sources.len(),
                total
            ));
        }
        let shard_hashes: Vec<Hash> = shard_hashes
            .iter()
            .filter_map(|h| integrity::parse(h))
            .collect();
        if shard_hashes.len() != total || shard_index >= total {
            return Err(anyhow::anyhow!(
                "RECONSTRUCT_EC_SHARD of block {} needs the BLAKE3 of all {} shards",
                block_id,
                total
            ));
        }

        // 1. Fetch the other available shards concurrently. Skip the shard
        // being reconstructed: RS::reconstruct needs opt_shards[shard_index]
        // = None to know which shard to fill in.
        let results = self
            .fetch_shards(&block_id, &sources, Some(shard_index))
            .await;

        // 2. Populate opt_shards
        let mut opt_shards: Vec<Option<Vec<u8>>> = vec![None; total];
        for (i, result) in results {
            match result {
                Ok(data) if integrity::hash(&data) == shard_hashes[i] => opt_shards[i] = Some(data),
                Ok(_) => tracing::warn!(
                    "EC fetch shard {} of block {}: BLAKE3 mismatch, not used",
                    i,
                    block_id
                ),
                Err(e) => tracing::warn!("EC fetch shard {}: {}", i, e),
            }
        }

        // Verify we have enough shards to reconstruct
        let available = opt_shards.iter().filter(|s| s.is_some()).count();
        // RS requires at least data_shards shards present to reconstruct any missing one.
        // Note: opt_shards[shard_index] is intentionally None (being reconstructed),
        // so available counts only the other shards.
        if available < data_shards {
            return Err(anyhow::anyhow!(
                "Only {} shards available, need at least {} for reconstruction",
                available,
                data_shards
            ));
        }

        // 3. RS reconstruct (fills in all missing shards)
        let r = reed_solomon_erasure::galois_8::ReedSolomon::new(data_shards, parity_shards)
            .map_err(|e| anyhow::anyhow!("RS init error: {:?}", e))?;
        r.reconstruct(&mut opt_shards)
            .map_err(|e| anyhow::anyhow!("RS reconstruct error: {:?}", e))?;

        // 4. The shards must decode to the block the Master recorded: shards
        // that match their own hashes are not enough if the encoder wrote
        // shards of other data.
        let mut decoded = Vec::new();
        for shard in &opt_shards[..data_shards] {
            decoded.extend_from_slice(
                shard
                    .as_ref()
                    .ok_or_else(|| anyhow::anyhow!("a data shard is missing after reconstruct"))?,
            );
        }
        decoded.truncate(record.original_size as usize);
        let actual = integrity::hash(&decoded);
        if actual != block_hash {
            return Err(anyhow::anyhow!(
                "EC block {} does not decode to its recorded data: {}",
                block_id,
                hash_mismatch(&block_hash, &actual)
            ));
        }

        // 5. Write the target shard to local storage
        let shard_data = opt_shards[shard_index]
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("Shard {} still None after reconstruct", shard_index))?;
        let _block = self.block_lock(&block_id).lock().await;
        let held = self.holds(&block_id);
        self.name_copy(&block_id, copy_name, held).await?;
        let expected = shard_hashes[shard_index];
        let good = held && {
            let (server, id) = (self.clone(), block_id.clone());
            let read = tokio::task::spawn_blocking(move || server.read_verified(&id)).await?;
            matches!(read, Ok((_, hash)) if hash == expected)
        };
        if !good {
            let written = if held {
                // What is here is corrupt, or another shard.
                self.replace_block(&block_id, shard_data.clone(), &expected)
                    .await
            } else {
                self.create_unfenced(&block_id, shard_data, expected).await
            };
            written.map_err(|e| anyhow::anyhow!("Failed to write reconstructed shard: {}", e))?;
        }

        tracing::info!(
            "EC reconstruct: wrote shard {} of block {} ({} bytes)",
            shard_index,
            block_id,
            shard_data.len()
        );
        Ok(())
    }

    /// Verifies every block this server holds (both tiers) against the hash
    /// file written with it, reading at most `bytes_per_sec` (None: no
    /// limit). Returns the corrupt ones.
    pub fn scrub(&self, bytes_per_sec: Option<u64>) -> Vec<String> {
        let mut corrupted_blocks = Vec::new();
        let mut pace = Pace::new(bytes_per_sec);
        let dirs = std::iter::once(&self.storage_dir).chain(self.cold_storage_dir.as_ref());
        for dir in dirs {
            let entries = match fs::read_dir(dir) {
                Ok(entries) => entries,
                Err(e) => {
                    tracing::error!("Failed to read storage directory {}: {}", dir.display(), e);
                    continue;
                }
            };
            for entry in entries.flatten() {
                let path = entry.path();
                // Block ids have no extension: skip hash files, temporary
                // files and directories.
                if path.is_dir() || path.extension().is_some() {
                    continue;
                }
                let Some(block_id) = path.file_name().and_then(|n| n.to_str()) else {
                    continue;
                };
                match self.read_verified(block_id) {
                    Ok((data, _)) => pace.read(data.len() as u64),
                    Err(e) => {
                        tracing::error!("Corruption detected by scrubber: {}", e);
                        corrupted_blocks.push(block_id.to_string());
                    }
                }
            }
        }
        corrupted_blocks
    }

    /// Scrubs every block `first` after the start, then `interval` after
    /// each pass ends, reading at most `bytes_per_sec`.
    pub async fn run_background_scrubber(
        server: MyChunkServer,
        first: std::time::Duration,
        interval: std::time::Duration,
        bytes_per_sec: Option<u64>,
    ) {
        let mut wait = first;
        loop {
            tokio::time::sleep(wait).await;
            wait = interval;
            tracing::info!("Starting background block scrubber...");
            let scrubber = server.clone();
            match tokio::task::spawn_blocking(move || scrubber.scrub(bytes_per_sec)).await {
                // Each is reported to the Masters and repaired.
                Ok(corrupted_blocks) => corrupted_blocks.iter().for_each(|b| server.corrupt(b)),
                Err(e) => tracing::error!("Scrubber task failed: {}", e),
            }
            tracing::info!("Background block scrubber finished.");
        }
    }
}

/// The leader a Config Server's "Not Leader|addr" refusal names, if any.
fn not_leader_hint(status: &tonic::Status) -> Option<String> {
    if status.code() != tonic::Code::FailedPrecondition {
        return None;
    }
    let addr = status.message().strip_prefix("Not Leader|")?.trim();
    (!addr.is_empty()).then(|| addr.to_string())
}

/// Holds a reader to a rate: after each read it sleeps until the bytes read
/// so far took at least bytes / rate seconds since the start.
struct Pace {
    bytes_per_sec: Option<u64>,
    start: std::time::Instant,
    bytes: u64,
}

impl Pace {
    fn new(bytes_per_sec: Option<u64>) -> Self {
        Pace {
            bytes_per_sec,
            start: std::time::Instant::now(),
            bytes: 0,
        }
    }

    fn read(&mut self, bytes: u64) {
        let Some(rate) = self.bytes_per_sec.filter(|r| *r > 0) else {
            return;
        };
        self.bytes += bytes;
        let due = std::time::Duration::from_secs_f64(self.bytes as f64 / rate as f64);
        if let Some(wait) = due.checked_sub(self.start.elapsed()) {
            std::thread::sleep(wait);
        }
    }
}

/// How long a write whose term is above the known one waits for a heartbeat
/// response to bring that term. The heartbeat loop runs at once when a
/// request waits (and at least every 5 seconds), so after a failover this is
/// one round of heartbeats to the Masters, each bounded by 3 seconds.
pub const TERM_WAIT: std::time::Duration = std::time::Duration::from_secs(10);

/// The number of locks of `MyChunkServer::block_locks`.
const BLOCK_LOCKS: usize = 64;

/// Repairs what a crash can leave in a block directory (see
/// `DiskWrite::persist_unfenced`): removes temporary files (`*.tmp`),
/// recomputes the hash file of a block that has none, and removes a hash
/// file without its block. A block's data file gets its name only after it
/// was synced and its BLAKE3 checked against the writer's, so a named block
/// without a hash file is a complete write whose hash file's rename was lost.
fn recover_storage(dir: &std::path::Path) -> std::io::Result<()> {
    let mut changed = false;
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if !entry.file_type()?.is_file() {
            continue;
        }
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if name.ends_with(".tmp") {
            tracing::info!("Removing the leftover temporary file {}", name);
            fs::remove_file(entry.path())?;
            changed = true;
        } else if ids::is_block_id(name) {
            let hash_path = dir.join(format!("{}.b3", name));
            if !hash_path.exists() {
                tracing::warn!("Block {} has no hash file: recomputing it", name);
                let (_, file) = MyChunkServer::hash_file(&fs::read(entry.path())?);
                let tmp = crate::fence::temporary(&hash_path);
                crate::fence::write_synced(&tmp, &file)?;
                fs::rename(&tmp, &hash_path)?;
                changed = true;
            }
        } else if let Some(block_id) = name.strip_suffix(".b3") {
            if ids::is_block_id(block_id) && !dir.join(block_id).exists() {
                tracing::info!("Removing the hash file of absent block {}", block_id);
                fs::remove_file(entry.path())?;
                changed = true;
            }
        }
    }
    if changed {
        fs::File::open(dir)?.sync_all()?;
    }
    Ok(())
}

/// Removes the names of copies that are not there.
fn recover_names(hot: &std::path::Path, cold: Option<&std::path::Path>) -> std::io::Result<()> {
    for entry in fs::read_dir(hot)? {
        let name = entry?.file_name();
        let block_id = name
            .to_str()
            .and_then(|n| n.strip_suffix(copy_name::SUFFIX));
        let Some(block_id) = block_id.filter(|id| ids::is_block_id(id)) else {
            continue;
        };
        if !hot.join(block_id).exists() && !cold.is_some_and(|c| c.join(block_id).exists()) {
            copy_name::remove(hot, block_id)?;
        }
    }
    Ok(())
}

/// What the Master recorded for an EC block (RECONSTRUCT_EC_SHARD): the
/// BLAKE3 of the block's data and of each of its k+m shards, and the size of
/// the data.
#[derive(Debug, Clone, Default)]
pub struct EcRecord {
    pub blake3: Vec<u8>,
    pub shard_blake3: Vec<Vec<u8>>,
    pub original_size: u64,
}

/// The shard and Raft term of the Master that issued a command (from the
/// heartbeat response that brought it).
#[derive(Clone, Copy, Debug)]
pub struct Issuer<'a> {
    pub shard_id: &'a str,
    pub term: u64,
}

/// Checks the ids of a request: a block id names a file here, so anything
/// but the format the Master generates is refused (see dfs_common::ids).
fn check_ids(shard_id: &str, block_id: &str) -> Result<(), String> {
    ids::check_shard_id(shard_id)?;
    ids::check_block_id(block_id)?;
    Ok(())
}

fn invalid_input(message: String) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidInput, message)
}

/// Refusal of a write of a block this server holds: blocks are write-once.
fn block_exists(block_id: &str) -> String {
    format!(
        "BLOCK_EXISTS: block {} is sealed; blocks are write-once",
        block_id
    )
}

fn hash_mismatch(expected: &[u8], actual: &[u8]) -> String {
    format!(
        "BLAKE3 mismatch: expected {}, data hashes to {}",
        integrity::hex(expected),
        integrity::hex(actual)
    )
}

fn stale_term(shard_id: &str, term: u64, known: u64) -> Status {
    Status::failed_precondition(format!(
        "Stale master term for shard {}: request has {} but known term is {}",
        shard_id, term, known
    ))
}

/// Retryable: the ChunkServer has not heard this term from a Master yet.
fn term_ahead(shard_id: &str, term: u64, known: u64) -> Status {
    Status::unavailable(format!(
        "TERM_AHEAD: request for shard {} has master term {} but no Master has reported a term above {} yet; retry",
        shard_id, term, known
    ))
}

#[tonic::async_trait]
impl ChunkServerService for MyChunkServer {
    async fn write_block(
        &self,
        request: Request<WriteBlockRequest>,
    ) -> Result<Response<WriteBlockResponse>, Status> {
        let request_id = dfs_common::telemetry::get_request_id(&request);
        let span = tracing::info_span!("write_block", request_id = %request_id);
        async move {
            let req = request.into_inner();
            let stored = self
                .store_and_forward(
                    request_id,
                    req.shard_id,
                    req.master_term,
                    req.block_id,
                    req.data,
                    req.expected_blake3,
                    req.next_servers,
                    None,
                )
                .await?;
            Ok(Response::new(match stored {
                Ok(stored) => WriteBlockResponse {
                    success: true,
                    error_message: String::new(),
                    replicas_written: stored.hashes.len() as i32,
                    replica_blake3: stored.hashes,
                    downstream: stored.downstream,
                },
                Err(error_message) => WriteBlockResponse {
                    success: false,
                    error_message,
                    ..Default::default()
                },
            }))
        }
        .instrument(span)
        .await
    }

    /// Returns the requested range widened to whole hash groups, with the
    /// block's outboard (see ReadBlockResponse), after checking it against
    /// the hash file written with the block. A copy that fails the check is
    /// never served: the read fails with DATA_LOSS, the block is reported to
    /// the Masters and repaired, and the reader tries another replica.
    async fn read_block(
        &self,
        request: Request<ReadBlockRequest>,
    ) -> Result<Response<ReadBlockResponse>, Status> {
        let request_id = dfs_common::telemetry::get_request_id(&request);
        let span = tracing::info_span!("read_block", request_id = %request_id);
        async move {
            let req = request.into_inner();
            ids::check_block_id(&req.block_id).map_err(Status::invalid_argument)?;
            let path = self.block_path(&req.block_id);

            // Get total file size for validation and cache check
            let total_size = match std::fs::metadata(&path) {
                Ok(m) => m.len(),
                Err(_) => return Err(Status::not_found("Block not found")),
            };

            let offset = req.offset;
            if offset >= total_size {
                return Err(Status::out_of_range(format!(
                    "Offset {} exceeds block size {}",
                    offset, total_size
                )));
            }
            let length = if req.length == 0 {
                total_size - offset
            } else {
                req.length
            };
            let (start, end) = integrity::widen(total_size, offset, length);
            let is_full_block_read = start == 0 && end == total_size;

            // Fast path: LRU cache of verified full blocks
            if is_full_block_read {
                if let Ok(mut cache) = self.block_cache.lock() {
                    if let Some(cached) = cache.get(&req.block_id) {
                        tracing::debug!("Cache hit for block {}", req.block_id);
                        return Ok(Response::new(ReadBlockResponse {
                            data: cached.data.clone(),
                            data_offset: 0,
                            total_size,
                            outboard: Vec::new(),
                        }));
                    }
                }
            }

            let data = match self
                .read_block_async(&req.block_id, start, end - start)
                .await
            {
                Ok(d) => d,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    return Err(Status::not_found("Block not found"));
                }
                Err(e) => return Err(Status::internal(format!("Failed to read block: {}", e))),
            };

            let verified = self
                .read_hash_file(&req.block_id)
                .and_then(|(root, outboard)| {
                    integrity::verify(&root, total_size, start, &data, &outboard).map(|()| outboard)
                });
            let outboard = match verified {
                Ok(outboard) => outboard,
                Err(e) => {
                    tracing::error!(
                        "Data corruption detected in block {} [{}, {}): {}",
                        req.block_id,
                        start,
                        end,
                        e
                    );
                    self.corrupt(&req.block_id);
                    return Err(Status::data_loss(format!(
                        "Block {} fails verification: {}",
                        req.block_id, e
                    )));
                }
            };

            tracing::debug!(
                "Read block {} (offset={}, length={}, served [{}, {}))",
                req.block_id,
                offset,
                length,
                start,
                end
            );

            if is_full_block_read {
                if let Ok(mut cache) = self.block_cache.lock() {
                    cache.put(req.block_id.clone(), CachedBlock { data: data.clone() });
                }
            }

            Ok(Response::new(ReadBlockResponse {
                data,
                data_offset: start,
                total_size,
                // A whole block is verified by its hash alone.
                outboard: if is_full_block_read {
                    Vec::new()
                } else {
                    outboard
                },
            }))
        }
        .instrument(span)
        .await
    }

    async fn replicate_block(
        &self,
        request: Request<crate::dfs::ReplicateBlockRequest>,
    ) -> Result<Response<crate::dfs::ReplicateBlockResponse>, Status> {
        let request_id = dfs_common::telemetry::get_request_id(&request);
        let span = tracing::info_span!("replicate_block", request_id = %request_id);
        async move {
            let req = request.into_inner();
            let stored = self
                .store_and_forward(
                    request_id,
                    req.shard_id,
                    req.master_term,
                    req.block_id,
                    req.data,
                    req.expected_blake3,
                    req.next_servers,
                    req.restore.then_some(req.copy_name),
                )
                .await?;
            Ok(Response::new(match stored {
                Ok(stored) => crate::dfs::ReplicateBlockResponse {
                    success: true,
                    error_message: String::new(),
                    replicas_written: stored.hashes.len() as i32,
                    replica_blake3: stored.hashes,
                    downstream: stored.downstream,
                },
                Err(error_message) => crate::dfs::ReplicateBlockResponse {
                    success: false,
                    error_message,
                    ..Default::default()
                },
            }))
        }
        .instrument(span)
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fence::Fence;
    use tempfile::tempdir;

    fn test_tls() -> ClusterTls {
        dfs_common::security::test_certs::throwaway(&[Role::ChunkServer])
    }

    fn make_test_server(dir: &std::path::Path) -> MyChunkServer {
        MyChunkServer::new(dir.to_path_buf(), None, vec![], test_tls())
    }

    fn blake(data: &[u8]) -> Vec<u8> {
        integrity::hash(data).to_vec()
    }

    /// Creates a block locally, as an EC reconstruction does.
    async fn write_local(server: &MyChunkServer, block_id: &str, data: &[u8]) {
        server
            .create_unfenced(block_id, data, integrity::hash(data))
            .await
            .unwrap();
    }

    #[test]
    fn term_admission_rejects_missing_and_stale_terms() {
        use crate::epoch::{classify, Admission};
        assert_eq!(classify(0, 0), Admission::Stale);
        assert_eq!(classify(2, 0), Admission::Stale);
        assert_eq!(classify(2, 1), Admission::Stale);
        assert_eq!(classify(2, 2), Admission::Accept);
        assert_eq!(classify(2, u64::MAX), Admission::Ahead);
    }

    fn assert_newer_term_waits_for_write(cancel: bool, replicate: bool) {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let dir = tempdir().unwrap();
            let server = make_test_server(dir.path());
            // The term of the writes, from a heartbeat response.
            server.observe_master_term("shard-1", 1).await;
            let (started_tx, started_rx) = std::sync::mpsc::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel();
            let blocker = tokio::task::spawn_blocking(move || {
                started_tx.send(()).unwrap();
                release_rx.recv().unwrap();
            });
            started_rx.recv().unwrap();
            let (queued_tx, queued_rx) = tokio::sync::oneshot::channel();
            *server.write_queued.lock().unwrap() = Some(queued_tx);
            let old_server = server.clone();
            let old = tokio::spawn(async move {
                if replicate {
                    old_server
                        .replicate_block(Request::new(crate::dfs::ReplicateBlockRequest {
                            block_id: "00000000-0000-4000-8000-00000000000c".into(),
                            data: b"old".to_vec(),
                            expected_blake3: blake(b"old"),
                            master_term: 1,
                            shard_id: "shard-1".into(),
                            ..Default::default()
                        }))
                        .await
                        .map(|_| ())
                } else {
                    old_server
                        .write_block(Request::new(WriteBlockRequest {
                            block_id: "00000000-0000-4000-8000-00000000000c".into(),
                            data: b"old".to_vec(),
                            expected_blake3: blake(b"old"),
                            master_term: 1,
                            shard_id: "shard-1".into(),
                            ..Default::default()
                        }))
                        .await
                        .map(|_| ())
                }
            });
            // Generous: admitting term 1 first stores it with an fsync, which a
            // loaded disk can take seconds to finish.
            tokio::time::timeout(std::time::Duration::from_secs(60), queued_rx)
                .await
                .unwrap()
                .unwrap();
            if cancel {
                old.abort();
            }
            let newer_server = server.clone();
            let mut newer =
                tokio::spawn(async move { newer_server.observe_master_term("shard-1", 2).await });
            let early =
                tokio::time::timeout(std::time::Duration::from_millis(100), &mut newer).await;
            release_tx.send(()).unwrap();
            blocker.await.unwrap();
            if cancel {
                assert!(old.await.unwrap_err().is_cancelled());
            } else {
                old.await.unwrap().unwrap();
            }
            if early.is_err() {
                newer.await.unwrap();
            }
            assert!(
                early.is_err(),
                "newer term was observed while an old write was still in flight"
            );
        });
    }

    #[test]
    fn newer_term_waits_for_admitted_write_to_finish() {
        assert_newer_term_waits_for_write(false, false);
    }

    #[test]
    fn newer_term_waits_for_cancelled_write_to_finish() {
        assert_newer_term_waits_for_write(true, false);
    }

    #[test]
    fn newer_term_waits_for_cancelled_replication_to_finish() {
        assert_newer_term_waits_for_write(true, true);
    }

    #[test]
    fn unchanged_term_does_not_wait_for_active_write() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let dir = tempdir().unwrap();
            let server = make_test_server(dir.path());
            // The term of the writes, from a heartbeat response.
            server.observe_master_term("shard-1", 1).await;
            let (started_tx, started_rx) = std::sync::mpsc::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel();
            let blocker = tokio::task::spawn_blocking(move || {
                started_tx.send(()).unwrap();
                release_rx.recv().unwrap();
            });
            started_rx.recv().unwrap();
            let (queued_tx, queued_rx) = tokio::sync::oneshot::channel();
            *server.write_queued.lock().unwrap() = Some(queued_tx);
            let writer_server = server.clone();
            let writer = tokio::spawn(async move {
                writer_server
                    .write_block(Request::new(WriteBlockRequest {
                        block_id: "00000000-0000-4000-8000-00000000000d".into(),
                        data: b"data".to_vec(),
                        expected_blake3: blake(b"data"),
                        master_term: 1,
                        shard_id: "shard-1".into(),
                        ..Default::default()
                    }))
                    .await
            });
            // Generous: admitting term 1 first stores it with an fsync, which a
            // loaded disk can take seconds to finish.
            tokio::time::timeout(std::time::Duration::from_secs(60), queued_rx)
                .await
                .unwrap()
                .unwrap();
            let heartbeat = tokio::time::timeout(
                std::time::Duration::from_millis(100),
                server.observe_master_term("shard-1", 1),
            )
            .await;
            release_tx.send(()).unwrap();
            blocker.await.unwrap();
            writer.await.unwrap().unwrap();
            assert!(
                heartbeat.is_ok(),
                "unchanged term waited for the active write"
            );
        });
    }

    #[tokio::test]
    async fn the_fence_term_survives_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let term_file = dir.path().join("fence.term");
        let fence = Fence::open(term_file.clone()).unwrap();
        assert_eq!(fence.current(), 0);
        fence.advance(7).await;
        fence.advance(5).await;
        drop(fence);

        // A restarted ChunkServer still refuses the leader it fenced off.
        let fence = Fence::open(term_file).unwrap();
        assert_eq!(fence.current(), 7);
        assert!(matches!(fence.admit(5).await, Err(Refusal::Stale(7))));
        assert!(fence.admit(7).await.is_ok());
    }

    #[test]
    fn a_malformed_fence_term_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let term_file = dir.path().join("fence.term");
        std::fs::write(&term_file, b"not a term").unwrap();
        assert!(Fence::open(term_file).is_err());

        let shard_dir = dir.path().join(".state/shards");
        std::fs::create_dir_all(&shard_dir).unwrap();
        std::fs::write(shard_dir.join("73686172642d31.term"), b"not a term").unwrap();
        assert!(ShardFences::open(dir.path().to_path_buf()).is_err());
    }

    #[tokio::test]
    async fn the_fence_term_is_not_taken_for_a_block() {
        // The block scanner skips directories; the terms live in one.
        let dir = tempfile::tempdir().unwrap();
        ShardFences::open(dir.path().to_path_buf())
            .unwrap()
            .advance("shard-1", 3)
            .await;
        for entry in std::fs::read_dir(dir.path()).unwrap() {
            assert!(entry.unwrap().path().is_dir());
        }
    }

    #[test]
    fn concurrent_term_updates_keep_the_maximum() {
        let epoch = crate::epoch::Epoch::starting_at(0);
        std::thread::scope(|scope| {
            for term in 1..=64 {
                let epoch = &epoch;
                scope.spawn(move || {
                    epoch.observe(term);
                });
            }
        });
        assert_eq!(epoch.load(), 64);
        assert_eq!(epoch.observe(1), 64);
        assert_eq!(epoch.load(), 64);
    }

    #[tokio::test]
    async fn stale_terms_are_rejected_by_write_and_replication() {
        let dir = tempdir().unwrap();
        let server = make_test_server(dir.path());
        assert_eq!(server.observe_master_term("shard-1", 2).await, 0);
        assert_eq!(server.observe_master_term("shard-1", 1).await, 2);
        let write = WriteBlockRequest {
            block_id: "00000000-0000-4000-8000-0000000000f1".into(),
            master_term: 1,
            shard_id: "shard-1".into(),
            ..Default::default()
        };
        let replicate = crate::dfs::ReplicateBlockRequest {
            block_id: "00000000-0000-4000-8000-0000000000f1".into(),
            master_term: 1,
            shard_id: "shard-1".into(),
            ..Default::default()
        };
        assert_eq!(
            server
                .write_block(Request::new(write))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::FailedPrecondition
        );
        assert_eq!(
            server
                .replicate_block(Request::new(replicate))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::FailedPrecondition
        );
        assert_eq!(server.fences.current("shard-1"), 2);
    }

    fn poison_write(term: u64) -> WriteBlockRequest {
        let data = b"00000000-0000-4000-8000-000000000010".to_vec();
        WriteBlockRequest {
            block_id: "00000000-0000-4000-8000-000000000010".into(),
            expected_blake3: blake(&data),
            data,
            master_term: term,
            shard_id: "shard-1".into(),
            ..Default::default()
        }
    }

    // WriteBlock and ReplicateBlock come from clients (and from other
    // ChunkServers forwarding a client's write). A term above the known one
    // must not raise the fence: one request with term u64::MAX would refuse
    // every later write and DELETE of the real leaders, across restarts.
    #[tokio::test]
    async fn a_client_term_above_the_known_term_is_refused_and_not_stored() {
        let dir = tempdir().unwrap();
        let server =
            make_test_server(dir.path()).with_term_wait(std::time::Duration::from_millis(50));
        server.observe_master_term("shard-1", 2).await;
        let status = server
            .write_block(Request::new(poison_write(u64::MAX)))
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::Unavailable);
        assert!(status.message().starts_with("TERM_AHEAD"));
        assert_eq!(server.fences.current("shard-1"), 2);
        assert!(!dir
            .path()
            .join("00000000-0000-4000-8000-000000000010")
            .exists());
        assert_eq!(
            ShardFences::open(dir.path().to_path_buf())
                .unwrap()
                .current("shard-1"),
            2
        );
        // The leader's writes still go through.
        assert!(
            server
                .write_block(Request::new(poison_write(2)))
                .await
                .unwrap()
                .into_inner()
                .success
        );
    }

    #[tokio::test]
    async fn a_forwarded_replication_does_not_raise_the_term() {
        let dir = tempdir().unwrap();
        let server =
            make_test_server(dir.path()).with_term_wait(std::time::Duration::from_millis(50));
        server.observe_master_term("shard-1", 2).await;
        let write = poison_write(u64::MAX);
        let status = server
            .replicate_block(Request::new(crate::dfs::ReplicateBlockRequest {
                block_id: write.block_id,
                data: write.data,
                next_servers: vec![],
                expected_blake3: write.expected_blake3,
                master_term: u64::MAX,
                shard_id: "shard-1".into(),
                restore: false,
                copy_name: 0,
            }))
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::Unavailable);
        assert_eq!(server.fences.current("shard-1"), 2);
        assert!(!dir
            .path()
            .join("00000000-0000-4000-8000-000000000010")
            .exists());
        assert_eq!(
            ShardFences::open(dir.path().to_path_buf())
                .unwrap()
                .current("shard-1"),
            2
        );
    }

    // After a failover the new leader's term reaches the ChunkServer in a
    // heartbeat response. A write of that term waits for it, and asks the
    // heartbeat loop to run at once.
    #[tokio::test]
    async fn a_write_of_a_new_term_waits_for_the_heartbeat_with_it() {
        let dir = tempdir().unwrap();
        // Long enough for the term to be stored (synced) on a loaded disk.
        let server =
            make_test_server(dir.path()).with_term_wait(std::time::Duration::from_secs(60));
        server.observe_master_term("shard-1", 2).await;
        let term_wanted = server.term_wanted();
        let writer_server = server.clone();
        let writer = tokio::spawn(async move {
            writer_server
                .write_block(Request::new(poison_write(3)))
                .await
        });
        tokio::time::timeout(std::time::Duration::from_secs(5), term_wanted.notified())
            .await
            .expect("the write asks for a heartbeat");
        assert!(!writer.is_finished());
        assert_eq!(server.fences.current("shard-1"), 2);
        server.observe_master_term("shard-1", 3).await;
        // Generous: the write syncs its file, slow on a loaded disk.
        let response = tokio::time::timeout(std::time::Duration::from_secs(30), writer)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(response.into_inner().success);
        assert!(dir
            .path()
            .join("00000000-0000-4000-8000-000000000010")
            .exists());
    }

    #[tokio::test]
    async fn fenced_writes_reject_bad_hashes_without_creating_files() {
        let dir = tempdir().unwrap();
        let server = make_test_server(dir.path());
        server.observe_master_term("shard-1", 2).await;
        let write = WriteBlockRequest {
            block_id: "00000000-0000-4000-8000-00000000001b".into(),
            data: b"data".to_vec(),
            expected_blake3: vec![1; 32],
            master_term: 2,
            shard_id: "shard-1".into(),
            ..Default::default()
        };
        let replicate = crate::dfs::ReplicateBlockRequest {
            block_id: "00000000-0000-4000-8000-000000000012".into(),
            data: b"data".to_vec(),
            expected_blake3: vec![1; 32],
            master_term: 2,
            shard_id: "shard-1".into(),
            ..Default::default()
        };
        assert!(
            !server
                .write_block(Request::new(write))
                .await
                .unwrap()
                .into_inner()
                .success
        );
        assert!(
            !server
                .replicate_block(Request::new(replicate))
                .await
                .unwrap()
                .into_inner()
                .success
        );
        assert!(!dir
            .path()
            .join("00000000-0000-4000-8000-00000000001b")
            .exists());
        assert!(!dir
            .path()
            .join("00000000-0000-4000-8000-000000000012")
            .exists());
        let stale = WriteBlockRequest {
            block_id: "00000000-0000-4000-8000-0000000000f2".into(),
            master_term: 1,
            expected_blake3: vec![1; 32],
            shard_id: "shard-1".into(),
            ..Default::default()
        };
        assert_eq!(
            server
                .write_block(Request::new(stale))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::FailedPrecondition
        );
    }

    #[test]
    fn test_ec_reconstruct_shard_logic() {
        // Verify RS reconstruction produces correct shard
        let data = vec![7u8; 4096];
        let shards = dfs_common::erasure::encode(&data, 4, 2).unwrap();

        // Shard 4 (first parity) is "missing"
        let mut opt: Vec<Option<Vec<u8>>> = shards.iter().map(|s| Some(s.clone())).collect();
        opt[4] = None;

        // Reconstruct using the erasure module
        let r = reed_solomon_erasure::galois_8::ReedSolomon::new(4, 2).unwrap();
        r.reconstruct(&mut opt).unwrap();

        let reconstructed = opt[4].as_ref().unwrap();
        assert_eq!(reconstructed, &shards[4]);
    }

    fn make_test_data(size: usize) -> Vec<u8> {
        (0..size).map(|i| (i % 256) as u8).collect()
    }

    #[tokio::test]
    async fn test_write_block_async_creates_file_with_correct_content() {
        let dir = tempfile::TempDir::new().unwrap();
        let server = make_test_server(dir.path());
        let data = b"hello io_uring world";
        write_local(&server, "00000000-0000-4000-8000-000000000107", data).await;
        let written =
            std::fs::read(dir.path().join("00000000-0000-4000-8000-000000000107")).unwrap();
        assert_eq!(written.as_slice(), data.as_ref());
    }

    #[tokio::test]
    async fn a_block_is_stored_with_its_hash_file() {
        let dir = tempfile::TempDir::new().unwrap();
        let server = make_test_server(dir.path());
        let data = make_test_data(3 * integrity::GROUP_LEN as usize + 5);
        write_local(&server, "00000000-0000-4000-8000-00000000010c", &data).await;
        let file =
            std::fs::read(dir.path().join("00000000-0000-4000-8000-00000000010c.b3")).unwrap();
        assert_eq!(file[..32], integrity::hash(&data));
        assert_eq!(file.len(), 32 + 4 * 32, "the root and one value per group");
        // No temporary file is left behind.
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 3); // block, hash file, .state
    }

    #[tokio::test]
    async fn test_read_block_async_returns_correct_data() {
        let dir = tempfile::TempDir::new().unwrap();
        let server = make_test_server(dir.path());
        let data = make_test_data(4096);
        std::fs::write(
            dir.path().join("00000000-0000-4000-8000-000000000011"),
            &data,
        )
        .unwrap();
        let result = server
            .read_block_async("00000000-0000-4000-8000-000000000011", 0, data.len() as u64)
            .await
            .unwrap();
        assert_eq!(result, data);
    }

    #[tokio::test]
    async fn test_read_block_async_partial_read_at_offset() {
        let dir = tempfile::TempDir::new().unwrap();
        let server = make_test_server(dir.path());
        let data = make_test_data(65536);
        std::fs::write(
            dir.path().join("00000000-0000-4000-8000-00000000000f"),
            &data,
        )
        .unwrap();
        let result = server
            .read_block_async("00000000-0000-4000-8000-00000000000f", 32768, 4096)
            .await
            .unwrap();
        assert_eq!(result.len(), 4096);
        assert_eq!(result, data[32768..32768 + 4096].to_vec());
    }

    #[tokio::test]
    async fn read_block_clamps_length_and_rejects_end_offset() {
        let dir = tempfile::TempDir::new().unwrap();
        let server = make_test_server(dir.path());
        std::fs::write(
            dir.path().join("00000000-0000-4000-8000-000000000008"),
            b"abc",
        )
        .unwrap();
        assert_eq!(
            server
                .read_block_async("00000000-0000-4000-8000-000000000008", 1, u64::MAX)
                .await
                .unwrap(),
            b"bc"
        );
        assert!(server
            .read_block_async("00000000-0000-4000-8000-000000000008", 3, 0)
            .await
            .is_err());
    }

    /// The response of a ReadBlock, checked as a reader checks it.
    async fn read_verified_range(
        server: &MyChunkServer,
        block: &str,
        expected: &Hash,
        offset: u64,
        length: u64,
    ) -> Result<Vec<u8>, Status> {
        let resp = server
            .read_block(Request::new(crate::dfs::ReadBlockRequest {
                block_id: block.into(),
                offset,
                length,
            }))
            .await?
            .into_inner();
        integrity::verify(
            expected,
            resp.total_size,
            resp.data_offset,
            &resp.data,
            &resp.outboard,
        )
        .map_err(Status::data_loss)?;
        let from = (offset - resp.data_offset) as usize;
        Ok(resp.data[from..from + length as usize].to_vec())
    }

    const G: usize = integrity::GROUP_LEN as usize;

    #[tokio::test]
    async fn a_range_read_of_a_corrupt_region_fails_verification() {
        let dir = tempfile::TempDir::new().unwrap();
        let server = make_test_server(dir.path());
        let data = make_test_data(4 * G + 100);
        let root = integrity::hash(&data);
        write_local(&server, "00000000-0000-4000-8000-000000000102", &data).await;
        // Corrupt one byte of the third group on disk.
        let mut corrupted = data.clone();
        corrupted[2 * G + 7] ^= 0xff;
        std::fs::write(
            dir.path().join("00000000-0000-4000-8000-000000000102"),
            &corrupted,
        )
        .unwrap();

        let err = read_verified_range(
            &server,
            "00000000-0000-4000-8000-000000000102",
            &root,
            2 * G as u64 + 1,
            10,
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), tonic::Code::DataLoss);
        assert_eq!(
            server.pending_bad_blocks.lock().unwrap().as_slice(),
            ["00000000-0000-4000-8000-000000000102".to_string()],
            "the corrupt copy is reported to the Masters"
        );
        assert_eq!(
            read_verified_range(
                &server,
                "00000000-0000-4000-8000-000000000102",
                &root,
                G as u64 + 3,
                100
            )
            .await
            .unwrap(),
            data[G + 3..G + 103],
            "a range of intact groups is served and verifies"
        );
        assert_eq!(
            read_verified_range(
                &server,
                "00000000-0000-4000-8000-000000000102",
                &root,
                4 * G as u64,
                100
            )
            .await
            .unwrap(),
            data[4 * G..],
            "the last, partial group too"
        );
    }

    /// A ChunkServer that serves bad data with a matching hash file (a
    /// replica corrupted in a way its own check misses, or a buggy server)
    /// is caught by the reader, which checks against the Master's hash.
    #[tokio::test]
    async fn a_reader_catches_data_the_server_did_not() {
        let dir = tempfile::TempDir::new().unwrap();
        let server = make_test_server(dir.path());
        let data = make_test_data(3 * G);
        let root = integrity::hash(&data);
        let mut bad = data.clone();
        bad[G + 1] ^= 1;
        write_local(&server, "00000000-0000-4000-8000-000000000104", &bad).await;
        let err = read_verified_range(
            &server,
            "00000000-0000-4000-8000-000000000104",
            &root,
            G as u64,
            10,
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), tonic::Code::DataLoss);
        assert!(
            read_verified_range(&server, "00000000-0000-4000-8000-000000000104", &root, 0, 0)
                .await
                .is_err()
        );
    }

    /// VERIFY (a reader's report, relayed by the Master) checks the copy
    /// against the Master's hash: a good copy is not reported, a copy with
    /// other bytes (even one consistent with its own hash file) or a missing
    /// one is.
    #[tokio::test]
    async fn verify_reports_only_a_copy_that_fails() {
        let dir = tempfile::TempDir::new().unwrap();
        let server = make_test_server(dir.path());
        let good = "00000000-0000-4000-8000-000000000201";
        let other = "00000000-0000-4000-8000-000000000202";
        let missing = "00000000-0000-4000-8000-000000000203";
        let data = make_test_data(2 * G + 7);
        let root = integrity::hash(&data);
        write_local(&server, good, &data).await;
        write_local(&server, other, b"other bytes").await;
        assert_eq!(server.verify_copy(good, &root).await, Ok(true));
        assert!(server.pending_bad_blocks.lock().unwrap().is_empty());
        assert_eq!(server.verify_copy(other, &root).await, Ok(false));
        assert_eq!(server.verify_copy(missing, &root).await, Ok(false));
        assert_eq!(
            server.pending_bad_blocks.lock().unwrap().as_slice(),
            [other.to_string(), missing.to_string()]
        );
        assert!(server.verify_copy(good, &[]).await.is_err(), "no hash");
    }

    #[tokio::test]
    async fn partial_read_of_a_cold_block_is_verified() {
        let hot_dir = tempfile::TempDir::new().unwrap();
        let cold_dir = tempfile::TempDir::new().unwrap();
        let server = MyChunkServer::new(
            hot_dir.path().to_path_buf(),
            Some(cold_dir.path().to_path_buf()),
            vec![],
            test_tls(),
        );
        let data = make_test_data(3 * G);
        write_local(&server, "00000000-0000-4000-8000-00000000010f", &data).await;
        server
            .move_block_to_cold("00000000-0000-4000-8000-00000000010f")
            .await
            .unwrap();
        assert_eq!(
            read_verified_range(
                &server,
                "00000000-0000-4000-8000-00000000010f",
                &integrity::hash(&data),
                5,
                100
            )
            .await
            .unwrap(),
            data[5..105],
            "the hash file of a cold block is found"
        );
    }

    #[tokio::test]
    async fn the_scrubber_detects_corruption() {
        let hot_dir = tempfile::TempDir::new().unwrap();
        let cold_dir = tempfile::TempDir::new().unwrap();
        let server = MyChunkServer::new(
            hot_dir.path().to_path_buf(),
            Some(cold_dir.path().to_path_buf()),
            vec![],
            test_tls(),
        );
        for id in [
            "00000000-0000-4000-8000-00000000010d",
            "00000000-0000-4000-8000-000000000105",
            "00000000-0000-4000-8000-000000000109",
            "00000000-0000-4000-8000-000000000103",
        ] {
            write_local(&server, id, &make_test_data(2 * G + 9)).await;
        }
        server
            .move_block_to_cold("00000000-0000-4000-8000-000000000103")
            .await
            .unwrap();
        assert!(server.scrub(None).is_empty());

        let flip = |path: std::path::PathBuf, at: usize| {
            let mut bytes = std::fs::read(&path).unwrap();
            bytes[at] ^= 1;
            std::fs::write(&path, bytes).unwrap();
        };
        flip(
            hot_dir.path().join("00000000-0000-4000-8000-000000000105"),
            G + 4,
        );
        flip(
            hot_dir
                .path()
                .join("00000000-0000-4000-8000-000000000109.b3"),
            40,
        ); // a group's value
        flip(
            cold_dir.path().join("00000000-0000-4000-8000-000000000103"),
            0,
        );
        let mut corrupt = server.scrub(None);
        corrupt.sort();
        assert_eq!(
            corrupt,
            [
                "00000000-0000-4000-8000-000000000103",
                "00000000-0000-4000-8000-000000000105",
                "00000000-0000-4000-8000-000000000109"
            ]
        );
    }

    /// A write skips a server of its pipeline that is down, still writes the
    /// copies after it, and names the servers that have one.
    #[tokio::test]
    async fn a_write_skips_a_server_that_is_down() {
        use dfs_common::security::test_certs::TestPki;
        let pki = TestPki::new();
        let tls = || pki.tls(&[Role::ChunkServer]);
        let dirs: Vec<_> = (0..3).map(|_| tempdir().unwrap()).collect();
        let mut servers = Vec::new();
        for dir in &dirs {
            let server = MyChunkServer::new(dir.path().to_path_buf(), None, vec![], tls());
            server.observe_master_term("shard-1", 2).await;
            servers.push(server);
        }
        let last = serve_on_tls(servers.pop().unwrap(), tls()).await;
        let middle = serve_on_tls(servers.pop().unwrap(), tls()).await;
        let first = servers.pop().unwrap();
        // A port nothing listens on.
        let down = {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap().to_string()
        };
        let data = b"data".to_vec();
        let mut write = WriteBlockRequest {
            block_id: "00000000-0000-4000-8000-000000000201".into(),
            data: data.clone(),
            next_servers: vec![down.clone(), last.clone()],
            expected_blake3: blake(&data),
            master_term: 2,
            shard_id: "shard-1".into(),
            ..Default::default()
        };
        let resp = first
            .write_block(Request::new(write.clone()))
            .await
            .unwrap()
            .into_inner();
        assert!(resp.success);
        assert_eq!(resp.downstream, std::slice::from_ref(&last));
        assert_eq!(resp.replica_blake3, vec![blake(&data); 2]);
        assert!(dirs[2].path().join(&write.block_id).exists());

        // Every server's copy is reported through the pipeline.
        write.block_id = "00000000-0000-4000-8000-000000000202".into();
        write.next_servers = vec![middle.clone(), last.clone()];
        let resp = first
            .write_block(Request::new(write.clone()))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(resp.downstream, [middle, last]);
        assert_eq!(resp.replica_blake3, vec![blake(&data); 3]);

        // None of them can be reached: only the first server has a copy.
        write.block_id = "00000000-0000-4000-8000-000000000203".into();
        write.next_servers = vec![down];
        let resp = first
            .write_block(Request::new(write))
            .await
            .unwrap()
            .into_inner();
        assert!(resp.success && resp.downstream.is_empty());
        assert_eq!(resp.replicas_written, 1);
    }

    /// A server that repairs its copy asks every other listed server, and
    /// not itself, also when one address is the start of another.
    #[tokio::test]
    async fn a_repair_asks_the_other_servers() {
        let dir = tempdir().unwrap();
        let server = make_test_server(dir.path()).advertised_as("cs1:50052");
        let listed = ["cs1:50052", "cs11:50052", "cs2:50052"].map(String::from);
        assert_eq!(
            server.repair_sources(listed.to_vec()),
            ["cs11:50052", "cs2:50052"]
        );
    }

    /// CHECK names the blocks that are not there, in either tier, once, to
    /// the Master that asked.
    #[tokio::test]
    async fn a_check_names_the_blocks_that_are_gone() {
        let (hot, cold) = (tempdir().unwrap(), tempdir().unwrap());
        let server = MyChunkServer::new(
            hot.path().into(),
            Some(cold.path().into()),
            vec![],
            test_tls(),
        );
        let id = |n: u32| format!("00000000-0000-4000-8000-0000000003{n:02}");
        write_local(&server, &id(1), b"hot").await;
        write_local(&server, &id(2), b"cold").await;
        server.move_block_to_cold(&id(2)).await.unwrap();
        server.check_held("m1", &[id(1), id(2), id(3), "../x".into()]);
        assert!(server.take_absent_blocks("m2").is_empty());
        assert_eq!(server.take_absent_blocks("m1"), [id(3)]);
        assert!(server.take_absent_blocks("m1").is_empty());
    }

    /// What becomes of a forwarded block at one server (BlockWrite.tla).
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Fate {
        Acknowledges,
        /// It stores and forwards the block, but its answer is lost.
        LosesTheAnswer,
        DoesNotStore,
    }

    /// A ChunkServer to which a forwarded block has a given fate.
    struct Fated(MyChunkServer, Fate);

    #[tonic::async_trait]
    impl ChunkServerService for Fated {
        async fn write_block(
            &self,
            _: Request<WriteBlockRequest>,
        ) -> Result<Response<WriteBlockResponse>, Status> {
            Err(Status::unimplemented("test"))
        }

        async fn read_block(
            &self,
            _: Request<ReadBlockRequest>,
        ) -> Result<Response<ReadBlockResponse>, Status> {
            Err(Status::unimplemented("test"))
        }

        async fn replicate_block(
            &self,
            request: Request<crate::dfs::ReplicateBlockRequest>,
        ) -> Result<Response<crate::dfs::ReplicateBlockResponse>, Status> {
            if self.1 == Fate::DoesNotStore {
                return Err(Status::unavailable("test: down"));
            }
            let response = self.0.replicate_block(request).await?;
            if self.1 == Fate::LosesTheAnswer {
                return Err(Status::unavailable("test: answer lost"));
            }
            Ok(response)
        }
    }

    /// The pipeline's part of BlockWrite.tla, for every fate of the servers
    /// after the first: the servers named in the response hold the block and
    /// each one is named once, whoever acknowledged is named, and a server
    /// that fails does not keep the block from the ones after it.
    #[tokio::test]
    async fn a_write_names_only_servers_that_hold_the_block() {
        use crate::dfs::chunk_server_service_server::ChunkServerServiceServer;
        use dfs_common::security::test_certs::TestPki;
        use Fate::*;
        let fates = [Acknowledges, LosesTheAnswer, DoesNotStore];
        let pki = TestPki::new();
        let tls = pki.tls(&[Role::ChunkServer]);
        let mut runs = 0;
        for second in fates {
            for third in fates {
                for fourth in fates {
                    let chain = [second, third, fourth];
                    let dirs: Vec<_> = (0..4).map(|_| tempdir().unwrap()).collect();
                    let mut addrs = Vec::new();
                    for (dir, fate) in dirs[1..].iter().zip(chain) {
                        let server =
                            MyChunkServer::new(dir.path().into(), None, vec![], tls.clone());
                        server.observe_master_term("shard-1", 2).await;
                        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                        addrs.push(listener.local_addr().unwrap().to_string());
                        tokio::spawn(
                            tls.grpc_server()
                                .add_service(ChunkServerServiceServer::new(Fated(server, fate)))
                                .serve_with_incoming(tls.grpc_incoming(listener).unwrap()),
                        );
                    }
                    let first =
                        MyChunkServer::new(dirs[0].path().into(), None, vec![], tls.clone());
                    first.observe_master_term("shard-1", 2).await;
                    let block_id = "00000000-0000-4000-8000-000000000204";
                    let resp = first
                        .write_block(Request::new(WriteBlockRequest {
                            block_id: block_id.into(),
                            data: b"data".to_vec(),
                            next_servers: addrs.clone(),
                            expected_blake3: blake(b"data"),
                            master_term: 2,
                            shard_id: "shard-1".into(),
                            ..Default::default()
                        }))
                        .await
                        .unwrap()
                        .into_inner();
                    assert!(resp.success, "{chain:?}");
                    assert_eq!(resp.replica_blake3.len(), resp.downstream.len() + 1);
                    assert!(resp.replica_blake3.iter().all(|h| *h == blake(b"data")));
                    let holds = |i: usize| dirs[i + 1].path().join(block_id).exists();
                    let mut lost = false;
                    for (i, (addr, fate)) in addrs.iter().zip(chain).enumerate() {
                        let named = resp.downstream.iter().filter(|a| *a == addr).count();
                        assert!(named <= 1, "{chain:?}: {:?}", resp.downstream);
                        assert!(named == 0 || holds(i), "{chain:?}: {i} is named");
                        assert_eq!(holds(i), fate != DoesNotStore, "{chain:?}: {i}");
                        // After a lost answer the servers behind it may hold
                        // the block already, and refuse it as a rewrite.
                        if fate == Acknowledges && !lost {
                            assert_eq!(named, 1, "{chain:?}: {i} is not named");
                        }
                        lost |= fate == LosesTheAnswer;
                    }
                    runs += 1;
                }
            }
        }
        assert_eq!(runs, 27);
    }

    /// Blocks are write-once: neither a client's WriteBlock nor a
    /// ReplicateBlock replaces (or appends to) a block a server holds, even
    /// with the right hash for the new bytes.
    #[tokio::test]
    async fn a_sealed_block_is_never_rewritten() {
        let dir = tempdir().unwrap();
        let server = make_test_server(dir.path());
        server.observe_master_term("shard-1", 2).await;
        let write = |data: &[u8]| WriteBlockRequest {
            block_id: "00000000-0000-4000-8000-000000000100".into(),
            data: data.to_vec(),
            expected_blake3: blake(data),
            master_term: 2,
            shard_id: "shard-1".into(),
            ..Default::default()
        };
        let first = server
            .write_block(Request::new(write(b"first")))
            .await
            .unwrap()
            .into_inner();
        assert!(first.success);
        assert_eq!(first.replica_blake3, [blake(b"first")]);

        for data in [&b"second"[..], b"first", b"first and more"] {
            let resp = server
                .write_block(Request::new(write(data)))
                .await
                .unwrap()
                .into_inner();
            assert!(!resp.success);
            assert!(
                resp.error_message.starts_with("BLOCK_EXISTS"),
                "{}",
                resp.error_message
            );
            let resp = server
                .replicate_block(Request::new(crate::dfs::ReplicateBlockRequest {
                    block_id: "00000000-0000-4000-8000-000000000100".into(),
                    data: data.to_vec(),
                    expected_blake3: blake(data),
                    master_term: 2,
                    shard_id: "shard-1".into(),
                    ..Default::default()
                }))
                .await
                .unwrap()
                .into_inner();
            assert!(!resp.success);
            assert!(
                resp.error_message.starts_with("BLOCK_EXISTS"),
                "{}",
                resp.error_message
            );
        }
        assert!(server
            .create_unfenced(
                "00000000-0000-4000-8000-000000000100",
                b"second",
                integrity::hash(b"second")
            )
            .await
            .is_err());
        assert_eq!(
            std::fs::read(dir.path().join("00000000-0000-4000-8000-000000000100")).unwrap(),
            b"first"
        );
        server
            .read_verified("00000000-0000-4000-8000-000000000100")
            .unwrap();
    }

    /// Of concurrent writes of one block id, exactly one creates it.
    #[tokio::test]
    async fn concurrent_writes_of_one_block_create_it_once() {
        let dir = tempdir().unwrap();
        let server = make_test_server(dir.path());
        let writes = (0..8u8).map(|i| {
            let server = server.clone();
            async move {
                let data = vec![i; 1000 + i as usize];
                server
                    .create_unfenced(
                        "00000000-0000-4000-8000-000000000108",
                        &data,
                        integrity::hash(&data),
                    )
                    .await
                    .is_ok()
            }
        });
        let created = futures_util::future::join_all(writes).await;
        assert_eq!(created.iter().filter(|ok| **ok).count(), 1);
        server
            .read_verified("00000000-0000-4000-8000-000000000108")
            .expect("the winner's hash file is the one installed");
    }

    /// A repair runs under the block's lock and only for a block the server
    /// still holds: it cannot bring back a block a DELETE removed.
    #[tokio::test]
    async fn a_repair_does_not_bring_back_a_deleted_block() {
        let dir = tempdir().unwrap();
        let server = make_test_server(dir.path());
        server.observe_master_term("shard-1", 2).await;
        let id = "00000000-0000-4000-8000-000000000301";
        let data = make_test_data(G + 1);
        write_local(&server, id, &data).await;
        let lock = server.block_lock(id).lock().await;
        let repair = {
            let server = server.clone();
            let data = data.clone();
            let root = integrity::hash(&data);
            tokio::spawn(async move { server.repair(id, data, &root).await })
        };
        let delete = {
            let server = server.clone();
            tokio::spawn(async move { server.delete_block("shard-1", 2, id).await })
        };
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(!repair.is_finished() && !delete.is_finished(), "both wait");
        drop(lock);
        let (repair, delete) = (repair.await.unwrap(), delete.await.unwrap().unwrap());
        assert!(delete);
        if repair.is_err() {
            assert!(
                !server.holds(id),
                "the delete came first: nothing is repaired"
            );
        }
        // Whichever ran first, the block is deleted in the end.
        assert!(!server.holds(id));
        assert!(server
            .repair(id, data.clone(), &integrity::hash(&data))
            .await
            .unwrap_err()
            .contains("gone"));
        assert!(!server.holds(id));
    }

    /// A REPLICATE (restore) to a block the server holds keeps a good copy,
    /// and replaces a corrupt one (junk, even consistent with its own hash
    /// file) only with data that has the recorded BLAKE3, under the fence.
    /// A client's write, or a pipeline copy, to a held block is refused.
    #[tokio::test]
    async fn a_replicate_keeps_a_good_copy_and_replaces_a_corrupt_one() {
        let dir = tempdir().unwrap();
        let server = make_test_server(dir.path());
        server.observe_master_term("shard-1", 2).await;
        let data = make_test_data(2 * G + 3);
        let replicate = |id: &str, data: &[u8], expected: &[u8], term: u64, restore: bool| {
            let server = server.clone();
            let request = crate::dfs::ReplicateBlockRequest {
                block_id: id.into(),
                data: data.to_vec(),
                expected_blake3: expected.to_vec(),
                master_term: term,
                shard_id: "shard-1".into(),
                restore,
                ..Default::default()
            };
            async move { server.replicate_block(Request::new(request)).await }
        };
        let good = "00000000-0000-4000-8000-000000000311";
        write_local(&server, good, &data).await;
        let resp = replicate(good, &data, &blake(&data), 2, true)
            .await
            .unwrap()
            .into_inner();
        assert!(resp.success, "{}", resp.error_message);
        assert_eq!(resp.replica_blake3, [blake(&data)]);

        let junk = "00000000-0000-4000-8000-000000000312";
        write_local(&server, junk, b"junk").await;
        for (data, expected, term, restore) in [
            (&b"other"[..], blake(&data), 2, true), // not the recorded bytes
            (&data[..], blake(&data), 1, true),     // a deposed leader's
            (&data[..], blake(&data), 2, false),    // a pipeline copy
        ] {
            let refused = match replicate(junk, data, &expected, term, restore).await {
                Ok(resp) => !resp.into_inner().success,
                Err(_) => true,
            };
            assert!(refused, "term {} restore {}", term, restore);
            assert_eq!(std::fs::read(dir.path().join(junk)).unwrap(), b"junk");
        }
        let write = server
            .write_block(Request::new(WriteBlockRequest {
                block_id: junk.into(),
                data: data.clone(),
                expected_blake3: blake(&data),
                master_term: 2,
                shard_id: "shard-1".into(),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(write.error_message.contains("BLOCK_EXISTS"));
        assert_eq!(std::fs::read(dir.path().join(junk)).unwrap(), b"junk");

        let resp = replicate(junk, &data, &blake(&data), 2, true)
            .await
            .unwrap()
            .into_inner();
        assert!(resp.success, "{}", resp.error_message);
        assert_eq!(resp.replica_blake3, [blake(&data)]);
        assert_eq!(
            server.read_verified(junk).unwrap(),
            (data.clone(), integrity::hash(&data))
        );
        assert_eq!(
            std::fs::read_dir(dir.path()).unwrap().count(),
            5,
            "two blocks, their hash files and .state: no temporary file"
        );
    }

    /// A crash can leave temporary files, a block whose hash file was not
    /// renamed into place, or a hash file without its block: the next start
    /// removes the temporaries and the orphan and recomputes the hash file.
    #[tokio::test]
    async fn startup_recovers_the_files_a_crash_leaves() {
        let hot = tempdir().unwrap();
        let cold = tempdir().unwrap();
        let unsealed = "00000000-0000-4000-8000-000000000321";
        let orphan = "00000000-0000-4000-8000-000000000322";
        let sealed = "00000000-0000-4000-8000-000000000323";
        let data = make_test_data(3 * G + 9);
        {
            let server = MyChunkServer::new(
                hot.path().to_path_buf(),
                Some(cold.path().to_path_buf()),
                vec![],
                test_tls(),
            );
            server.observe_master_term("shard-1", 3).await;
            write_local(&server, sealed, b"sealed").await;
            write_local(&server, orphan, b"gone").await;
            write_local(&server, unsealed, &data).await;
            server.move_block_to_cold(unsealed).await.unwrap();
        }
        let hot_files = |dir: &std::path::Path| {
            let mut names: Vec<String> = std::fs::read_dir(dir)
                .unwrap()
                .map(|e| e.unwrap().file_name().into_string().unwrap())
                .collect();
            names.sort();
            names
        };
        let before = hot_files(hot.path());
        std::fs::remove_file(cold.path().join(format!("{}.b3", unsealed))).unwrap();
        std::fs::remove_file(hot.path().join(orphan)).unwrap();
        for leftover in [
            format!("{}.77.0.tmp", sealed),
            format!("{}.b3.77.1.tmp", unsealed),
        ] {
            std::fs::write(hot.path().join(&leftover), b"partial").unwrap();
            std::fs::write(cold.path().join(&leftover), b"partial").unwrap();
        }

        let server = MyChunkServer::new(
            hot.path().to_path_buf(),
            Some(cold.path().to_path_buf()),
            vec![],
            test_tls(),
        );
        assert_eq!(
            server.read_verified(unsealed).unwrap(),
            (data.clone(), integrity::hash(&data))
        );
        assert_eq!(server.read_verified(sealed).unwrap().0, b"sealed");
        let expected: Vec<String> = before
            .into_iter()
            .filter(|name| !name.starts_with(orphan))
            .collect();
        assert_eq!(hot_files(hot.path()), expected);
        assert_eq!(
            hot_files(cold.path()),
            [unsealed.to_string(), format!("{}.b3", unsealed)]
        );
        assert_eq!(server.fences.current("shard-1"), 3);
        assert!(server.scrub(None).is_empty());
    }

    /// A repair replaces a corrupt copy only with the recorded bytes.
    #[tokio::test]
    async fn a_repair_restores_only_the_recorded_bytes() {
        let dir = tempdir().unwrap();
        let server = make_test_server(dir.path());
        let data = make_test_data(2 * G);
        let root = integrity::hash(&data);
        write_local(&server, "00000000-0000-4000-8000-000000000101", &data).await;
        std::fs::write(
            dir.path().join("00000000-0000-4000-8000-000000000101"),
            b"garbage",
        )
        .unwrap();
        assert!(server
            .repair(
                "00000000-0000-4000-8000-000000000101",
                b"other".to_vec(),
                &root
            )
            .await
            .is_err());
        assert_eq!(
            std::fs::read(dir.path().join("00000000-0000-4000-8000-000000000101")).unwrap(),
            b"garbage"
        );
        server
            .repair("00000000-0000-4000-8000-000000000101", data.clone(), &root)
            .await
            .unwrap();
        assert_eq!(
            server
                .read_verified("00000000-0000-4000-8000-000000000101")
                .unwrap(),
            (data, root)
        );
    }

    #[tokio::test]
    async fn test_move_block_to_cold() {
        let hot_dir = tempfile::TempDir::new().unwrap();
        let cold_dir = tempfile::TempDir::new().unwrap();
        let server = MyChunkServer::new(
            hot_dir.path().to_path_buf(),
            Some(cold_dir.path().to_path_buf()),
            vec![],
            test_tls(),
        );
        let data = b"cold block data";
        write_local(&server, "00000000-0000-4000-8000-00000000000a", data).await;
        assert!(
            hot_dir
                .path()
                .join("00000000-0000-4000-8000-00000000000a")
                .exists(),
            "should be in hot dir after write"
        );
        server
            .move_block_to_cold("00000000-0000-4000-8000-00000000000a")
            .await
            .unwrap();
        assert!(
            !hot_dir
                .path()
                .join("00000000-0000-4000-8000-00000000000a")
                .exists(),
            "should no longer be in hot dir"
        );
        assert!(
            cold_dir
                .path()
                .join("00000000-0000-4000-8000-00000000000a")
                .exists(),
            "should now be in cold dir"
        );
    }

    /// The two rules of formal/tla/CopyNames.tla, for every name that a copy
    /// here can have and every name in a command: a copy never gets a lower
    /// name, and a DELETE is for a name.
    #[tokio::test]
    async fn a_copy_keeps_the_highest_name_and_is_deleted_by_it() {
        let id = "00000000-0000-4000-8000-000000000021";
        for held in [None, Some(0), Some(1), Some(2), Some(3)] {
            for name in 0..=3 {
                let dir = tempfile::TempDir::new().unwrap();
                let server = MyChunkServer::new(dir.path().to_path_buf(), None, vec![], test_tls());
                server.observe_master_term("shard-1", 1).await;
                let copy = |copy_name| {
                    server.replicate_block(Request::new(crate::dfs::ReplicateBlockRequest {
                        block_id: id.into(),
                        data: b"data".to_vec(),
                        next_servers: vec![],
                        expected_blake3: blake(b"data"),
                        master_term: 1,
                        shard_id: "shard-1".into(),
                        restore: true,
                        copy_name,
                    }))
                };
                let now = || {
                    let held = dir.path().join(id).exists();
                    held.then(|| copy_name::read(dir.path(), id).unwrap())
                };
                if let Some(held) = held {
                    // The write of a client gives no name.
                    write_local(&server, id, b"data").await;
                    copy(held).await.unwrap();
                }
                assert_eq!(now(), held);

                let newer = held.is_some_and(|held| held > name);
                assert_eq!(copy(name).await.is_err(), newer, "{name} onto {held:?}");
                let kept = if newer { held } else { Some(name) };
                assert_eq!(now(), kept, "{name} onto {held:?}");

                for other in (0..=4).filter(|n| Some(*n) != kept) {
                    assert!(server
                        .delete_copy("shard-1", 1, id, Some(other))
                        .await
                        .unwrap());
                    assert_eq!(now(), kept, "a DELETE of {other}");
                }
                assert!(server.delete_copy("shard-1", 1, id, kept).await.unwrap());
                assert_eq!(now(), None);
                assert_eq!(
                    std::fs::read_dir(dir.path())
                        .unwrap()
                        .filter(|e| {
                            e.as_ref()
                                .unwrap()
                                .file_name()
                                .to_str()
                                .unwrap()
                                .starts_with(id)
                        })
                        .count(),
                    0,
                    "nothing is left"
                );
            }
        }
    }

    /// Names are found again after a restart, also those of cold blocks. One
    /// without a copy, from a power failure, is not.
    #[test]
    fn names_of_copies_survive_a_restart() {
        let (hot, cold) = (
            tempfile::TempDir::new().unwrap(),
            tempfile::TempDir::new().unwrap(),
        );
        let id = |n: u8| format!("00000000-0000-4000-8000-0000000000{n:02}");
        for (n, dir) in [(1, Some(&hot)), (2, Some(&cold)), (3, None)] {
            if let Some(dir) = dir {
                std::fs::write(dir.path().join(id(n)), b"data").unwrap();
            }
            copy_name::write(hot.path(), &id(n), 7).unwrap();
        }
        let start = || {
            let (hot, cold) = (hot.path().to_path_buf(), cold.path().to_path_buf());
            MyChunkServer::new(hot, Some(cold), vec![], test_tls())
        };
        drop(start());
        let names = [1, 2, 3].map(|n| copy_name::read(hot.path(), &id(n)).unwrap());
        assert_eq!(names, [7, 7, 0]);
    }

    // A DELETE from an old leader must not remove a copy once a newer term is
    // known (a newer leader may have placed that copy here).
    #[tokio::test]
    async fn test_delete_block_ignores_stale_term() {
        let dir = tempfile::TempDir::new().unwrap();
        let server = MyChunkServer::new(dir.path().to_path_buf(), None, vec![], test_tls());
        write_local(&server, "00000000-0000-4000-8000-000000000003", b"data").await;
        server.observe_master_term("shard-1", 2).await;

        assert!(!server
            .delete_block("shard-1", 1, "00000000-0000-4000-8000-000000000003")
            .await
            .unwrap());
        assert!(
            dir.path()
                .join("00000000-0000-4000-8000-000000000003")
                .exists(),
            "stale DELETE must not delete"
        );

        assert!(server
            .delete_block("shard-1", 2, "00000000-0000-4000-8000-000000000003")
            .await
            .unwrap());
        assert!(!dir
            .path()
            .join("00000000-0000-4000-8000-000000000003")
            .exists());
        assert!(!dir
            .path()
            .join("00000000-0000-4000-8000-000000000003.b3")
            .exists());
        // Deleting an absent block succeeds (a retried DELETE).
        assert!(server
            .delete_block("shard-1", 2, "00000000-0000-4000-8000-000000000003")
            .await
            .unwrap());
    }

    #[tokio::test]
    async fn test_read_block_finds_cold_block() {
        let hot_dir = tempfile::TempDir::new().unwrap();
        let cold_dir = tempfile::TempDir::new().unwrap();
        let server = MyChunkServer::new(
            hot_dir.path().to_path_buf(),
            Some(cold_dir.path().to_path_buf()),
            vec![],
            test_tls(),
        );
        let data: Vec<u8> = (0u8..16).collect();
        // Write directly to cold dir to simulate an already-migrated block
        std::fs::write(
            cold_dir.path().join("00000000-0000-4000-8000-00000000000b"),
            &data,
        )
        .unwrap();
        let result = server
            .read_block_async("00000000-0000-4000-8000-00000000000b", 0, data.len() as u64)
            .await
            .unwrap();
        assert_eq!(result, data);
    }

    #[tokio::test]
    async fn shards_fence_terms_independently() {
        let dir = tempdir().unwrap();
        let server =
            make_test_server(dir.path()).with_term_wait(std::time::Duration::from_millis(50));

        // Independent Raft groups advance to different terms (e.g. shard-1=13, shard-3=18).
        assert_eq!(server.observe_master_term("shard-1", 13).await, 0);
        assert_eq!(server.observe_master_term("shard-3", 18).await, 0);

        // Writes and replications for shard-1 at term 13 must succeed even though shard-3 is at 18.
        let s1_write = WriteBlockRequest {
            block_id: "00000000-0000-4000-8000-000000000013".into(),
            data: b"shard-1-data".to_vec(),
            expected_blake3: blake(b"shard-1-data"),
            master_term: 13,
            shard_id: "shard-1".into(),
            ..Default::default()
        };
        assert!(
            server
                .write_block(Request::new(s1_write))
                .await
                .expect("shard-1 write at its own term must succeed")
                .into_inner()
                .success
        );

        let s1_repl = crate::dfs::ReplicateBlockRequest {
            block_id: "00000000-0000-4000-8000-000000000014".into(),
            data: b"shard-1-repl".to_vec(),
            expected_blake3: blake(b"shard-1-repl"),
            master_term: 13,
            shard_id: "shard-1".into(),
            ..Default::default()
        };
        assert!(
            server
                .replicate_block(Request::new(s1_repl))
                .await
                .expect("shard-1 replication at its own term must succeed")
                .into_inner()
                .success
        );

        // Stale terms within each shard are still fenced off.
        let s1_stale = WriteBlockRequest {
            block_id: "00000000-0000-4000-8000-000000000015".into(),
            data: b"stale".to_vec(),
            expected_blake3: blake(b"stale"),
            master_term: 12,
            shard_id: "shard-1".into(),
            ..Default::default()
        };
        assert_eq!(
            server
                .write_block(Request::new(s1_stale))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::FailedPrecondition
        );

        let s3_stale = WriteBlockRequest {
            block_id: "00000000-0000-4000-8000-000000000018".into(),
            data: b"stale".to_vec(),
            expected_blake3: blake(b"stale"),
            master_term: 13,
            shard_id: "shard-3".into(),
            ..Default::default()
        };
        assert_eq!(
            server
                .write_block(Request::new(s3_stale))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::FailedPrecondition
        );

        // shard-3 at term 18 succeeds.
        let s3_write = WriteBlockRequest {
            block_id: "00000000-0000-4000-8000-000000000017".into(),
            data: b"shard-3-data".to_vec(),
            expected_blake3: blake(b"shard-3-data"),
            master_term: 18,
            shard_id: "shard-3".into(),
            ..Default::default()
        };
        assert!(
            server
                .write_block(Request::new(s3_write))
                .await
                .expect("shard-3 write at its own term must succeed")
                .into_inner()
                .success
        );

        // Per-shard DELETE fencing: stale shard-1 term 12 ignored, current shard-1 term 13 succeeds.
        assert!(!server
            .delete_block("shard-1", 12, "00000000-0000-4000-8000-000000000013")
            .await
            .unwrap());
        assert!(dir
            .path()
            .join("00000000-0000-4000-8000-000000000013")
            .exists());
        assert!(server
            .delete_block("shard-1", 13, "00000000-0000-4000-8000-000000000013")
            .await
            .unwrap());
        assert!(!dir
            .path()
            .join("00000000-0000-4000-8000-000000000013")
            .exists());
    }

    /// A block id names a file in the storage directory: one that is a path
    /// (or anything but the UUID the Master generates) is refused by every
    /// entry point, and nothing is created, read or deleted outside the
    /// storage directory.
    #[tokio::test]
    async fn block_ids_that_are_not_uuids_are_refused_everywhere() {
        let outside = tempdir().unwrap();
        let root = tempdir().unwrap();
        let storage = root.path().join("storage");
        let cold = root.path().join("cold");
        let server = MyChunkServer::new(storage.clone(), Some(cold), vec![], test_tls());
        server.observe_master_term("shard-1", 2).await;
        let victim = outside.path().join("victim");
        std::fs::write(&victim, b"keep me").unwrap();
        let bad_ids = [
            victim.to_str().unwrap().to_string(),
            "../victim".to_string(),
            format!(
                "../../{}/victim",
                outside.path().file_name().unwrap().to_str().unwrap()
            ),
            "a/b".to_string(),
            "..".to_string(),
            "x.meta".to_string(),
            "00000000-0000-4000-8000-00000000000A".to_string(),
        ];
        let issuer = Issuer {
            shard_id: "shard-1",
            term: 2,
        };
        for id in &bad_ids {
            let write = server
                .write_block(Request::new(WriteBlockRequest {
                    block_id: id.clone(),
                    data: b"evil".to_vec(),
                    expected_blake3: blake(b"evil"),
                    master_term: 2,
                    shard_id: "shard-1".into(),
                    ..Default::default()
                }))
                .await
                .unwrap_err();
            assert_eq!(write.code(), tonic::Code::InvalidArgument, "{}", id);
            let replicate = server
                .replicate_block(Request::new(crate::dfs::ReplicateBlockRequest {
                    block_id: id.clone(),
                    data: b"evil".to_vec(),
                    expected_blake3: blake(b"evil"),
                    master_term: 2,
                    shard_id: "shard-1".into(),
                    ..Default::default()
                }))
                .await
                .unwrap_err();
            assert_eq!(replicate.code(), tonic::Code::InvalidArgument, "{}", id);
            let read = server
                .read_block(Request::new(crate::dfs::ReadBlockRequest {
                    block_id: id.clone(),
                    offset: 0,
                    length: 0,
                }))
                .await
                .unwrap_err();
            assert_eq!(read.code(), tonic::Code::InvalidArgument, "{}", id);
            assert_eq!(
                server
                    .delete_block("shard-1", 2, id)
                    .await
                    .unwrap_err()
                    .kind(),
                std::io::ErrorKind::InvalidInput,
                "{}",
                id
            );
            assert!(server.move_block_to_cold(id).await.is_err(), "{}", id);
            assert!(server
                .initiate_replication(issuer, id, "127.0.0.1:1", &[0; 32], 0)
                .await
                .is_err());
            let ok = "00000000-0000-4000-8000-0000000000ee";
            assert!(server
                .encode_to_ec(issuer, id, ok, 1, 1, &["x".into(), "y".into()], &[0; 32])
                .await
                .is_err());
            assert!(server
                .encode_to_ec(issuer, ok, id, 1, 1, &["x".into(), "y".into()], &[0; 32])
                .await
                .is_err());
            assert!(server
                .reconstruct_ec_shard(
                    id.clone(),
                    0,
                    1,
                    1,
                    vec![String::new(); 2],
                    EcRecord {
                        blake3: vec![0; 32],
                        shard_blake3: vec![vec![0; 32]; 2],
                        original_size: 1,
                    },
                    0,
                )
                .await
                .is_err());
            assert!(server.recover_block(id).await.is_err());
        }
        assert_eq!(std::fs::read(&victim).unwrap(), b"keep me");
        assert_eq!(std::fs::read_dir(outside.path()).unwrap().count(), 1);
        assert_eq!(
            std::fs::read_dir(root.path()).unwrap().count(),
            2,
            "storage and cold only"
        );
        // A heartbeat's invalid shard id is ignored.
        assert_eq!(server.observe_master_term("../x", 9).await, 0);
    }

    /// Serves `server` on a local TLS port, as the binary does; returns the
    /// address.
    /// RECONSTRUCT_EC_SHARD writes a shard only if the shards decode to the
    /// block's recorded BLAKE3, not just when each matches its own hash.
    #[tokio::test]
    async fn a_reconstructed_shard_must_decode_to_the_recorded_block() {
        let pki = dfs_common::security::test_certs::TestPki::new();
        let id = "00000000-0000-4000-8000-000000000001";
        let data = make_test_data(3 * G + 11);
        let shards = dfs_common::erasure::encode(&data, 2, 1).unwrap();
        let mut sources = vec![String::new()];
        let mut dirs = Vec::new();
        for shard in &shards[1..] {
            let dir = tempdir().unwrap();
            let server = MyChunkServer::new(
                dir.path().to_path_buf(),
                None,
                vec![],
                pki.tls(&[Role::ChunkServer]),
            );
            write_local(&server, id, shard).await;
            sources.push(serve_on_tls(server, pki.tls(&[Role::ChunkServer])).await);
            dirs.push(dir);
        }
        let record = |data: &[u8]| EcRecord {
            blake3: blake(data),
            shard_blake3: shards.iter().map(|s| blake(s)).collect(),
            original_size: data.len() as u64,
        };
        let dir = tempdir().unwrap();
        let target = MyChunkServer::new(
            dir.path().to_path_buf(),
            None,
            vec![],
            pki.tls(&[Role::ChunkServer]),
        );
        let mut other = data.clone();
        other[1] ^= 1;
        let err = target
            .reconstruct_ec_shard(id.into(), 0, 2, 1, sources.clone(), record(&other), 0)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("does not decode"), "{}", err);
        assert!(!target.holds(id));
        target
            .reconstruct_ec_shard(id.into(), 0, 2, 1, sources.clone(), record(&data), 0)
            .await
            .unwrap();
        let path = dir.path().join(id);
        assert_eq!(std::fs::read(&path).unwrap(), shards[0]);

        // In place: a shard that is corrupt is replaced, a good one gets the
        // name, and an older command does nothing.
        let again = |name| {
            let sources = sources.clone();
            target.reconstruct_ec_shard(id.into(), 0, 2, 1, sources, record(&data), name)
        };
        std::fs::write(&path, b"not the shard").unwrap();
        again(3).await.unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), shards[0]);
        assert_eq!(copy_name::read(dir.path(), id).unwrap(), 3);
        again(4).await.unwrap();
        assert_eq!(copy_name::read(dir.path(), id).unwrap(), 4);
        assert!(again(2).await.is_err());
    }

    /// A Config Server that answers FetchShardMap as the leader, or refuses
    /// it naming `leader`; counts the requests.
    struct FakeConfig {
        leader: Option<String>,
        calls: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[tonic::async_trait]
    impl crate::dfs::config_service_server::ConfigService for FakeConfig {
        async fn fetch_shard_map(
            &self,
            _: tonic::Request<crate::dfs::FetchShardMapRequest>,
        ) -> Result<tonic::Response<crate::dfs::FetchShardMapResponse>, Status> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            match &self.leader {
                Some(leader) => Err(Status::failed_precondition(format!(
                    "Not Leader|{}",
                    leader
                ))),
                None => Ok(tonic::Response::new(Default::default())),
            }
        }
        async fn register_master(
            &self,
            _: tonic::Request<crate::dfs::RegisterMasterRequest>,
        ) -> Result<tonic::Response<crate::dfs::RegisterMasterResponse>, Status> {
            Err(Status::unimplemented(""))
        }
        async fn shard_heartbeat(
            &self,
            _: tonic::Request<crate::dfs::ShardHeartbeatRequest>,
        ) -> Result<tonic::Response<crate::dfs::ShardHeartbeatResponse>, Status> {
            Err(Status::unimplemented(""))
        }
        async fn begin_split(
            &self,
            _: tonic::Request<crate::dfs::BeginSplitRequest>,
        ) -> Result<tonic::Response<crate::dfs::BeginSplitResponse>, Status> {
            Err(Status::unimplemented(""))
        }
        async fn decide_split(
            &self,
            _: tonic::Request<crate::dfs::DecideSplitRequest>,
        ) -> Result<tonic::Response<crate::dfs::DecideSplitResponse>, Status> {
            Err(Status::unimplemented(""))
        }
        async fn get_split(
            &self,
            _: tonic::Request<crate::dfs::GetSplitRequest>,
        ) -> Result<tonic::Response<crate::dfs::GetSplitResponse>, Status> {
            Err(Status::unimplemented(""))
        }
    }

    async fn serve_config(fake: FakeConfig, tls: ClusterTls) -> String {
        use crate::dfs::config_service_server::ConfigServiceServer;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let incoming = tls.grpc_incoming(listener).unwrap();
        tokio::spawn(
            tls.grpc_server()
                .add_service(ConfigServiceServer::new(fake))
                .serve_with_incoming(incoming),
        );
        addr.to_string()
    }

    /// A follower's "Not Leader|addr" sends the request to the leader it
    /// names, even one the ChunkServer was not given, and the next refresh
    /// asks that leader first: the follower is asked once.
    #[tokio::test]
    async fn the_shard_map_is_fetched_from_the_config_leader() {
        let pki = dfs_common::security::test_certs::TestPki::new();
        let count = || Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (to_leader, to_follower) = (count(), count());
        let leader = serve_config(
            FakeConfig {
                leader: None,
                calls: to_leader.clone(),
            },
            pki.tls(&[Role::ConfigServer]),
        )
        .await;
        let follower = serve_config(
            FakeConfig {
                leader: Some(leader),
                calls: to_follower.clone(),
            },
            pki.tls(&[Role::ConfigServer]),
        )
        .await;
        let dir = tempdir().unwrap();
        let server = MyChunkServer::new(
            dir.path().to_path_buf(),
            None,
            vec![follower],
            pki.tls(&[Role::ChunkServer]),
        );
        server.refresh_shard_map().await.unwrap();
        server.refresh_shard_map().await.unwrap();
        use std::sync::atomic::Ordering::SeqCst;
        assert_eq!(to_follower.load(SeqCst), 1);
        assert_eq!(to_leader.load(SeqCst), 2);
    }

    /// With a rate, a scrub takes at least the bytes read / the rate.
    #[tokio::test]
    async fn the_scrubber_reads_at_most_its_rate() {
        let dir = tempdir().unwrap();
        let server = MyChunkServer::new(dir.path().to_path_buf(), None, vec![], test_tls());
        for id in [
            "00000000-0000-4000-8000-000000000001",
            "00000000-0000-4000-8000-000000000002",
        ] {
            write_local(&server, id, &make_test_data(64 * 1024)).await;
        }
        let start = std::time::Instant::now();
        assert!(server.scrub(Some(256 * 1024)).is_empty());
        let took = start.elapsed();
        assert!(
            took >= std::time::Duration::from_millis(450),
            "128 KiB at 256 KiB/s took {:?}",
            took
        );
    }

    async fn serve_on_tls(server: MyChunkServer, tls: ClusterTls) -> String {
        use crate::dfs::chunk_server_service_server::ChunkServerServiceServer;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let incoming = tls.grpc_incoming(listener).unwrap();
        tokio::spawn(
            tls.grpc_server()
                .add_service(ChunkServerServiceServer::new(server))
                .serve_with_incoming(incoming),
        );
        addr.to_string()
    }

    /// REPLICATE and ENCODE_EC copy a block to other ChunkServers for a
    /// Master's command. The copies must carry the term of the Master that
    /// sent the command: a deposed leader's command (term 4) must be refused
    /// by a target that knows the new leader's term (5), even though this
    /// server knows term 5 too.
    #[tokio::test]
    async fn commands_of_a_deposed_leader_do_not_pass_the_targets_fence() {
        let pki = dfs_common::security::test_certs::TestPki::new();
        let source_dir = tempdir().unwrap();
        let target_dir = tempdir().unwrap();
        let source = MyChunkServer::new(
            source_dir.path().to_path_buf(),
            None,
            vec![],
            pki.tls(&[Role::ChunkServer]),
        )
        .with_term_wait(std::time::Duration::from_millis(50));
        let target = MyChunkServer::new(
            target_dir.path().to_path_buf(),
            None,
            vec![],
            pki.tls(&[Role::ChunkServer]),
        )
        .with_term_wait(std::time::Duration::from_millis(50));
        source.observe_master_term("shard-1", 5).await;
        target.observe_master_term("shard-1", 5).await;
        let target_addr = serve_on_tls(target, pki.tls(&[Role::ChunkServer])).await;

        let data = vec![7u8; 4096];
        assert!(
            source
                .write_block(Request::new(WriteBlockRequest {
                    block_id: "00000000-0000-4000-8000-000000000001".into(),
                    data: data.clone(),
                    expected_blake3: blake(&data),
                    master_term: 5,
                    shard_id: "shard-1".into(),
                    ..Default::default()
                }))
                .await
                .unwrap()
                .into_inner()
                .success
        );

        // REPLICATE from the deposed leader (term 4): refused by the target.
        let err = source
            .initiate_replication(
                Issuer {
                    shard_id: "shard-1",
                    term: 4,
                },
                "00000000-0000-4000-8000-000000000001",
                &target_addr,
                &blake(&data),
                0,
            )
            .await
            .expect_err("a deposed leader's REPLICATE must be refused by the target");
        assert!(err.contains("Stale master term"), "{}", err);
        assert!(!target_dir
            .path()
            .join("00000000-0000-4000-8000-000000000001")
            .exists());
        // From the current leader (term 5): copied.
        source
            .initiate_replication(
                Issuer {
                    shard_id: "shard-1",
                    term: 5,
                },
                "00000000-0000-4000-8000-000000000001",
                &target_addr,
                &blake(&data),
                0,
            )
            .await
            .expect("the current leader's REPLICATE is copied");
        assert_eq!(
            std::fs::read(
                target_dir
                    .path()
                    .join("00000000-0000-4000-8000-000000000001")
            )
            .unwrap(),
            data
        );

        // ENCODE_EC from the deposed leader: no shard is written. Each shard
        // goes to its own server (one server holds one block id once).
        let mut shard_dirs = Vec::new();
        let mut targets = Vec::new();
        for _ in 0..3 {
            let dir = tempdir().unwrap();
            let server = MyChunkServer::new(
                dir.path().to_path_buf(),
                None,
                vec![],
                pki.tls(&[Role::ChunkServer]),
            );
            server.observe_master_term("shard-1", 5).await;
            targets.push(serve_on_tls(server, pki.tls(&[Role::ChunkServer])).await);
            shard_dirs.push(dir);
        }
        let err = source
            .encode_to_ec(
                Issuer {
                    shard_id: "shard-1",
                    term: 4,
                },
                "00000000-0000-4000-8000-000000000001",
                "00000000-0000-4000-8000-000000000002",
                2,
                1,
                &targets,
                &blake(&data),
            )
            .await
            .expect_err("a deposed leader's ENCODE_EC must be refused by the targets");
        assert!(err.contains("Stale master term"), "{}", err);
        assert!(shard_dirs.iter().all(|d| !d
            .path()
            .join("00000000-0000-4000-8000-000000000002")
            .exists()));
        let shard_blake3 = source
            .encode_to_ec(
                Issuer {
                    shard_id: "shard-1",
                    term: 5,
                },
                "00000000-0000-4000-8000-000000000001",
                "00000000-0000-4000-8000-000000000002",
                2,
                1,
                &targets,
                &blake(&data),
            )
            .await
            .expect("the current leader's ENCODE_EC is written");
        let shards = dfs_common::erasure::encode(&data, 2, 1).unwrap();
        assert_eq!(
            shard_blake3,
            shards.iter().map(|s| blake(s)).collect::<Vec<_>>()
        );
        for (dir, shard) in shard_dirs.iter().zip(&shards) {
            assert_eq!(
                &std::fs::read(dir.path().join("00000000-0000-4000-8000-000000000002")).unwrap(),
                shard
            );
        }

        // A copy that does not have the recorded BLAKE3 is not sent.
        let err = source
            .initiate_replication(
                Issuer {
                    shard_id: "shard-1",
                    term: 5,
                },
                "00000000-0000-4000-8000-000000000001",
                &targets[0],
                &blake(b"other bytes"),
                0,
            )
            .await
            .unwrap_err();
        assert!(err.contains("BLAKE3 mismatch"), "{}", err);
        assert!(!shard_dirs[0]
            .path()
            .join("00000000-0000-4000-8000-000000000001")
            .exists());
    }

    /// VERIFY_EC passes only shards that decode to the source block's
    /// BLAKE3 and are its RS encoding, whatever shard hashes the encoder
    /// reported for them.
    #[tokio::test]
    async fn verify_ec_encode_passes_only_the_encoding_of_the_source_block() {
        let pki = dfs_common::security::test_certs::TestPki::new();
        let mut servers = Vec::new();
        let mut addrs = Vec::new();
        let mut dirs = Vec::new();
        for _ in 0..3 {
            let dir = tempdir().unwrap();
            let server = MyChunkServer::new(
                dir.path().to_path_buf(),
                None,
                vec![],
                pki.tls(&[Role::ChunkServer]),
            );
            addrs.push(serve_on_tls(server.clone(), pki.tls(&[Role::ChunkServer])).await);
            servers.push(server);
            dirs.push(dir);
        }
        let verifier = &servers[0];
        let data: Vec<u8> = (0..5000u32).map(|i| (i % 251) as u8).collect();
        let record = |shards: &[Vec<u8>]| EcRecord {
            blake3: blake(&data),
            shard_blake3: shards.iter().map(|s| blake(s)).collect(),
            original_size: data.len() as u64,
        };
        let mut n = 0;
        // Writes `shards` as a new EC block, and verifies them against
        // `record`.
        let mut verify = |shards: Vec<Vec<u8>>, record: EcRecord| {
            n += 1;
            let id = format!("00000000-0000-4000-8000-0000000001{:02}", n);
            let servers = servers.clone();
            let addrs = addrs.clone();
            let verifier = verifier.clone();
            async move {
                for (server, shard) in servers.iter().zip(&shards) {
                    server
                        .create_unfenced(&id, shard, integrity::hash(shard))
                        .await
                        .unwrap();
                }
                verifier.verify_ec_encode(&id, 2, 1, &addrs, &record).await
            }
        };

        let good = dfs_common::erasure::encode(&data, 2, 1).unwrap();
        assert_eq!(verify(good.clone(), record(&good)).await, Ok(true));

        // A faulty encoder: shards of other data, reported with their own
        // hashes, which the targets acknowledged.
        let mut other = data.clone();
        other[100] ^= 1;
        let wrong = dfs_common::erasure::encode(&other, 2, 1).unwrap();
        assert_eq!(verify(wrong.clone(), record(&wrong)).await, Ok(false));

        // The data shards are right but the parity is not: losing a data
        // shard would lose the block.
        let mut bad_parity = good.clone();
        bad_parity[2][0] ^= 1;
        assert_eq!(
            verify(bad_parity.clone(), record(&bad_parity)).await,
            Ok(false)
        );

        // Junk in the padding of the last data shard.
        let mut padded = good.clone();
        *padded[1].last_mut().unwrap() ^= 1;
        let mut padded_record = record(&padded);
        padded_record.shard_blake3[2] = blake(&good[2]);
        assert_eq!(verify(padded, padded_record).await, Ok(false));

        // Right shards, reported with a wrong hash.
        let mut misreported = record(&good);
        misreported.shard_blake3[1] = blake(b"other");
        assert_eq!(verify(good.clone(), misreported).await, Ok(false));

        // A shard that cannot be read decides nothing.
        let id = "00000000-0000-4000-8000-000000000199";
        for (server, shard) in servers.iter().zip(&good).take(2) {
            server
                .create_unfenced(id, shard, integrity::hash(shard))
                .await
                .unwrap();
        }
        assert!(verifier
            .verify_ec_encode(id, 2, 1, &addrs, &record(&good))
            .await
            .is_err());
    }

    #[tokio::test]
    async fn per_shard_fence_terms_survive_a_restart() {
        let dir = tempdir().unwrap();
        {
            let server = make_test_server(dir.path());
            server.observe_master_term("shard-1", 13).await;
            server.observe_master_term("shard-2", 9).await;
            server.observe_master_term("shard-1", 10).await;
        }

        // Only directories (`.state`) should exist in the storage root before any blocks are written.
        for entry in std::fs::read_dir(dir.path()).unwrap() {
            assert!(entry.unwrap().path().is_dir());
        }

        let restarted =
            make_test_server(dir.path()).with_term_wait(std::time::Duration::from_millis(50));

        assert_eq!(
            restarted
                .write_block(Request::new(WriteBlockRequest {
                    block_id: "00000000-0000-4000-8000-000000000003".into(),
                    data: b"old".to_vec(),
                    expected_blake3: blake(b"old"),
                    master_term: 12,
                    shard_id: "shard-1".into(),
                    ..Default::default()
                }))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::FailedPrecondition
        );
        assert!(
            restarted
                .write_block(Request::new(WriteBlockRequest {
                    block_id: "00000000-0000-4000-8000-000000000004".into(),
                    data: b"ok".to_vec(),
                    expected_blake3: blake(b"ok"),
                    master_term: 9,
                    shard_id: "shard-2".into(),
                    ..Default::default()
                }))
                .await
                .unwrap()
                .into_inner()
                .success
        );
        assert_eq!(
            restarted
                .write_block(Request::new(WriteBlockRequest {
                    block_id: "00000000-0000-4000-8000-000000000005".into(),
                    data: b"old".to_vec(),
                    expected_blake3: blake(b"old"),
                    master_term: 8,
                    shard_id: "shard-2".into(),
                    ..Default::default()
                }))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::FailedPrecondition
        );
    }

    #[tokio::test]
    async fn unknown_or_missing_shard_write_is_refused_and_creates_no_state() {
        let dir = tempdir().unwrap();
        let server =
            make_test_server(dir.path()).with_term_wait(std::time::Duration::from_millis(50));
        server.observe_master_term("shard-1", 5).await;

        for bogus_shard in ["shard-unknown"] {
            let status = server
                .write_block(Request::new(WriteBlockRequest {
                    block_id: "00000000-0000-4000-8000-000000000007".into(),
                    data: b"00000000-0000-4000-8000-000000000010".to_vec(),
                    expected_blake3: blake(b"00000000-0000-4000-8000-000000000010"),
                    master_term: 5,
                    shard_id: bogus_shard.into(),
                    ..Default::default()
                }))
                .await
                .unwrap_err();
            assert_eq!(status.code(), tonic::Code::Unavailable);
            assert!(status.message().starts_with("TERM_AHEAD"));
        }

        // A shard id that is not one is refused as invalid.
        assert_eq!(
            server
                .write_block(Request::new(WriteBlockRequest {
                    block_id: "00000000-0000-4000-8000-000000000007".into(),
                    data: b"00000000-0000-4000-8000-000000000010".to_vec(),
                    master_term: 5,
                    shard_id: "../escape".into(),
                    ..Default::default()
                }))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );

        // Missing shard_id is an InvalidArgument error on both write and replicate.
        assert_eq!(
            server
                .write_block(Request::new(WriteBlockRequest {
                    block_id: "00000000-0000-4000-8000-000000000007".into(),
                    data: b"00000000-0000-4000-8000-000000000010".to_vec(),
                    expected_blake3: blake(b"00000000-0000-4000-8000-000000000010"),
                    master_term: 5,
                    shard_id: String::new(),
                    ..Default::default()
                }))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );
        assert_eq!(
            server
                .replicate_block(Request::new(crate::dfs::ReplicateBlockRequest {
                    block_id: "00000000-0000-4000-8000-000000000007".into(),
                    data: b"00000000-0000-4000-8000-000000000010".to_vec(),
                    expected_blake3: blake(b"00000000-0000-4000-8000-000000000010"),
                    master_term: 5,
                    shard_id: String::new(),
                    ..Default::default()
                }))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );
        assert!(!dir
            .path()
            .join("00000000-0000-4000-8000-000000000007")
            .exists());

        // Only shard-1 should have a persisted shard term file.
        let shard_files: Vec<_> = std::fs::read_dir(dir.path().join(".state/shards"))
            .unwrap()
            .collect();
        assert_eq!(shard_files.len(), 1);
    }

    #[tokio::test]
    async fn write_for_new_shard_waits_for_its_first_heartbeat() {
        let dir = tempdir().unwrap();
        let server =
            make_test_server(dir.path()).with_term_wait(std::time::Duration::from_secs(30));
        // Another shard is already at a higher term; shard-2 has never been seen yet.
        server.observe_master_term("shard-1", 10).await;

        let term_wanted = server.term_wanted();
        let writer_server = server.clone();
        let writer = tokio::spawn(async move {
            writer_server
                .write_block(Request::new(WriteBlockRequest {
                    block_id: "00000000-0000-4000-8000-000000000016".into(),
                    data: b"hello".to_vec(),
                    expected_blake3: blake(b"hello"),
                    master_term: 4,
                    shard_id: "shard-2".into(),
                    ..Default::default()
                }))
                .await
        });

        tokio::time::timeout(std::time::Duration::from_secs(5), term_wanted.notified())
            .await
            .expect("write for unseen shard asks for a heartbeat");
        assert!(!writer.is_finished());

        server.observe_master_term("shard-2", 4).await;
        let resp = tokio::time::timeout(std::time::Duration::from_secs(15), writer)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(resp.into_inner().success);
        assert!(dir
            .path()
            .join("00000000-0000-4000-8000-000000000016")
            .exists());
    }
}
