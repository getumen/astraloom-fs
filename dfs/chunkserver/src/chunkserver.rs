use crate::dfs::chunk_server_service_server::ChunkServerService;
use crate::dfs::{ReadBlockRequest, ReadBlockResponse, WriteBlockRequest, WriteBlockResponse};
use std::fs;
use std::io::Read;
#[cfg(test)]
use std::io::Write;
use std::path::PathBuf;
use tonic::{Request, Response, Status};
use tracing::Instrument;

use crate::fence::{DiskWrite, Refusal, WriteOutcome};
use crate::shard_fences::ShardFences;
use dfs_common::security::{ClusterTls, Role};
use dfs_common::sharding::ShardMap;
use lru::LruCache;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};

pub const MAX_GRPC_MESSAGE_SIZE: usize = 100 * 1024 * 1024;
pub const CHECKSUM_CHUNK_SIZE: usize = 512;

/// Cached block data with metadata
#[derive(Clone, Debug)]
struct CachedBlock {
    data: Vec<u8>,
    size: usize,
}

#[derive(Debug, Clone)]
pub struct MyChunkServer {
    storage_dir: PathBuf,
    cold_storage_dir: Option<PathBuf>, // None = tiering disabled
    config_server_addrs: Vec<String>,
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
    pub pending_replica_reports:
        Arc<Mutex<std::collections::HashMap<String, Vec<crate::dfs::ReplicaReport>>>>,
    /// Blocks deleted for each Master's DELETE commands, to confirm in the
    /// next heartbeat to that Master.
    pub pending_deleted_blocks: Arc<Mutex<std::collections::HashMap<String, Vec<String>>>>,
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
    /// Raises the known term to a Master's term, from the Master's heartbeat
    /// response, once the writes admitted under the old term finish locally.
    /// Only a Master's response may raise it: data RPCs come from clients,
    /// and a term they make up would fence off the real leader for good.
    pub async fn observe_master_term(&self, shard_id: &str, term: u64) -> u64 {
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
            shard_map,
            block_cache,
            tls,
            pending_bad_blocks: Arc::new(Mutex::new(Vec::new())),
            pending_replica_reports: Arc::new(Mutex::new(std::collections::HashMap::new())),
            pending_deleted_blocks: Arc::new(Mutex::new(std::collections::HashMap::new())),
            pending_encode_reports: Arc::new(Mutex::new(std::collections::HashMap::new())),
            fences: Arc::new(fences),
            term_wanted: Arc::new(tokio::sync::Notify::new()),
            term_wait: TERM_WAIT,
            #[cfg(test)]
            write_queued: Arc::new(Mutex::new(None)),
        }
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

    /// The checksum file of a block, in the hot dir or else the cold dir.
    fn meta_path(&self, block_id: &str) -> PathBuf {
        let name = format!("{}.meta", block_id);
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

    /// Takes the reports queued for `master`.
    pub fn take_replica_reports(&self, master: &str) -> Vec<crate::dfs::ReplicaReport> {
        self.pending_replica_reports
            .lock()
            .expect("Mutex poisoned")
            .remove(master)
            .unwrap_or_default()
    }

    /// Deletes the local copy of a block (hot and cold tier, with its .meta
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
        if let Ok(mut cache) = self.block_cache.lock() {
            cache.pop(block_id);
        }
        let mut paths = vec![
            self.storage_dir.join(block_id),
            self.storage_dir.join(format!("{}.meta", block_id)),
        ];
        if let Some(cold) = &self.cold_storage_dir {
            paths.push(cold.join(block_id));
            paths.push(cold.join(format!("{}.meta", block_id)));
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
            Ok(true)
        })
        .await
        .map_err(|e| std::io::Error::other(e.to_string()))?
    }

    /// Atomically moves a block (and its .meta file) from hot to cold storage.
    pub async fn move_block_to_cold(&self, block_id: &str) -> std::io::Result<()> {
        let cold_dir = self
            .cold_storage_dir
            .as_ref()
            .ok_or_else(|| std::io::Error::other("cold_storage_dir not configured"))?;
        let src = self.storage_dir.join(block_id);
        let src_meta = self.storage_dir.join(format!("{}.meta", block_id));
        let dst = cold_dir.join(block_id);
        let dst_meta = cold_dir.join(format!("{}.meta", block_id));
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

    pub async fn refresh_shard_map(&self) -> Result<(), String> {
        for config_addr in &self.config_server_addrs {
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
                            tracing::info!(
                                "Refreshed shard map: {} shards, {} total masters found",
                                num_shards,
                                num_masters
                            );
                            return Ok(());
                        }
                        Err(e) => {
                            tracing::warn!("Failed to fetch shard map from {}: {}", config_addr, e)
                        }
                    }
                }
                Err(e) => {
                    tracing::warn!("Failed to connect to config server {}: {}", config_addr, e)
                }
            }
        }
        Err("Failed to refresh shard map from any config server".to_string())
    }

    fn calculate_checksums(data: &[u8]) -> Vec<u32> {
        let mut checksums = Vec::new();
        for chunk in data.chunks(CHECKSUM_CHUNK_SIZE) {
            let mut hasher = crc32fast::Hasher::new();
            hasher.update(chunk);
            checksums.push(hasher.finalize());
        }
        checksums
    }

    fn prepare_disk_write(&self, block_id: &str, data: &[u8], expected: u32) -> DiskWrite {
        let path = self.storage_dir.join(block_id);
        let meta_path = self.storage_dir.join(format!("{}.meta", block_id));
        let checksums = Self::calculate_checksums(data);
        let meta_bytes = checksums.iter().flat_map(|c| c.to_be_bytes()).collect();
        let write = DiskWrite::new(path, meta_path, data.to_vec(), meta_bytes, expected);
        #[cfg(test)]
        let write = {
            let mut write = write;
            write.set_queued(self.write_queued.clone());
            write
        };
        write
    }

    async fn write_block_async(&self, block_id: &str, data: &[u8]) -> Result<(), std::io::Error> {
        let write = self.prepare_disk_write(block_id, data, 0);
        tokio::task::spawn_blocking(move || write.persist_unfenced())
            .await
            .map_err(|error| std::io::Error::other(error.to_string()))?
    }

    async fn write_fenced(
        &self,
        shard_id: &str,
        term: u64,
        block_id: &str,
        data: &[u8],
        checksum: u32,
    ) -> Result<WriteOutcome, Status> {
        // A monotonic snapshot is sufficient to reject a stale request early;
        // admission still rechecks under the gate before any disk mutation.
        if shard_id.is_empty() {
            return Err(Status::invalid_argument("shard_id is required"));
        }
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
        let write = self.prepare_disk_write(block_id, data, checksum);
        fence
            .admit_and_write(term, write)
            .await
            .map_err(|refusal| match refusal {
                Refusal::Stale(known) => stale_term(shard_id, term, known),
                Refusal::Ahead(known) => term_ahead(shard_id, term, known),
            })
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

    fn verify_block(&self, block_id: &str, data: &[u8]) -> Result<(), String> {
        let meta_path = self.meta_path(block_id);
        if !meta_path.exists() {
            // If meta file is missing, we can't verify.
            // For now, treat as error to enforce integrity.
            return Err("Checksum file missing".to_string());
        }

        let mut meta_file = fs::File::open(&meta_path).map_err(|e| e.to_string())?;
        let mut meta_data = Vec::new();
        meta_file
            .read_to_end(&mut meta_data)
            .map_err(|e| e.to_string())?;

        let expected_checksums: Vec<u32> = meta_data
            .as_chunks::<4>()
            .0
            .iter()
            .map(|bytes| u32::from_be_bytes(*bytes))
            .collect();

        let actual_checksums = Self::calculate_checksums(data);

        if expected_checksums.len() != actual_checksums.len() {
            return Err("Checksum count mismatch".to_string());
        }

        for (i, (expected, actual)) in expected_checksums
            .iter()
            .zip(actual_checksums.iter())
            .enumerate()
        {
            if expected != actual {
                return Err(format!("Checksum mismatch at chunk {}", i));
            }
        }

        Ok(())
    }

    /// Verify checksums for a partial read by checking only the affected chunks.
    /// `offset` and `length` define the byte range that was read from the block.
    fn verify_partial_read(&self, block_id: &str, offset: u64, length: u64) -> Result<(), String> {
        let meta_path = self.meta_path(block_id);
        if !meta_path.exists() {
            return Err("Checksum file missing".to_string());
        }

        let mut meta_file = fs::File::open(&meta_path).map_err(|e| e.to_string())?;
        let mut meta_data = Vec::new();
        meta_file
            .read_to_end(&mut meta_data)
            .map_err(|e| e.to_string())?;

        let all_checksums: Vec<u32> = meta_data
            .as_chunks::<4>()
            .0
            .iter()
            .map(|bytes| u32::from_be_bytes(*bytes))
            .collect();

        let start_chunk = (offset as usize) / CHECKSUM_CHUNK_SIZE;
        let end_chunk = ((offset + length).saturating_sub(1) as usize) / CHECKSUM_CHUNK_SIZE;

        // Read the affected chunk range from the block file for verification
        let mut file = fs::File::open(self.block_path(block_id)).map_err(|e| e.to_string())?;
        let chunk_start_byte = start_chunk * CHECKSUM_CHUNK_SIZE;

        use std::io::{Seek, SeekFrom};
        file.seek(SeekFrom::Start(chunk_start_byte as u64))
            .map_err(|e| e.to_string())?;

        let file_size = file.metadata().map_err(|e| e.to_string())?.len() as usize;

        for i in start_chunk..=end_chunk {
            if i >= all_checksums.len() {
                return Err(format!("No checksum for chunk {}", i));
            }
            let chunk_offset = i * CHECKSUM_CHUNK_SIZE;
            let chunk_len = std::cmp::min(CHECKSUM_CHUNK_SIZE, file_size - chunk_offset);
            let mut buf = vec![0u8; chunk_len];
            file.read_exact(&mut buf).map_err(|e| e.to_string())?;

            let mut hasher = crc32fast::Hasher::new();
            hasher.update(&buf);
            let actual = hasher.finalize();

            if actual != all_checksums[i] {
                return Err(format!("Checksum mismatch at chunk {}", i));
            }
        }

        Ok(())
    }

    async fn recover_block(&self, block_id: &str) -> Result<(), String> {
        tracing::info!(
            "Attempting to recover block {} from healthy replica",
            block_id
        );

        // 1. Query Master for block locations
        let mut locations = Vec::new();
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

        // 2. Try to fetch from each replica (excluding ourselves)
        let my_addr = std::env::var("CHUNK_SERVER_ADDR").unwrap_or_default();
        for location in locations {
            if location.contains(&my_addr) {
                continue; // Skip ourselves
            }

            tracing::info!("Trying to fetch block {} from {}", block_id, location);

            match self.connect_endpoint(&location, Role::ChunkServer).await {
                Ok(channel) => {
                    let mut client =
                        crate::dfs::chunk_server_service_client::ChunkServerServiceClient::new(
                            channel,
                        );
                    let request = tonic::Request::new(crate::dfs::ReadBlockRequest {
                        block_id: block_id.to_string(),
                        offset: 0,
                        length: 0, // Read entire block
                    });

                    match client.read_block(request).await {
                        Ok(response) => {
                            let data = response.into_inner().data;

                            // 3. Verify the fetched data
                            if self.verify_block(block_id, &data).is_ok() {
                                // 4. Replace corrupted block
                                if let Err(e) = self.write_block_async(block_id, &data).await {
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
    /// from `issuer`. The copy carries the command's term, not this
    /// server's latest: the target's fence must judge the Master that sent
    /// the command, so a deposed leader's command is refused there.
    pub async fn initiate_replication(
        &self,
        issuer: Issuer<'_>,
        block_id: &str,
        target_addr: &str,
    ) -> Result<(), String> {
        // 1. Read block data locally
        let path = self.block_path(block_id);
        let data = match fs::read(&path) {
            Ok(d) => d,
            Err(e) => return Err(format!("Failed to read block {}: {}", block_id, e)),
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
            expected_checksum_crc32c: 0,
            master_term: issuer.term,
            shard_id: issuer.shard_id.to_string(),
        });

        match client.replicate_block(request).await {
            Ok(_) => Ok(()),
            Err(e) => Err(format!("Replication failed: {}", e)),
        }
    }

    /// Encodes the local copy of `block_id` into `data_shards +
    /// parity_shards` shards and writes shard i, as block `ec_block_id`, to
    /// `targets[i]` (ENCODE_EC). Succeeds only if the copy passes its
    /// checksum and every shard is written. The shards carry the `issuer`'s
    /// term, so a deposed leader's command is refused by the targets' fences.
    pub async fn encode_to_ec(
        &self,
        issuer: Issuer<'_>,
        block_id: &str,
        ec_block_id: &str,
        data_shards: usize,
        parity_shards: usize,
        targets: &[String],
    ) -> Result<(), String> {
        if targets.len() != data_shards + parity_shards {
            return Err(format!(
                "{} targets for EC({},{})",
                targets.len(),
                data_shards,
                parity_shards
            ));
        }
        let data = fs::read(self.block_path(block_id))
            .map_err(|e| format!("Failed to read block {}: {}", block_id, e))?;
        self.verify_block(block_id, &data)?;
        let shards = dfs_common::erasure::encode(&data, data_shards, parity_shards)
            .map_err(|e| e.to_string())?;
        let term = issuer.term;
        let shard_id_owned = issuer.shard_id.to_string();
        let writes = shards
            .into_iter()
            .zip(targets)
            .enumerate()
            .map(|(i, (shard, target))| {
                let shard_id = shard_id_owned.clone();
                async move {
                    let mut hasher = crc32fast::Hasher::new();
                    hasher.update(&shard);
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
                            expected_checksum_crc32c: hasher.finalize(),
                            shard_index: i as i32,
                            master_term: term,
                            shard_id,
                        })
                        .await
                        .map_err(|e| format!("shard {} to {}: {}", i, target, e))?
                        .into_inner();
                    if resp.success {
                        Ok(())
                    } else {
                        Err(format!("shard {} to {}: {}", i, target, resp.error_message))
                    }
                }
            });
        futures_util::future::join_all(writes)
            .await
            .into_iter()
            .collect::<Result<Vec<()>, String>>()?;
        Ok(())
    }

    /// Reconstruct an EC shard using Reed-Solomon from available peer shards.
    /// Called when Master issues a RECONSTRUCT_EC_SHARD command.
    pub async fn reconstruct_ec_shard(
        &self,
        block_id: String,
        shard_index: usize,
        data_shards: usize,
        parity_shards: usize,
        sources: Vec<String>, // one address per shard slot; empty = unavailable
    ) -> anyhow::Result<()> {
        let total = data_shards + parity_shards;
        if sources.len() != total {
            return Err(anyhow::anyhow!(
                "ec_shard_sources length {} != total shards {}",
                sources.len(),
                total
            ));
        }

        // 1. Fetch available shards concurrently
        type ShardFuture = std::pin::Pin<
            Box<dyn std::future::Future<Output = (usize, anyhow::Result<Vec<u8>>)> + Send>,
        >;
        let mut fetch_futures: Vec<ShardFuture> = Vec::new();

        for (i, src_addr) in sources.iter().enumerate() {
            // Skip the shard we're reconstructing — RS::reconstruct needs opt_shards[shard_index] = None
            // to know which shard to fill in. Also skip unavailable sources (empty addr).
            if src_addr.is_empty() || i == shard_index {
                continue;
            }
            let block_id_c = block_id.clone();
            let addr = src_addr.clone();
            let tls = self.tls.clone();

            fetch_futures.push(Box::pin(async move {
                let channel = match tls.connect(&addr, Role::ChunkServer).await {
                    Ok(c) => c,
                    Err(e) => {
                        return (i, Err(anyhow::anyhow!("Connect failed to {}: {}", addr, e)))
                    }
                };
                let mut client =
                    crate::dfs::chunk_server_service_client::ChunkServerServiceClient::new(channel)
                        .max_decoding_message_size(MAX_GRPC_MESSAGE_SIZE);
                let req = tonic::Request::new(crate::dfs::ReadBlockRequest {
                    block_id: block_id_c.clone(),
                    offset: 0,
                    length: 0, // read entire block
                });
                match client.read_block(req).await {
                    Ok(resp) => (i, Ok(resp.into_inner().data)),
                    Err(e) => (
                        i,
                        Err(anyhow::anyhow!("ReadBlock failed from {}: {}", addr, e)),
                    ),
                }
            }));
        }

        let results = futures_util::future::join_all(fetch_futures).await;

        // 2. Populate opt_shards
        let mut opt_shards: Vec<Option<Vec<u8>>> = vec![None; total];
        for (i, result) in results {
            match result {
                Ok(data) => opt_shards[i] = Some(data),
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

        // 4. Write the target shard to local storage
        let shard_data = opt_shards[shard_index]
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("Shard {} still None after reconstruct", shard_index))?;
        self.write_block_async(&block_id, shard_data)
            .await
            .map_err(|e| anyhow::anyhow!("Failed to write reconstructed shard: {}", e))?;

        tracing::info!(
            "EC reconstruct: wrote shard {} of block {} ({} bytes)",
            shard_index,
            block_id,
            shard_data.len()
        );
        Ok(())
    }

    pub async fn run_background_scrubber(server: MyChunkServer, interval: std::time::Duration) {
        let storage_dir = server.storage_dir.clone();

        loop {
            tokio::time::sleep(interval).await;
            tracing::info!("Starting background block scrubber...");

            let server_clone = server.clone();
            let storage_dir_clone = storage_dir.clone();

            let result = tokio::task::spawn_blocking(move || {
                // We need a runtime handle to execute async recover_block from within spawn_blocking
                // However, recover_block is async and spawn_blocking expects sync closure.
                // It's better to collect corrupted blocks here and recover them outside the blocking task,
                // or use a different approach.
                // For simplicity in this architecture, let's just identify corrupted blocks here.
                let mut corrupted_blocks = Vec::new();

                match fs::read_dir(&storage_dir_clone) {
                    Ok(entries) => {
                        for entry in entries.flatten() {
                            let path = entry.path();
                            // Skip meta files and directories
                            if path.is_dir() || path.extension().is_some_and(|ext| ext == "meta") {
                                continue;
                            }

                            if let Some(block_id) = path.file_name().and_then(|n| n.to_str()) {
                                // Read block data
                                match fs::read(&path) {
                                    Ok(data) => match server_clone.verify_block(block_id, &data) {
                                        Ok(_) => {}
                                        Err(_e) => {
                                            tracing::error!(
                                                "Corruption detected in block {} by scrubber!",
                                                block_id
                                            );
                                            corrupted_blocks.push(block_id.to_string());
                                        }
                                    },
                                    Err(_e) => {
                                        tracing::error!("Failed to read block {}: {}", block_id, _e)
                                    }
                                }
                            }
                        }
                    }
                    Err(e) => tracing::error!("Failed to read storage directory: {}", e),
                }
                corrupted_blocks
            })
            .await;

            match result {
                Ok(corrupted_blocks) => {
                    // Queue for reporting to Master via next heartbeat
                    {
                        let mut pending = server.pending_bad_blocks.lock().expect("Mutex poisoned");
                        pending.extend(corrupted_blocks.iter().cloned());
                    }
                    for block_id in corrupted_blocks {
                        tracing::info!("Attempting background recovery for block {}", block_id);
                        if let Err(e) = server.recover_block(&block_id).await {
                            tracing::error!(
                                "Background recovery failed for block {}: {}",
                                block_id,
                                e
                            );
                        }
                    }
                }
                Err(e) => tracing::error!("Scrubber task failed: {}", e),
            }

            tracing::info!("Background block scrubber finished.");
        }
    }
}

/// How long a write whose term is above the known one waits for a heartbeat
/// response to bring that term. The heartbeat loop runs at once when a
/// request waits (and at least every 5 seconds), so after a failover this is
/// one round of heartbeats to the Masters, each bounded by 3 seconds.
pub const TERM_WAIT: std::time::Duration = std::time::Duration::from_secs(10);

/// The shard and Raft term of the Master that issued a command (from the
/// heartbeat response that brought it).
#[derive(Clone, Copy, Debug)]
pub struct Issuer<'a> {
    pub shard_id: &'a str,
    pub term: u64,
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

            match self.write_fenced(&req.shard_id, req.master_term, &req.block_id, &req.data, req.expected_checksum_crc32c).await? {
                WriteOutcome::Written => {},
                WriteOutcome::ChecksumMismatch(actual) => {
                    tracing::error!("Checksum mismatch for block {}: expected {}, actual {}", req.block_id, req.expected_checksum_crc32c, actual);
                    return Ok(Response::new(WriteBlockResponse {
                        success: false,
                        error_message: format!("Checksum mismatch: expected {}, actual {}", req.expected_checksum_crc32c, actual),
                        ..Default::default()
                    }));
                }
                WriteOutcome::IoError(error) => {
                    return Ok(Response::new(WriteBlockResponse {
                        success: false, error_message: error.to_string(), ..Default::default()
                    }));
                }
            }

            // If there are next servers in the pipeline, replicate to them
            let mut replicas_written = 1i32; // This server's local write

            if !req.next_servers.is_empty() {
                let next_server = &req.next_servers[0];
                let remaining_servers = req.next_servers[1..].to_vec();

                // Forward to next server in pipeline
                match self.connect_endpoint(next_server, Role::ChunkServer).await {
                    Ok(channel) => {
                        let mut client = crate::dfs::chunk_server_service_client::ChunkServerServiceClient::with_interceptor(channel, dfs_common::telemetry::propagation_interceptor(request_id.clone()))
                            .max_decoding_message_size(MAX_GRPC_MESSAGE_SIZE);
                        let replicate_req = crate::dfs::ReplicateBlockRequest {
                            block_id: req.block_id.clone(),
                            data: req.data.clone(),
                            next_servers: remaining_servers,
                            expected_checksum_crc32c: req.expected_checksum_crc32c,
                            master_term: req.master_term,
                            shard_id: req.shard_id.clone(),
                        };

                        match client.replicate_block(replicate_req).await {
                            Ok(resp) => {
                                let inner = resp.into_inner();
                                if inner.success {
                                    replicas_written += inner.replicas_written;
                                } else {
                                    tracing::error!("Downstream replication failed at {}: {}", next_server, inner.error_message);
                                }
                            }
                            Err(e) => {
                                tracing::error!("Failed to replicate to {}: {}", next_server, e);
                            }
                        }
                    }
                    Err(e) => {
                        tracing::error!(
                            "Failed to connect to {} for replication: {}",
                            next_server,
                            e
                        );
                    }
                }
            }

            Ok(Response::new(WriteBlockResponse {
                success: true,
                error_message: "".to_string(),
                replicas_written,
            }))
        }
        .instrument(span)
        .await
    }

    async fn read_block(
        &self,
        request: Request<ReadBlockRequest>,
    ) -> Result<Response<ReadBlockResponse>, Status> {
        let request_id = dfs_common::telemetry::get_request_id(&request);
        let span = tracing::info_span!("read_block", request_id = %request_id);
        async move {
            let req = request.into_inner();
            let path = self.block_path(&req.block_id);

            // Get total file size for validation and cache check
            let total_size = match std::fs::metadata(&path) {
                Ok(m) => m.len(),
                Err(_) => return Err(Status::not_found("Block not found")),
            };

            // Determine read parameters
            let offset = req.offset;
            let length = if req.length == 0 {
                total_size.saturating_sub(offset)
            } else {
                req.length
            };

            if offset >= total_size {
                return Err(Status::out_of_range(format!(
                    "Offset {} exceeds block size {}",
                    offset, total_size
                )));
            }

            let bytes_to_read = std::cmp::min(length, total_size - offset);
            let is_full_block_read = offset == 0 && bytes_to_read == total_size;

            // Fast path: LRU cache for full-block reads
            if is_full_block_read {
                if let Ok(mut cache) = self.block_cache.lock() {
                    if let Some(cached) = cache.get(&req.block_id) {
                        tracing::debug!("Cache hit for block {}", req.block_id);
                        return Ok(Response::new(ReadBlockResponse {
                            data: cached.data.clone(),
                            bytes_read: cached.size as u64,
                            total_size,
                        }));
                    }
                    tracing::debug!("Cache miss for block {}", req.block_id);
                }
            }

            // io_uring read (no seek syscall — read_at uses offset directly)
            let data = match self
                .read_block_async(&req.block_id, offset, bytes_to_read)
                .await
            {
                Ok(d) => d,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    return Err(Status::not_found("Block not found"));
                }
                Err(e) => return Err(Status::internal(format!("Failed to read block: {}", e))),
            };

            // Partial read: verify only the affected checksum chunks
            if !is_full_block_read {
                if let Err(e) = self.verify_partial_read(
                    &req.block_id,
                    offset,
                    bytes_to_read,
                ) {
                    tracing::warn!(
                        "Partial read checksum verification failed for block {} (offset={}, len={}): {}",
                        req.block_id, offset, bytes_to_read, e
                    );
                    // Never return data that fails its checksum: the client
                    // reads another replica while this one is repaired.
                    let server = self.clone();
                    let block_id = req.block_id.clone();
                    tokio::spawn(async move {
                        let _ = server.recover_block(&block_id).await;
                    });
                    return Err(Status::data_loss(format!(
                        "Checksum mismatch in block {}: {}",
                        req.block_id, e
                    )));
                }
            }

            // Checksum verification for full-block reads (with auto-recovery)
            if is_full_block_read {
                if let Err(e) = self.verify_block(&req.block_id, &data) {
                    tracing::error!(
                        "CRITICAL: Data corruption detected for block {}: {}",
                        req.block_id,
                        e
                    );
                    tracing::warn!("Attempting automatic recovery for block {}", req.block_id);
                    match self.recover_block(&req.block_id).await {
                        Ok(_) => {
                            tracing::info!("Block {} recovered, retrying read", req.block_id);
                            let recovered = self
                                .read_block_async(&req.block_id, offset, bytes_to_read)
                                .await
                                .map_err(|e| Status::internal(e.to_string()))?;
                            if let Err(e) = self.verify_block(&req.block_id, &recovered) {
                                return Err(Status::data_loss(format!(
                                    "Recovered block is still corrupted: {}",
                                    e
                                )));
                            }
                            return Ok(Response::new(ReadBlockResponse {
                                data: recovered,
                                bytes_read: bytes_to_read,
                                total_size,
                            }));
                        }
                        Err(recovery_err) => {
                            return Err(Status::data_loss(format!(
                                "Data corruption detected: {}. Recovery failed: {}",
                                e, recovery_err
                            )));
                        }
                    }
                }
            }

            tracing::debug!(
                "Read block {} (offset={}, length={}, bytes_read={})",
                req.block_id,
                offset,
                length,
                bytes_to_read
            );

            // Cache full-block reads for future requests
            if is_full_block_read {
                if let Ok(mut cache) = self.block_cache.lock() {
                    cache.put(
                        req.block_id.clone(),
                        CachedBlock {
                            data: data.clone(),
                            size: data.len(),
                        },
                    );
                    tracing::debug!("Cached block {}", req.block_id);
                }
            }

            Ok(Response::new(ReadBlockResponse {
                data,
                bytes_read: bytes_to_read,
                total_size,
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

            match self.write_fenced(&req.shard_id, req.master_term, &req.block_id, &req.data, req.expected_checksum_crc32c).await? {
                WriteOutcome::Written => {},
                WriteOutcome::ChecksumMismatch(actual) => {
                    tracing::error!("Checksum mismatch during replication for block {}: expected {}, actual {}", req.block_id, req.expected_checksum_crc32c, actual);
                    return Ok(Response::new(crate::dfs::ReplicateBlockResponse {
                        success: false,
                        error_message: format!("Replication checksum mismatch: expected {}, actual {}", req.expected_checksum_crc32c, actual),
                        ..Default::default()
                    }));
                }
                WriteOutcome::IoError(error) => {
                    return Ok(Response::new(crate::dfs::ReplicateBlockResponse {
                        success: false, error_message: error.to_string(), ..Default::default()
                    }));
                }
            }

            let mut replicas_written = 1i32; // This server's local write

            if !req.next_servers.is_empty() {
                let next_server = &req.next_servers[0];
                let remaining_servers = req.next_servers[1..].to_vec();

                match self.connect_endpoint(next_server, Role::ChunkServer).await {
                    Ok(channel) => {
                        let mut client = crate::dfs::chunk_server_service_client::ChunkServerServiceClient::with_interceptor(channel, dfs_common::telemetry::propagation_interceptor(request_id))
                            .max_decoding_message_size(MAX_GRPC_MESSAGE_SIZE);
                        let replicate_req = crate::dfs::ReplicateBlockRequest {
                            block_id: req.block_id,
                            data: req.data,
                            next_servers: remaining_servers,
                            expected_checksum_crc32c: req.expected_checksum_crc32c,
                            master_term: req.master_term,
                            shard_id: req.shard_id,
                        };

                        match client.replicate_block(replicate_req).await {
                            Ok(resp) => {
                                let inner = resp.into_inner();
                                if inner.success {
                                    replicas_written += inner.replicas_written;
                                } else {
                                    tracing::error!("Downstream replication failed at {}: {}", next_server, inner.error_message);
                                }
                            }
                            Err(e) => {
                                tracing::error!("Failed to replicate to {}: {}", next_server, e);
                            }
                        }
                    }
                    Err(e) => {
                        tracing::error!(
                            "Failed to connect to {} for replication: {}",
                            next_server,
                            e
                        );
                    }
                }
            }

            Ok(Response::new(crate::dfs::ReplicateBlockResponse {
                success: true,
                error_message: "".to_string(),
                replicas_written,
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
                            block_id: "fence-test".into(),
                            data: b"old".to_vec(),
                            master_term: 1,
                            shard_id: "shard-1".into(),
                            ..Default::default()
                        }))
                        .await
                        .map(|_| ())
                } else {
                    old_server
                        .write_block(Request::new(WriteBlockRequest {
                            block_id: "fence-test".into(),
                            data: b"old".to_vec(),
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
                        block_id: "heartbeat-test".into(),
                        data: b"data".to_vec(),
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
            master_term: 1,
            shard_id: "shard-1".into(),
            ..Default::default()
        };
        let replicate = crate::dfs::ReplicateBlockRequest {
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
        let data = b"poison".to_vec();
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&data);
        WriteBlockRequest {
            block_id: "poison".into(),
            expected_checksum_crc32c: hasher.finalize(),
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
        assert!(!dir.path().join("poison").exists());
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
                expected_checksum_crc32c: write.expected_checksum_crc32c,
                master_term: u64::MAX,
                shard_id: "shard-1".into(),
            }))
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::Unavailable);
        assert_eq!(server.fences.current("shard-1"), 2);
        assert!(!dir.path().join("poison").exists());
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
        assert!(dir.path().join("poison").exists());
    }

    #[tokio::test]
    async fn fenced_writes_reject_bad_checksums_without_creating_files() {
        let dir = tempdir().unwrap();
        let server = make_test_server(dir.path());
        server.observe_master_term("shard-1", 2).await;
        let write = WriteBlockRequest {
            block_id: "write-bad".into(),
            data: b"data".to_vec(),
            expected_checksum_crc32c: 1,
            master_term: 2,
            shard_id: "shard-1".into(),
            ..Default::default()
        };
        let replicate = crate::dfs::ReplicateBlockRequest {
            block_id: "replicate-bad".into(),
            data: b"data".to_vec(),
            expected_checksum_crc32c: 1,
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
        assert!(!dir.path().join("write-bad").exists());
        assert!(!dir.path().join("replicate-bad").exists());
        let stale = WriteBlockRequest {
            master_term: 1,
            expected_checksum_crc32c: 1,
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

    #[tokio::test]
    async fn test_checksum_verification() {
        let dir = tempdir().unwrap();
        let server = MyChunkServer::new(dir.path().to_path_buf(), None, vec![], test_tls());
        let block_id = "test_block";
        let data = b"Hello, world! This is a test block for checksum verification.";

        // Test write and verify
        server.write_block_async(block_id, data).await.unwrap();
        server.verify_block(block_id, data).unwrap();

        // Test corruption
        let path = dir.path().join(block_id);
        let mut file = fs::OpenOptions::new().write(true).open(&path).unwrap();
        file.write_all(b"Corrupted").unwrap(); // Overwrite beginning

        // Read corrupted data
        let mut file = fs::File::open(&path).unwrap();
        let mut corrupted_data = Vec::new();
        file.read_to_end(&mut corrupted_data).unwrap();

        // Verify should fail
        assert!(server.verify_block(block_id, &corrupted_data).is_err());
    }

    fn make_test_data(size: usize) -> Vec<u8> {
        (0..size).map(|i| (i % 256) as u8).collect()
    }

    #[tokio::test]
    async fn test_write_block_async_creates_file_with_correct_content() {
        let dir = tempfile::TempDir::new().unwrap();
        let server = make_test_server(dir.path());
        let data = b"hello io_uring world";
        server
            .write_block_async("test-block-async", data)
            .await
            .unwrap();
        let written = std::fs::read(dir.path().join("test-block-async")).unwrap();
        assert_eq!(written.as_slice(), data.as_ref());
    }

    #[tokio::test]
    async fn test_write_block_async_creates_meta_file() {
        let dir = tempfile::TempDir::new().unwrap();
        let server = make_test_server(dir.path());
        let data = b"checksum test data for io_uring";
        server
            .write_block_async("meta-block-async", data)
            .await
            .unwrap();
        assert!(dir.path().join("meta-block-async.meta").exists());
        let meta = std::fs::read(dir.path().join("meta-block-async.meta")).unwrap();
        assert!(!meta.is_empty());
    }

    #[tokio::test]
    async fn test_read_block_async_returns_correct_data() {
        let dir = tempfile::TempDir::new().unwrap();
        let server = make_test_server(dir.path());
        let data = make_test_data(4096);
        std::fs::write(dir.path().join("read-test"), &data).unwrap();
        let result = server
            .read_block_async("read-test", 0, data.len() as u64)
            .await
            .unwrap();
        assert_eq!(result, data);
    }

    #[tokio::test]
    async fn test_read_block_async_partial_read_at_offset() {
        let dir = tempfile::TempDir::new().unwrap();
        let server = make_test_server(dir.path());
        let data = make_test_data(65536);
        std::fs::write(dir.path().join("partial-test"), &data).unwrap();
        let result = server
            .read_block_async("partial-test", 32768, 4096)
            .await
            .unwrap();
        assert_eq!(result.len(), 4096);
        assert_eq!(result, data[32768..32768 + 4096].to_vec());
    }

    #[tokio::test]
    async fn read_block_clamps_length_and_rejects_end_offset() {
        let dir = tempfile::TempDir::new().unwrap();
        let server = make_test_server(dir.path());
        std::fs::write(dir.path().join("bounds"), b"abc").unwrap();
        assert_eq!(
            server
                .read_block_async("bounds", 1, u64::MAX)
                .await
                .unwrap(),
            b"bc"
        );
        assert!(server.read_block_async("bounds", 3, 0).await.is_err());
    }

    async fn read_range(
        server: &MyChunkServer,
        block: &str,
        offset: u64,
        length: u64,
    ) -> Result<Vec<u8>, Status> {
        server
            .read_block(Request::new(crate::dfs::ReadBlockRequest {
                block_id: block.into(),
                offset,
                length,
            }))
            .await
            .map(|r| r.into_inner().data)
    }

    #[tokio::test]
    async fn partial_read_refuses_data_that_fails_its_checksum() {
        let dir = tempfile::TempDir::new().unwrap();
        let server = make_test_server(dir.path());
        let data = make_test_data(4 * CHECKSUM_CHUNK_SIZE);
        server.write_block_async("bad", &data).await.unwrap();
        // Corrupt one byte of the third checksum chunk on disk.
        let mut corrupted = data.clone();
        corrupted[2 * CHECKSUM_CHUNK_SIZE + 7] ^= 0xff;
        std::fs::write(dir.path().join("bad"), &corrupted).unwrap();

        let chunk = CHECKSUM_CHUNK_SIZE as u64;
        let err = read_range(&server, "bad", 2 * chunk + 1, 10)
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::DataLoss);
        assert_eq!(
            read_range(&server, "bad", chunk, chunk).await.unwrap(),
            data[CHECKSUM_CHUNK_SIZE..2 * CHECKSUM_CHUNK_SIZE],
            "a range of intact chunks is served"
        );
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
        let data = make_test_data(3 * CHECKSUM_CHUNK_SIZE);
        server.write_block_async("cold", &data).await.unwrap();
        server.move_block_to_cold("cold").await.unwrap();
        assert_eq!(
            read_range(&server, "cold", 5, 100).await.unwrap(),
            data[5..105],
            "the checksums of a cold block are found"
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
        server.write_block_async("cold-block", data).await.unwrap();
        assert!(
            hot_dir.path().join("cold-block").exists(),
            "should be in hot dir after write"
        );
        server.move_block_to_cold("cold-block").await.unwrap();
        assert!(
            !hot_dir.path().join("cold-block").exists(),
            "should no longer be in hot dir"
        );
        assert!(
            cold_dir.path().join("cold-block").exists(),
            "should now be in cold dir"
        );
    }

    // A DELETE from an old leader must not remove a copy once a newer term is
    // known (a newer leader may have placed that copy here).
    #[tokio::test]
    async fn test_delete_block_ignores_stale_term() {
        let dir = tempfile::TempDir::new().unwrap();
        let server = MyChunkServer::new(dir.path().to_path_buf(), None, vec![], test_tls());
        server.write_block_async("b1", b"data").await.unwrap();
        server.observe_master_term("shard-1", 2).await;

        assert!(!server.delete_block("shard-1", 1, "b1").await.unwrap());
        assert!(
            dir.path().join("b1").exists(),
            "stale DELETE must not delete"
        );

        assert!(server.delete_block("shard-1", 2, "b1").await.unwrap());
        assert!(!dir.path().join("b1").exists());
        assert!(!dir.path().join("b1.meta").exists());
        // Deleting an absent block succeeds (a retried DELETE).
        assert!(server.delete_block("shard-1", 2, "b1").await.unwrap());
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
        std::fs::write(cold_dir.path().join("cold-test"), &data).unwrap();
        let result = server
            .read_block_async("cold-test", 0, data.len() as u64)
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
            block_id: "s1-block".into(),
            data: b"shard-1-data".to_vec(),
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
            block_id: "s1-repl".into(),
            data: b"shard-1-repl".to_vec(),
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
            block_id: "s1-stale".into(),
            data: b"stale".to_vec(),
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
            block_id: "s3-stale".into(),
            data: b"stale".to_vec(),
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
            block_id: "s3-block".into(),
            data: b"shard-3-data".to_vec(),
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
            .delete_block("shard-1", 12, "s1-block")
            .await
            .unwrap());
        assert!(dir.path().join("s1-block").exists());
        assert!(server
            .delete_block("shard-1", 13, "s1-block")
            .await
            .unwrap());
        assert!(!dir.path().join("s1-block").exists());
    }

    /// Serves `server` on a local TLS port, as the binary does; returns the
    /// address.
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
                    block_id: "b".into(),
                    data: data.clone(),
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
                "b",
                &target_addr,
            )
            .await
            .expect_err("a deposed leader's REPLICATE must be refused by the target");
        assert!(err.contains("Stale master term"), "{}", err);
        assert!(!target_dir.path().join("b").exists());
        // From the current leader (term 5): copied.
        source
            .initiate_replication(
                Issuer {
                    shard_id: "shard-1",
                    term: 5,
                },
                "b",
                &target_addr,
            )
            .await
            .expect("the current leader's REPLICATE is copied");
        assert_eq!(std::fs::read(target_dir.path().join("b")).unwrap(), data);

        // ENCODE_EC from the deposed leader: no shard is written.
        let targets = vec![target_addr.clone(); 3];
        let err = source
            .encode_to_ec(
                Issuer {
                    shard_id: "shard-1",
                    term: 4,
                },
                "b",
                "b-ec",
                2,
                1,
                &targets,
            )
            .await
            .expect_err("a deposed leader's ENCODE_EC must be refused by the targets");
        assert!(err.contains("Stale master term"), "{}", err);
        assert!(!target_dir.path().join("b-ec").exists());
        source
            .encode_to_ec(
                Issuer {
                    shard_id: "shard-1",
                    term: 5,
                },
                "b",
                "b-ec",
                2,
                1,
                &targets,
            )
            .await
            .expect("the current leader's ENCODE_EC is written");
        assert!(target_dir.path().join("b-ec").exists());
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
                    block_id: "b1".into(),
                    data: b"old".to_vec(),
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
                    block_id: "b2".into(),
                    data: b"ok".to_vec(),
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
                    block_id: "b3".into(),
                    data: b"old".to_vec(),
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

        for bogus_shard in ["shard-unknown", "../escape"] {
            let status = server
                .write_block(Request::new(WriteBlockRequest {
                    block_id: "bogus".into(),
                    data: b"poison".to_vec(),
                    master_term: 5,
                    shard_id: bogus_shard.into(),
                    ..Default::default()
                }))
                .await
                .unwrap_err();
            assert_eq!(status.code(), tonic::Code::Unavailable);
            assert!(status.message().starts_with("TERM_AHEAD"));
        }

        // Missing shard_id is an InvalidArgument error on both write and replicate.
        assert_eq!(
            server
                .write_block(Request::new(WriteBlockRequest {
                    block_id: "bogus".into(),
                    data: b"poison".to_vec(),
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
                    block_id: "bogus".into(),
                    data: b"poison".to_vec(),
                    master_term: 5,
                    shard_id: String::new(),
                    ..Default::default()
                }))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );
        assert!(!dir.path().join("bogus").exists());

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
                    block_id: "s2-first".into(),
                    data: b"hello".to_vec(),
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
        assert!(dir.path().join("s2-first").exists());
    }
}
