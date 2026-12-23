pub mod checker;
pub mod workload;
pub mod dfs {
    include!(concat!(env!("OUT_DIR"), "/dfs.rs"));
}

use crate::dfs::chunk_server_service_client::ChunkServerServiceClient;
use crate::dfs::master_service_client::MasterServiceClient;
use crate::dfs::{
    AllocateBlockRequest, CompleteFileRequest, CreateFileRequest, DeleteFileRequest,
    GetFileInfoRequest, ListFilesRequest, ReadBlockRequest, RenameRequest, WriteBlockRequest,
};
use anyhow::{anyhow, bail};
use dfs_common::integrity::{self, Hash};
use dfs_common::security::{ClusterTls, Role};
use dfs_common::sharding::ShardMap;
use std::collections::HashMap;
use std::fs::File;
use std::io::{Read, Write};
use std::path::Path;
use std::sync::{Arc, RwLock};
use tokio::time::{sleep, Duration};
use tonic::transport::Channel;

const MAX_RETRIES: usize = 5;
const INITIAL_BACKOFF_MS: u64 = 500;
const MAX_GRPC_MESSAGE_SIZE: usize = 100 * 1024 * 1024;
/// Retries of a WriteBlock that a ChunkServer refused because no Master has
/// reported the write's term to it yet (TERM_AHEAD, right after a failover).
/// The ChunkServer already waits up to 10 s for its heartbeat each time.
const TERM_AHEAD_RETRIES: usize = 3;
const TERM_AHEAD_BACKOFF: Duration = Duration::from_millis(500);
/// Time allowed to read one block range from one replica before trying the next.
const CHUNK_READ_TIMEOUT: Duration = Duration::from_secs(10);
/// Time allowed to connect to a Master before trying the next one.
const MASTER_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
const PIPELINE_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
/// Time allowed for one metadata RPC; Masters answer in milliseconds when healthy.
const MASTER_RPC_TIMEOUT: Duration = Duration::from_secs(10);

/// This client's session at the Masters (ClientSession in dfs.proto): each
/// request that changes state gets a sequence number, and every attempt of
/// it is sent with the same one, so that a shard applies it at most once
/// however often it is retried. Shared by the clones of a Client. When a
/// shard says the session expired, later requests use a new client id (a new
/// session): an expired one is never accepted again. A request no attempt of
/// which may have been applied moves to the new session too; any other
/// fails with its outcome unknown.
#[derive(Debug)]
struct Session {
    client_id: std::sync::RwLock<String>,
    last_seq: std::sync::atomic::AtomicU64,
    /// The requests not answered (nor given up) yet.
    outstanding: std::sync::Mutex<std::collections::BTreeSet<u64>>,
}

impl Session {
    fn new() -> Arc<Self> {
        Arc::new(Session {
            client_id: std::sync::RwLock::new(uuid::Uuid::new_v4().to_string()),
            last_seq: std::sync::atomic::AtomicU64::new(0),
            outstanding: Default::default(),
        })
    }

    /// Starts a request that changes state.
    fn begin(self: &Arc<Self>) -> Arc<Mutation> {
        // Rises with every request, and is otherwise the time in milliseconds:
        // the Masters forget the answers to old requests by it.
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as u64);
        let order = std::sync::atomic::Ordering::SeqCst;
        self.last_seq.fetch_max(now.saturating_sub(1), order);
        let seq = self.last_seq.fetch_add(1, order) + 1;
        self.outstanding.lock().expect("Mutex poisoned").insert(seq);
        Arc::new(Mutation {
            session: self.clone(),
            client_id: std::sync::Mutex::new(self.current_id()),
            seq,
            uncertain: std::sync::atomic::AtomicBool::new(false),
            unanswered: std::sync::atomic::AtomicUsize::new(0),
        })
    }

    fn current_id(&self) -> String {
        self.client_id.read().expect("RwLock poisoned").clone()
    }

    /// The session `expired` expired at a shard: requests started from now
    /// on use a new client id, which this returns.
    fn expired(&self, expired: &str) -> String {
        let mut id = self.client_id.write().expect("RwLock poisoned");
        if *id == expired {
            *id = uuid::Uuid::new_v4().to_string();
        }
        id.clone()
    }
}

/// One request that changes state, for all its attempts. Dropping it (the
/// request answered, or given up) lets the shards forget its response.
#[derive(Debug)]
struct Mutation {
    session: Arc<Session>,
    /// The client id the request is sent under: the same in every attempt,
    /// unless the session expired before any attempt may have been applied.
    client_id: std::sync::Mutex<String>,
    seq: u64,
    /// An attempt's outcome is unknown: it may have been applied.
    uncertain: std::sync::atomic::AtomicBool,
    /// Attempts sent and not observed: one dropped unanswered (a timeout,
    /// a hedge that lost) may have been applied.
    unanswered: std::sync::atomic::AtomicUsize,
}

impl Mutation {
    /// The session field of an attempt, which is then sent and its result
    /// passed to `observed`.
    fn proto(&self) -> Option<crate::dfs::ClientSession> {
        use std::sync::atomic::Ordering::SeqCst;
        if self.unanswered.fetch_add(1, SeqCst) > 0 {
            self.uncertain.store(true, SeqCst);
        }
        let outstanding = self.session.outstanding.lock().expect("Mutex poisoned");
        Some(crate::dfs::ClientSession {
            client_id: self.client_id.lock().expect("Mutex poisoned").clone(),
            seq: self.seq,
            acked_below: outstanding.first().copied().unwrap_or(self.seq),
        })
    }

    /// Notes the result of an attempt. A shard that says the session
    /// expired moves later requests to a new session, and this one too if
    /// none of its attempts may have been applied: then it is retried.
    fn observed<T>(&self, result: Result<T, tonic::Status>) -> Result<T, tonic::Status> {
        self.unanswered
            .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
        let Err(status) = &result else {
            return result;
        };
        let msg = status.message();
        if msg.starts_with("SESSION_EXPIRED") {
            let mut id = self.client_id.lock().expect("Mutex poisoned");
            let new_id = self.session.expired(&id);
            if !self.uncertain.load(std::sync::atomic::Ordering::SeqCst) {
                *id = new_id;
                return Err(tonic::Status::unavailable(format!(
                    "{}; never applied, so sent again in a new session",
                    msg
                )));
            }
            return result;
        }
        // Refused before it was proposed, or refused when applied without
        // being applied (a range that moved away).
        let not_applied = msg.starts_with("Not Leader")
            || msg.starts_with("REDIRECT:")
            || msg.starts_with("RANGE_UNAVAILABLE")
            || status.code() == tonic::Code::InvalidArgument;
        if !not_applied {
            self.uncertain
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
        result
    }
}

impl Drop for Mutation {
    fn drop(&mut self) {
        if let Ok(mut outstanding) = self.session.outstanding.lock() {
            outstanding.remove(&self.seq);
        }
    }
}

#[derive(Clone)]
pub struct Client {
    master_addrs: Vec<String>,
    shard_map: Arc<RwLock<ShardMap>>,
    host_aliases: Arc<RwLock<HashMap<String, String>>>,
    config_server_addrs: Vec<String>,
    max_retries: usize,
    initial_backoff_ms: u64,
    /// This client's identity for mutual TLS with the cluster.
    tls: ClusterTls,
    /// Hedge delay in milliseconds. None = hedging disabled.
    hedge_delay_ms: Option<u64>,
    /// Largest block a write creates; larger writes use several blocks.
    block_size: usize,
    session: Arc<Session>,
}

/// Default for Client::with_block_size: well below the gRPC message limit.
/// Whether a ChunkServer refused a write only because it has not learned
/// the write's Master term yet: retryable.
fn is_term_ahead(status: &tonic::Status) -> bool {
    status.code() == tonic::Code::Unavailable && status.message().starts_with("TERM_AHEAD")
}

/// Sends `request` with WriteBlock, again (bounded, with backoff) while the
/// ChunkServer refuses it as TERM_AHEAD. Each attempt sends a copy of the
/// data.
async fn write_block_retrying<T>(
    client: &mut ChunkServerServiceClient<T>,
    request: WriteBlockRequest,
) -> Result<crate::dfs::WriteBlockResponse, tonic::Status>
where
    T: tonic::client::GrpcService<tonic::body::BoxBody>,
    T::Error: Into<tonic::codegen::StdError>,
    T::ResponseBody: tonic::codegen::Body<Data = tonic::codegen::Bytes> + Send + 'static,
    <T::ResponseBody as tonic::codegen::Body>::Error: Into<tonic::codegen::StdError> + Send,
{
    let mut backoff = TERM_AHEAD_BACKOFF;
    let mut attempt = 0;
    loop {
        match client
            .write_block(tonic::Request::new(request.clone()))
            .await
        {
            Err(status) if is_term_ahead(&status) && attempt < TERM_AHEAD_RETRIES => {
                attempt += 1;
                tracing::info!(
                    "Block {}: {}; retry {} in {:?}",
                    request.block_id,
                    status.message(),
                    attempt,
                    backoff
                );
                sleep(backoff).await;
                backoff *= 2;
            }
            result => return result.map(|response| response.into_inner()),
        }
    }
}

/// The servers that hold a block written to `servers`, after checking that
/// each of them acknowledged the BLAKE3 the writer computed of it.
fn acknowledged(
    block_id: &str,
    servers: &[String],
    resp: &crate::dfs::WriteBlockResponse,
    expected: &Hash,
) -> anyhow::Result<Vec<String>> {
    if resp.replica_blake3.len() != resp.replicas_written as usize
        || resp.replica_blake3.len() != resp.downstream.len() + 1
        || resp.replica_blake3.iter().any(|h| h[..] != expected[..])
    {
        bail!(
            "Block {}: the replicas acknowledged other bytes than were written",
            block_id
        );
    }
    let mut holders = vec![servers[0].clone()];
    holders.extend(resp.downstream.iter().cloned());
    Ok(holders)
}

/// Writes the shards of an EC block, shard i to `servers[i]`, each with its
/// BLAKE3, and returns those (for CompleteFile).
async fn write_ec_shards(
    client: &Client,
    block_id: &str,
    shards: Vec<Vec<u8>>,
    servers: &[String],
    master_term: u64,
    shard_id: &str,
) -> anyhow::Result<Vec<Vec<u8>>> {
    let hashes: Vec<Hash> = shards.iter().map(|s| integrity::hash(s)).collect();
    let writes = shards
        .into_iter()
        .zip(servers)
        .zip(&hashes)
        .enumerate()
        .map(|(shard_idx, ((data, cs_addr), hash))| async move {
            let channel = client.connect_endpoint(cs_addr, Role::ChunkServer).await?;
            let mut cs_client = ChunkServerServiceClient::with_interceptor(
                channel,
                dfs_common::telemetry::tracing_interceptor
                    as fn(tonic::Request<()>) -> Result<tonic::Request<()>, tonic::Status>,
            )
            .max_decoding_message_size(MAX_GRPC_MESSAGE_SIZE);
            let req = WriteBlockRequest {
                block_id: block_id.to_string(),
                data,
                next_servers: vec![],
                expected_blake3: hash.to_vec(),
                shard_index: shard_idx as i32,
                master_term,
                shard_id: shard_id.to_string(),
            };
            let resp = write_block_retrying(&mut cs_client, req).await?;
            if !resp.success {
                bail!("Shard {} write failed: {}", shard_idx, resp.error_message);
            }
            acknowledged(block_id, std::slice::from_ref(cs_addr), &resp, hash)
        });
    futures_util::future::try_join_all(writes).await?;
    Ok(hashes.iter().map(|h| h.to_vec()).collect())
}

/// The expected BLAKE3 of a block's data, as the Master recorded it.
fn block_hash(block: &crate::dfs::BlockInfo) -> anyhow::Result<Hash> {
    integrity::parse(&block.blake3)
        .ok_or_else(|| anyhow!("Block {} has no BLAKE3 recorded", block.block_id))
}

/// A copy that failed verification against the recorded BLAKE3.
#[derive(Debug)]
struct Corrupt(String);

impl std::fmt::Display for Corrupt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for Corrupt {}

/// The bytes `[offset, offset + length)` (to the end of the block if
/// `length` is 0) of a ReadBlock response, after verifying the response
/// against the block's BLAKE3.
fn verified_range(
    resp: &crate::dfs::ReadBlockResponse,
    offset: u64,
    length: u64,
    expected: &Hash,
) -> Result<Vec<u8>, String> {
    integrity::verify(
        expected,
        resp.total_size,
        resp.data_offset,
        &resp.data,
        &resp.outboard,
    )?;
    let end = if length == 0 {
        resp.total_size
    } else {
        offset.saturating_add(length).min(resp.total_size)
    };
    let data_end = resp.data_offset + resp.data.len() as u64;
    if offset < resp.data_offset || end > data_end || offset > end {
        return Err(format!(
            "the response [{}, {}) does not cover the range [{}, {})",
            resp.data_offset, data_end, offset, end
        ));
    }
    let from = (offset - resp.data_offset) as usize;
    Ok(resp.data[from..from + (end - offset) as usize].to_vec())
}

pub const DEFAULT_BLOCK_SIZE: usize = 64 * 1024 * 1024;

/// How a write is published (see CreateFileRequest and CompleteFileRequest).
#[derive(Debug, Clone, Default)]
pub struct WriteOptions {
    /// Checked when the write is published; None replaces any version.
    pub precondition: Option<crate::dfs::WritePrecondition>,
    /// Stored with the published version.
    pub attributes: std::collections::HashMap<String, String>,
    /// The write's id (default: a new UUID).
    pub writer_id: Option<String>,
    /// Seal the write as a part for compose_file instead of publishing it.
    pub stage_only: bool,
    /// The version's etag_md5 (default: the MD5 of the written bytes).
    pub etag_md5: Option<String>,
    /// With stage_only: seal only if this staged write (a multipart
    /// upload's record) still exists.
    pub part_of: Option<String>,
    /// Publish only if this path exists (S3: the bucket's marker).
    pub container: Option<String>,
}

impl WriteOptions {
    /// Create only: fail if the file exists.
    pub fn create_new() -> Self {
        WriteOptions {
            precondition: Some(crate::dfs::WritePrecondition {
                condition: Some(crate::dfs::write_precondition::Condition::MustNotExist(
                    true,
                )),
            }),
            ..Default::default()
        }
    }
}

/// A write staged at the Master (Client::begin_write). Data is written in
/// blocks of the client's block size as it arrives, so at most one block is
/// held; `finish` publishes (or, with `stage_only`, seals) the write, and
/// `abort` discards it. Nothing of it is visible to readers before `finish`.
pub struct BlockWriter {
    client: Client,
    dest: String,
    writer_id: String,
    opts: WriteOptions,
    alloc_masters: Vec<String>,
    /// Data of the next block.
    pending: Vec<u8>,
    blocks: Vec<crate::dfs::BlockReport>,
    size: u64,
    md5: md5::Context,
}

impl BlockWriter {
    /// The options `finish` publishes with; attributes and the ETag known
    /// only once the data is written can be set here before then.
    pub fn options_mut(&mut self) -> &mut WriteOptions {
        &mut self.opts
    }

    /// The bytes written so far.
    pub fn size(&self) -> u64 {
        self.size
    }

    /// The MD5 of the bytes written so far.
    pub fn md5(&self) -> [u8; 16] {
        self.md5.clone().compute().0
    }

    /// Appends `data`, writing each block that fills.
    pub async fn write(&mut self, mut data: &[u8]) -> anyhow::Result<()> {
        let block_size = self.client.block_size;
        self.md5.consume(data);
        self.size += data.len() as u64;
        while !data.is_empty() {
            let n = data.len().min(block_size - self.pending.len());
            self.pending.extend_from_slice(&data[..n]);
            data = &data[n..];
            if self.pending.len() == block_size {
                let block = std::mem::take(&mut self.pending);
                self.write_block(block).await?;
            }
        }
        Ok(())
    }

    /// Appends `data`; a whole block is written as it is, without a copy.
    pub async fn write_vec(&mut self, data: Vec<u8>) -> anyhow::Result<()> {
        if !self.pending.is_empty() || data.len() != self.client.block_size {
            return self.write(&data).await;
        }
        self.md5.consume(&data);
        self.size += data.len() as u64;
        self.write_block(data).await
    }

    async fn write_block(&mut self, block: Vec<u8>) -> anyhow::Result<()> {
        let info = self
            .client
            .write_next_block(&self.dest, &self.writer_id, &self.alloc_masters, block)
            .await?;
        self.blocks.push(info);
        Ok(())
    }

    /// Writes the last block and publishes (or seals) the write with its
    /// options: the version, if `precondition` holds then. An empty write
    /// has one empty block.
    pub async fn finish(&mut self) -> anyhow::Result<crate::dfs::FileMetadata> {
        if !self.pending.is_empty() || self.blocks.is_empty() {
            let block = std::mem::take(&mut self.pending);
            self.write_block(block).await?;
        }
        let etag_md5 = match &self.opts.etag_md5 {
            Some(etag) => etag.clone(),
            None => hex::encode(self.md5()),
        };
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        let opts = &self.opts;
        let m = self.client.session.begin();
        let (complete_resp, _) = self
            .client
            .execute_rpc(Some(&self.dest), |mut client| {
                let m = m.clone();
                let complete_req = tonic::Request::new(CompleteFileRequest {
                    session: m.proto(),
                    path: self.dest.clone(),
                    writer_id: self.writer_id.clone(),
                    size: self.size,
                    etag_md5: etag_md5.clone(),
                    created_at_ms: now,
                    blocks: self.blocks.clone(),
                    precondition: opts.precondition.clone(),
                    attributes: opts.attributes.clone(),
                    stage_only: opts.stage_only,
                    part_of: opts.part_of.clone().unwrap_or_default(),
                    container: opts.container.clone().unwrap_or_default(),
                });
                async move { m.observed(client.complete_file(complete_req).await) }
            })
            .await?;
        published(complete_resp.into_inner())
    }

    /// Best-effort discard of the write (after a failure).
    pub async fn abort(&self) {
        self.client.abort_write(&self.dest, &self.writer_id).await;
    }
}

/// The version a CompleteFile published, or why it published nothing.
fn published(resp: crate::dfs::CompleteFileResponse) -> anyhow::Result<crate::dfs::FileMetadata> {
    if !resp.success {
        bail!("Failed to complete file: {}", resp.error_message);
    }
    // A sealed (stage_only) write is not published and has no metadata.
    Ok(resp.metadata.unwrap_or_default())
}

impl Client {
    pub fn new(
        master_addrs: Vec<String>,
        config_server_addrs: Vec<String>,
        tls: ClusterTls,
    ) -> Self {
        // Initialize with default (empty) ShardMap.
        Self {
            master_addrs,
            shard_map: Arc::new(RwLock::new(ShardMap::new())),
            host_aliases: Arc::new(RwLock::new(HashMap::new())),
            config_server_addrs,
            max_retries: MAX_RETRIES,
            initial_backoff_ms: INITIAL_BACKOFF_MS,
            tls,
            hedge_delay_ms: None,
            block_size: DEFAULT_BLOCK_SIZE,
            session: Session::new(),
        }
    }

    pub fn with_retry_config(mut self, max_retries: usize, initial_backoff_ms: u64) -> Self {
        self.max_retries = max_retries;
        self.initial_backoff_ms = initial_backoff_ms;
        self
    }

    /// Enable hedged reads: if the primary replica doesn't respond within
    /// `delay_ms` milliseconds, a second request is launched to the next replica.
    /// The first successful response wins.
    /// Sets the largest block a write creates, between 1 byte and half the
    /// gRPC message limit.
    pub fn with_block_size(mut self, block_size: usize) -> Self {
        self.block_size = block_size.clamp(1, MAX_GRPC_MESSAGE_SIZE / 2);
        self
    }

    pub fn with_hedge_delay(mut self, delay_ms: u64) -> Self {
        self.hedge_delay_ms = Some(delay_ms);
        self
    }

    pub fn set_shard_map(&self, map: ShardMap) {
        let mut w = self.shard_map.write().unwrap();
        *w = map;
    }

    pub fn add_host_alias(&self, alias: impl Into<String>, real: impl Into<String>) {
        let mut w = self.host_aliases.write().unwrap();
        w.insert(alias.into(), real.into());
    }

    fn resolve_url(&self, url: &str) -> String {
        let map = self.host_aliases.read().unwrap();
        for (alias, real) in map.iter() {
            if url.contains(alias) {
                return url.replace(alias, real);
            }
        }
        url.to_string()
    }

    async fn connect_endpoint(&self, addr: &str, server: Role) -> anyhow::Result<Channel> {
        self.tls.connect(&self.resolve_url(addr), server).await
    }

    /// Connects to the first of `servers` that can be reached, and gives the
    /// pipeline from there on. Nothing was sent to the ones before, so they
    /// are skipped like a later server that fails (formal/tla/BlockWrite.tla).
    /// The Master notices a dead server only after a while, and allocates
    /// blocks to it until then.
    async fn connect_pipeline<'a>(
        &self,
        servers: &'a [String],
    ) -> anyhow::Result<(Channel, &'a [String])> {
        let mut last = anyhow!("No chunk servers available");
        for (i, server) in servers.iter().enumerate() {
            let endpoint = self
                .tls
                .grpc_endpoint(&self.resolve_url(server), Role::ChunkServer)?
                .connect_timeout(PIPELINE_CONNECT_TIMEOUT);
            match endpoint.connect().await {
                Ok(channel) => return Ok((channel, &servers[i..])),
                Err(e) => {
                    tracing::warn!("ChunkServer {} cannot be reached: {:?}", server, e);
                    last = anyhow!(e).context(format!("ChunkServer {} cannot be reached", server));
                }
            }
        }
        Err(last)
    }

    pub async fn list_files(&self, path: &str) -> anyhow::Result<Vec<String>> {
        let (response, _) = self
            .execute_rpc(Some(path), |mut client| {
                let path = path.to_string();
                async move {
                    let request = tonic::Request::new(ListFilesRequest {
                        path,
                        whole_shard: false,
                    });
                    client.list_files(request).await
                }
            })
            .await?;

        Ok(response.into_inner().files)
    }

    /// The Masters of each shard (the configured Masters as one shard if
    /// there is no shard map), after refreshing the shard map.
    async fn shard_peer_lists(&self) -> Vec<Vec<String>> {
        if !self.config_server_addrs.is_empty() {
            let _ = self.refresh_shard_map().await;
        }
        let map = self.shard_map.read().unwrap();
        let shards = map.get_all_shards();
        if shards.is_empty() {
            return vec![self.master_addrs.clone()];
        }
        shards
            .iter()
            .map(|shard_id| map.get_shard_peers(shard_id).unwrap_or_default())
            .filter(|peers| !peers.is_empty())
            .collect()
    }

    /// Every file of every shard. Fails if a shard cannot be reached.
    pub async fn list_all_files(&self) -> anyhow::Result<Vec<String>> {
        let mut all_files = std::collections::HashSet::new();
        for peers in self.shard_peer_lists().await {
            let (response, _) = self
                .execute_rpc_internal(
                    &peers,
                    self.max_retries,
                    self.initial_backoff_ms,
                    |mut client| async move {
                        let request = tonic::Request::new(ListFilesRequest {
                            path: "/".to_string(),
                            whole_shard: true,
                        });
                        client.list_files(request).await
                    },
                )
                .await?;
            all_files.extend(response.into_inner().files);
        }
        Ok(all_files.into_iter().collect())
    }

    /// One page of the files under `prefix` across all shards (see
    /// `ListPageRequest`): each shard returns at most `max_entries` entries,
    /// and the page is the first `max_entries` of their union. Fails if a
    /// shard cannot be reached.
    pub async fn list_page(
        &self,
        prefix: &str,
        delimiter: &str,
        start_after: &str,
        max_entries: u32,
        exclude: &[String],
    ) -> anyhow::Result<ListedPage> {
        let mut pages = Vec::new();
        for peers in self.shard_peer_lists().await {
            let (response, _) = self
                .execute_rpc_internal(
                    &peers,
                    self.max_retries,
                    self.initial_backoff_ms,
                    |mut client| {
                        let request = crate::dfs::ListPageRequest {
                            prefix: prefix.to_string(),
                            delimiter: delimiter.to_string(),
                            start_after: start_after.to_string(),
                            max_entries,
                            exclude: exclude.to_vec(),
                        };
                        async move { client.list_page(request).await }
                    },
                )
                .await?;
            pages.push(response.into_inner());
        }
        Ok(merge_pages(pages, max_entries as usize))
    }

    /// The staged writes of every shard whose path and writer id start with
    /// the given prefixes, sorted by writer id. Fails if a shard cannot be
    /// reached.
    pub async fn list_staged_writes(
        &self,
        path_prefix: &str,
        writer_id_prefix: &str,
    ) -> anyhow::Result<Vec<crate::dfs::StagedWrite>> {
        let mut writes = Vec::new();
        for peers in self.shard_peer_lists().await {
            let (response, _) = self
                .execute_rpc_internal(
                    &peers,
                    self.max_retries,
                    self.initial_backoff_ms,
                    |mut client| {
                        let request = crate::dfs::ListStagedWritesRequest {
                            path_prefix: path_prefix.to_string(),
                            writer_id_prefix: writer_id_prefix.to_string(),
                        };
                        async move { client.list_staged_writes(request).await }
                    },
                )
                .await?;
            writes.extend(response.into_inner().writes);
        }
        writes.sort_by(|a, b| a.writer_id.cmp(&b.writer_id));
        Ok(writes)
    }

    pub async fn create_file(&self, source: &Path, dest: &str) -> anyhow::Result<()> {
        // 1. Read local file
        let mut file = File::open(source)?;
        let mut buffer = Vec::new();
        file.read_to_end(&mut buffer)?;

        self.create_file_from_buffer(buffer, dest).await
    }

    pub async fn create_file_ec(
        &self,
        source: &Path,
        dest: &str,
        ec_data_shards: i32,
        ec_parity_shards: i32,
    ) -> anyhow::Result<()> {
        let mut file = File::open(source)?;
        let mut buffer = Vec::new();
        file.read_to_end(&mut buffer)?;
        self.create_file_from_buffer_ec(buffer, dest, ec_data_shards, ec_parity_shards)
            .await
    }

    /// Creates `dest`; fails if it exists (filesystem semantics).
    pub async fn create_file_from_buffer(&self, buffer: Vec<u8>, dest: &str) -> anyhow::Result<()> {
        self.put_buffer(buffer, dest, &WriteOptions::create_new())
            .await
            .map(|_| ())
    }

    /// Writes `dest` and publishes it in one step if `opts.precondition`
    /// holds then (see CreateFileRequest). Returns the published version.
    pub async fn put_buffer(
        &self,
        buffer: Vec<u8>,
        dest: &str,
        opts: &WriteOptions,
    ) -> anyhow::Result<crate::dfs::FileMetadata> {
        let mut write = self.begin_write(dest, opts.clone()).await?;
        let result = async {
            write.write(&buffer).await?;
            write.finish().await
        }
        .await;
        if result.is_err() {
            write.abort().await;
        }
        result
    }

    /// Starts a staged write of `dest` (see CreateFileRequest): its data is
    /// written block by block as it arrives, invisible to readers until
    /// `BlockWriter::finish` publishes (or seals) it.
    pub async fn begin_write(&self, dest: &str, opts: WriteOptions) -> anyhow::Result<BlockWriter> {
        let writer_id = opts
            .writer_id
            .clone()
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        let m = self.session.begin();
        let (create_resp, success_addr) = self
            .execute_rpc(Some(dest), |mut client| {
                let dest = dest.to_string();
                let writer_id = writer_id.clone();
                let precondition = opts.precondition.clone();
                let m = m.clone();
                async move {
                    let create_req = tonic::Request::new(CreateFileRequest {
                        session: m.proto(),
                        path: dest,
                        writer_id,
                        ec_data_shards: 0,
                        ec_parity_shards: 0,
                        precondition,
                    });
                    let response = m.observed(client.create_file(create_req).await)?;
                    let inner = response.get_ref();
                    if !inner.success && inner.error_message == "Not Leader" {
                        return Err(tonic::Status::unavailable(format!(
                            "Not Leader|{}",
                            inner.leader_hint
                        )));
                    }
                    Ok(response)
                }
            })
            .await?;
        let create_resp = create_resp.into_inner();
        if !create_resp.success {
            bail!("Failed to create file: {}", create_resp.error_message);
        }
        // Blocks are allocated at the Master that created the file first,
        // for read-your-writes.
        let mut alloc_masters = vec![success_addr];
        for addr in &self.master_addrs {
            if !alloc_masters.contains(addr) {
                alloc_masters.push(addr.clone());
            }
        }
        Ok(BlockWriter {
            client: self.clone(),
            dest: dest.to_string(),
            writer_id,
            opts,
            alloc_masters,
            pending: Vec::new(),
            blocks: Vec::new(),
            size: 0,
            md5: md5::Context::new(),
        })
    }

    /// The size of the blocks writes create.
    pub fn block_size(&self) -> usize {
        self.block_size
    }

    /// Allocates the next block of the write `writer_id` of `dest` and
    /// writes `buffer` to it: replicated through the ChunkServer pipeline, or
    /// as erasure-coded shards if the file's policy says so. Returns what
    /// CompleteFile needs to know about it.
    async fn write_next_block(
        &self,
        dest: &str,
        writer_id: &str,
        alloc_masters: &[String],
        buffer: Vec<u8>,
    ) -> anyhow::Result<crate::dfs::BlockReport> {
        let writer_id = writer_id.to_string();
        let m = self.session.begin();
        let (alloc_resp, _) = self
            .execute_rpc_internal(
                alloc_masters,
                self.max_retries,
                self.initial_backoff_ms,
                |mut client| {
                    let dest = dest.to_string();
                    let writer_id = writer_id.clone();
                    let m = m.clone();
                    async move {
                        let alloc_req = tonic::Request::new(AllocateBlockRequest {
                            path: dest,
                            writer_id,
                            session: m.proto(),
                        });
                        let response = m.observed(client.allocate_block(alloc_req).await)?;
                        let inner = response.get_ref();
                        if inner.block.is_none() {
                            return Err(tonic::Status::unavailable(format!(
                                "Not Leader|{}",
                                inner.leader_hint
                            )));
                        }
                        Ok(response)
                    }
                },
            )
            .await?;
        let alloc_resp = alloc_resp.into_inner();

        let block = alloc_resp
            .block
            .ok_or_else(|| anyhow!("No block allocated"))?;
        let chunk_servers = alloc_resp.chunk_server_addresses;
        let master_term = alloc_resp.master_term;
        let shard_id = alloc_resp.shard_id;

        if chunk_servers.is_empty() {
            bail!("No chunk servers available");
        }

        tracing::info!(
            block_id = %block.block_id,
            chunk_servers = ?chunk_servers,
            "Writing block to chunk servers"
        );

        let is_ec = alloc_resp.ec_data_shards > 0 && alloc_resp.ec_parity_shards > 0;
        if is_ec {
            let data_shards = alloc_resp.ec_data_shards as usize;
            let parity_shards = alloc_resp.ec_parity_shards as usize;
            let total_shards = data_shards + parity_shards;
            if chunk_servers.len() != total_shards {
                bail!(
                    "Expected {} chunk servers for EC({},{}), got {}",
                    total_shards,
                    data_shards,
                    parity_shards,
                    chunk_servers.len()
                );
            }
            let shards = dfs_common::erasure::encode(&buffer, data_shards, parity_shards)?;
            let shard_blake3 = write_ec_shards(
                self,
                &block.block_id,
                shards,
                &chunk_servers,
                master_term,
                &shard_id,
            )
            .await?;
            // actual_size is the original, unpadded size.
            return Ok(crate::dfs::BlockReport {
                block_id: block.block_id,
                blake3: integrity::hash(&buffer).to_vec(),
                actual_size: buffer.len() as u64,
                shard_blake3,
                locations: vec![],
            });
        }

        // Replicated: write through the pipeline of chunk_servers.
        let blake3 = integrity::hash(&buffer);
        let actual_size = buffer.len() as u64;
        let (channel, pipeline) = self.connect_pipeline(&chunk_servers).await?;
        let mut chunk_client =
            crate::dfs::chunk_server_service_client::ChunkServerServiceClient::with_interceptor(
                channel,
                dfs_common::telemetry::tracing_interceptor
                    as fn(tonic::Request<()>) -> Result<tonic::Request<()>, tonic::Status>,
            )
            .max_decoding_message_size(MAX_GRPC_MESSAGE_SIZE);
        let write_resp = write_block_retrying(
            &mut chunk_client,
            WriteBlockRequest {
                block_id: block.block_id.clone(),
                data: buffer,
                next_servers: pipeline[1..].to_vec(),
                expected_blake3: blake3.to_vec(),
                shard_index: -1, // replicated
                master_term,
                shard_id,
            },
        )
        .await?;
        if !write_resp.success {
            bail!("Failed to write block: {}", write_resp.error_message);
        }
        // Every replica computed the BLAKE3 of what it received.
        let locations = acknowledged(&block.block_id, pipeline, &write_resp, &blake3)?;
        if locations.len() < chunk_servers.len() {
            tracing::warn!(
                "Block {} written to {}/{} replicas",
                block.block_id,
                locations.len(),
                chunk_servers.len()
            );
        }
        Ok(crate::dfs::BlockReport {
            block_id: block.block_id,
            blake3: blake3.to_vec(),
            actual_size,
            shard_blake3: vec![],
            locations,
        })
    }

    pub async fn create_file_from_buffer_ec(
        &self,
        buffer: Vec<u8>,
        dest: &str,
        ec_data_shards: i32,
        ec_parity_shards: i32,
    ) -> anyhow::Result<()> {
        let writer_id = uuid::Uuid::new_v4().to_string();
        let opts = WriteOptions::create_new();
        let mut created = false;
        let result = self
            .create_file_from_buffer_ec_inner(
                buffer,
                dest,
                ec_data_shards,
                ec_parity_shards,
                &writer_id,
                &opts,
                &mut created,
            )
            .await;
        if result.is_err() && created {
            self.abort_write(dest, &writer_id).await;
        }
        result.map(|_| ())
    }

    #[allow(clippy::too_many_arguments)]
    async fn create_file_from_buffer_ec_inner(
        &self,
        buffer: Vec<u8>,
        dest: &str,
        ec_data_shards: i32,
        ec_parity_shards: i32,
        writer_id: &str,
        opts: &WriteOptions,
        created: &mut bool,
    ) -> anyhow::Result<crate::dfs::FileMetadata> {
        // Like create_file_from_buffer but sets EC policy in CreateFileRequest.
        let writer_id = writer_id.to_string();
        // We can't delegate to create_file_from_buffer because it would overwrite
        // the EC policy with zeros when it sends its own CreateFileRequest.
        let buffer_len = buffer.len() as u64;

        let m = self.session.begin();
        let (create_resp, success_addr) = self
            .execute_rpc(Some(dest), |mut client| {
                let dest = dest.to_string();
                let writer_id = writer_id.clone();
                let precondition = opts.precondition.clone();
                let m = m.clone();
                async move {
                    let create_req = tonic::Request::new(CreateFileRequest {
                        session: m.proto(),
                        path: dest,
                        writer_id,
                        ec_data_shards,
                        ec_parity_shards,
                        precondition,
                    });
                    let response = m.observed(client.create_file(create_req).await)?;
                    let inner = response.get_ref();
                    if !inner.success && inner.error_message == "Not Leader" {
                        return Err(tonic::Status::unavailable(format!(
                            "Not Leader|{}",
                            inner.leader_hint
                        )));
                    }
                    Ok(response)
                }
            })
            .await?;
        let create_resp = create_resp.into_inner();
        if !create_resp.success {
            bail!("Failed to create EC file: {}", create_resp.error_message);
        }
        *created = true;

        // Allocate block (master returns ec_data_shards/ec_parity_shards from file policy)
        let alloc_masters = {
            let mut m = vec![success_addr];
            for addr in &self.master_addrs {
                if !m.contains(addr) {
                    m.push(addr.clone());
                }
            }
            m
        };
        let m = self.session.begin();
        let (alloc_resp, _) = self
            .execute_rpc_internal(
                &alloc_masters,
                self.max_retries,
                self.initial_backoff_ms,
                |mut client| {
                    let dest = dest.to_string();
                    let writer_id = writer_id.clone();
                    let m = m.clone();
                    async move {
                        let alloc_req = tonic::Request::new(AllocateBlockRequest {
                            path: dest,
                            writer_id,
                            session: m.proto(),
                        });
                        let response = m.observed(client.allocate_block(alloc_req).await)?;
                        let inner = response.get_ref();
                        if inner.block.is_none() {
                            return Err(tonic::Status::unavailable(format!(
                                "Not Leader|{}",
                                inner.leader_hint
                            )));
                        }
                        Ok(response)
                    }
                },
            )
            .await?;
        let alloc_resp = alloc_resp.into_inner();
        let block = alloc_resp
            .block
            .ok_or_else(|| anyhow!("No block allocated"))?;
        let chunk_servers = alloc_resp.chunk_server_addresses;
        let master_term = alloc_resp.master_term;
        let shard_id = alloc_resp.shard_id;

        if chunk_servers.is_empty() {
            bail!("No chunk servers available for EC write");
        }

        // EC write: encode + parallel shard writes
        let data_shards = alloc_resp.ec_data_shards as usize;
        let parity_shards = alloc_resp.ec_parity_shards as usize;
        let total_shards = data_shards + parity_shards;
        let original_size = buffer_len;

        if data_shards == 0 || parity_shards == 0 {
            bail!(
                "Master returned non-EC policy (data={}, parity={}) for EC file",
                data_shards,
                parity_shards
            );
        }
        if chunk_servers.len() != total_shards {
            bail!(
                "Expected {} chunk servers for EC({},{}), got {}",
                total_shards,
                data_shards,
                parity_shards,
                chunk_servers.len()
            );
        }

        let shards = dfs_common::erasure::encode(&buffer, data_shards, parity_shards)?;
        let shard_blake3 = write_ec_shards(
            self,
            &block.block_id,
            shards,
            &chunk_servers,
            master_term,
            &shard_id,
        )
        .await?;

        // Complete file
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        let ec_block_report = crate::dfs::BlockReport {
            block_id: block.block_id.clone(),
            blake3: integrity::hash(&buffer).to_vec(),
            actual_size: original_size,
            shard_blake3,
            locations: vec![],
        };
        let m = self.session.begin();
        let (complete_resp, _) = self
            .execute_rpc(Some(dest), |mut client| {
                let m = m.clone();
                let dest = dest.to_string();
                let blocks = vec![ec_block_report.clone()];
                let writer_id = writer_id.clone();
                let precondition = opts.precondition.clone();
                let attributes = opts.attributes.clone();
                let stage_only = opts.stage_only;
                async move {
                    let complete_req = tonic::Request::new(CompleteFileRequest {
                        path: dest,
                        writer_id,
                        size: original_size,
                        etag_md5: opts.etag_md5.clone().unwrap_or_default(),
                        created_at_ms: now,
                        blocks,
                        precondition,
                        attributes,
                        stage_only,
                        part_of: opts.part_of.clone().unwrap_or_default(),
                        container: opts.container.clone().unwrap_or_default(),
                        session: m.proto(),
                    });
                    m.observed(client.complete_file(complete_req).await)
                }
            })
            .await?;
        published(complete_resp.into_inner())
    }

    pub async fn get_file_info(
        &self,
        path: &str,
    ) -> anyhow::Result<Option<crate::dfs::FileMetadata>> {
        let (info_resp, _) = self
            .execute_rpc(Some(path), |mut client| {
                let path = path.to_string();
                async move {
                    let info_req = tonic::Request::new(GetFileInfoRequest { path });
                    client.get_file_info(info_req).await
                }
            })
            .await?;
        Ok(info_resp.into_inner().metadata)
    }

    pub async fn get_file(&self, source: &str, dest: &Path) -> anyhow::Result<()> {
        // 1. Get file info from Master
        let (info_resp, _) = self
            .execute_rpc(Some(source), |mut client| {
                let source = source.to_string();
                async move {
                    let info_req = tonic::Request::new(GetFileInfoRequest { path: source });
                    client.get_file_info(info_req).await
                }
            })
            .await?;
        let info_resp = info_resp.into_inner();

        if !info_resp.found {
            bail!("File not found");
        }

        let metadata = info_resp.metadata.ok_or_else(|| anyhow!("No metadata"))?;
        let mut file = File::create(dest)?;

        // 2. Read blocks from ChunkServers
        for block in metadata.blocks {
            let data = if block.ec_data_shards > 0 {
                self.read_ec_block(&block).await?
            } else {
                self.read_block_range(&block.locations, &block.block_id, 0, 0, block_hash(&block)?)
                    .await?
            };
            file.write_all(&data)?;
        }

        Ok(())
    }

    /// Read a specific range of bytes from a file
    /// Returns the data as Vec<u8>
    pub async fn read_file_range(
        &self,
        path: &str,
        offset: u64,
        length: u64,
    ) -> anyhow::Result<Vec<u8>> {
        // 1. Get file info from Master
        let (info_resp, _) = self
            .execute_rpc(Some(path), |mut client| {
                let path = path.to_string();
                async move {
                    let info_req = tonic::Request::new(GetFileInfoRequest { path });
                    client.get_file_info(info_req).await
                }
            })
            .await?;
        let info_resp = info_resp.into_inner();

        if !info_resp.found {
            bail!("File not found");
        }

        let metadata = info_resp.metadata.ok_or_else(|| anyhow!("No metadata"))?;
        self.read_version_range(&metadata, offset, length).await
    }

    /// Reads `length` bytes at `offset` of the version `metadata` describes
    /// (as returned by get_file_info), whatever version is current now.
    pub async fn read_version_range(
        &self,
        metadata: &crate::dfs::FileMetadata,
        offset: u64,
        length: u64,
    ) -> anyhow::Result<Vec<u8>> {
        let path = &metadata.path;
        // Validate range
        if offset >= metadata.size {
            bail!("Offset {} exceeds file size {}", offset, metadata.size);
        }

        let bytes_to_read = std::cmp::min(length, metadata.size - offset);
        let mut result = Vec::with_capacity(bytes_to_read as usize);
        let end_offset = offset + bytes_to_read;

        tracing::info!(
            "read_file_range: path={}, offset={}, length={}, bytes_to_read={}, file_size={}, blocks={}",
            path, offset, length, bytes_to_read, metadata.size, metadata.blocks.len()
        );

        // Track cumulative file position
        let mut file_position = 0u64;

        // 2. Read blocks from ChunkServers
        tracing::info!(
            "Starting block iteration: {} blocks to process",
            metadata.blocks.len()
        );
        for block in metadata.blocks.iter().cloned() {
            tracing::debug!(
                "Processing block: id={}, size={}, locations={:?}",
                block.block_id,
                block.size,
                block.locations
            );

            // Calculate this block's position in the file
            let block_start = file_position;
            let block_end = file_position + block.size;

            // Move to next block
            file_position += block.size;

            // Skip blocks completely before our range
            if block_end <= offset {
                tracing::debug!("Skipping block {} (before range)", block.block_id);
                continue;
            }

            // Stop if we've read past our range
            if block_start >= end_offset {
                tracing::debug!("Stopping at block {} (past range)", block.block_id);
                break;
            }

            // Calculate offset and length within this block
            let block_offset = offset.saturating_sub(block_start);

            let block_read_end = std::cmp::min(block.size, end_offset - block_start);
            let block_length = block_read_end - block_offset;

            tracing::info!(
                "Reading from block {}: block_start={}, block_end={}, offset={}, length={}",
                block.block_id,
                block_start,
                block_end,
                block_offset,
                block_length
            );

            let data = if block.ec_data_shards > 0 {
                // For EC blocks: read the full block and apply offset/length slice
                let full = self.read_ec_block(&block).await?;
                let start = block_offset as usize;
                let end = (block_offset + block_length) as usize;
                full[start..end.min(full.len())].to_vec()
            } else {
                self.read_block_range(
                    &block.locations,
                    &block.block_id,
                    block_offset,
                    block_length,
                    block_hash(&block)?,
                )
                .await?
            };
            result.extend_from_slice(&data);
        }

        tracing::info!(
            "read_file_range completed: returned {} bytes (expected {})",
            result.len(),
            bytes_to_read
        );

        Ok(result)
    }

    /// Download file with concurrent block fetching for better performance
    /// This method fetches multiple blocks in parallel
    pub async fn get_file_concurrent(&self, source: &str, dest: &Path) -> anyhow::Result<()> {
        let data = self.get_file_content(source).await?;
        let mut file = File::create(dest)?;
        file.write_all(&data)?;
        Ok(())
    }

    /// Fetch file content in memory
    pub async fn get_file_content(&self, source: &str) -> anyhow::Result<Vec<u8>> {
        Ok(self.get_version(source).await?.1)
    }

    /// The current version of `source`: its metadata and the data of that
    /// same version.
    pub async fn get_version(
        &self,
        source: &str,
    ) -> anyhow::Result<(crate::dfs::FileMetadata, Vec<u8>)> {
        // 1. Get file info from Master
        let (info_resp, _) = self
            .execute_rpc(Some(source), |mut client| {
                let source = source.to_string();
                async move {
                    let info_req = tonic::Request::new(GetFileInfoRequest { path: source });
                    client.get_file_info(info_req).await
                }
            })
            .await?;
        let info_resp = info_resp.into_inner();

        if !info_resp.found {
            bail!("File not found");
        }

        let metadata = info_resp.metadata.ok_or_else(|| anyhow!("No metadata"))?;
        let blocks = metadata.blocks.clone();

        if blocks.is_empty() {
            return Ok((metadata, Vec::new()));
        }

        // 2. Fetch all blocks concurrently
        let mut fetch_tasks = Vec::new();

        for (idx, block) in blocks.iter().enumerate() {
            let block_clone = block.clone();
            let self_clone = self.clone();

            let task = tokio::spawn(async move {
                self_clone
                    .fetch_single_block(&block_clone)
                    .await
                    .map(|data| (idx, data))
            });

            fetch_tasks.push(task);
        }

        // 3. Wait for all blocks and collect results
        let mut block_data: Vec<(usize, Vec<u8>)> = Vec::new();

        for task in fetch_tasks {
            match task.await {
                Ok(Ok(data)) => block_data.push(data),
                Ok(Err(e)) => return Err(e),
                Err(e) => bail!("Task join error: {}", e),
            }
        }

        // 4. Sort by block index and join
        block_data.sort_by_key(|(idx, _)| *idx);

        let mut result = Vec::with_capacity(metadata.size as usize);
        for (_, data) in block_data {
            result.extend_from_slice(&data);
        }

        Ok((metadata, result))
    }

    /// Read a block range from a single ChunkServer location, verified
    /// against the block's BLAKE3 `expected` (see ReadBlockResponse).
    /// `length = 0` means to the end of the block. A copy that fails
    /// verification is reported to the Masters as a bad block.
    async fn read_block_from_location(
        &self,
        location: &str,
        block_id: &str,
        offset: u64,
        length: u64,
        expected: Hash,
    ) -> anyhow::Result<Vec<u8>> {
        // Bounded as a whole (connect, handshake and transfer), so an
        // unresponsive ChunkServer makes the caller try the next replica.
        let resp = tokio::time::timeout(CHUNK_READ_TIMEOUT, async {
            let channel = self.connect_endpoint(location, Role::ChunkServer).await?;
            let mut client = ChunkServerServiceClient::with_interceptor(
                channel,
                dfs_common::telemetry::tracing_interceptor
                    as fn(tonic::Request<()>) -> Result<tonic::Request<()>, tonic::Status>,
            )
            .max_decoding_message_size(MAX_GRPC_MESSAGE_SIZE);

            let request = tonic::Request::new(ReadBlockRequest {
                block_id: block_id.to_string(),
                offset,
                length,
            });
            anyhow::Ok(client.read_block(request).await?.into_inner())
        })
        .await
        .map_err(|_| anyhow::anyhow!("Reading block {} from {} timed out", block_id, location))??;
        match verified_range(&resp, offset, length, &expected) {
            Ok(data) => Ok(data),
            Err(e) => {
                tracing::error!("Block {} on {} is corrupt: {}", block_id, location, e);
                let client = self.clone();
                let (id, loc) = (block_id.to_string(), location.to_string());
                tokio::spawn(async move { client.report_bad_block(&id, &loc).await });
                Err(Corrupt(format!("block {} on {}: {}", block_id, location, e)).into())
            }
        }
    }

    /// Tells every Master that the copy of `block_id` on `location` failed
    /// verification (best effort: the leader of the block's shard keeps it
    /// and asks the server to verify the copy; the other Masters refuse).
    async fn report_bad_block(&self, block_id: &str, location: &str) {
        for master in self.shard_peer_lists().await.into_iter().flatten() {
            let Ok(channel) = self.connect_endpoint(&master, Role::Master).await else {
                continue;
            };
            let request = crate::dfs::ReportBadBlockRequest {
                block_id: block_id.to_string(),
                location: location.to_string(),
            };
            if let Err(e) = MasterServiceClient::new(channel)
                .report_bad_block(request)
                .await
            {
                tracing::debug!("Reporting bad block {} to {}: {}", block_id, master, e);
            }
        }
    }

    /// Read a block range from the given locations, applying hedging if configured.
    /// Tries locations sequentially (or with hedge delay) until one succeeds.
    async fn read_block_range(
        &self,
        locations: &[String],
        block_id: &str,
        offset: u64,
        length: u64,
        expected: Hash,
    ) -> anyhow::Result<Vec<u8>> {
        if locations.is_empty() {
            bail!("Block {} has no locations", block_id);
        }

        let hedge_delay = match self.hedge_delay_ms {
            Some(d) if locations.len() > 1 => tokio::time::Duration::from_millis(d),
            _ => {
                for location in locations {
                    match self
                        .read_block_from_location(location, block_id, offset, length, expected)
                        .await
                    {
                        Ok(data) => return Ok(data),
                        Err(e) => tracing::warn!(
                            "Failed to read block {} from {}: {}",
                            block_id,
                            location,
                            e
                        ),
                    }
                }
                bail!("Failed to read block {} from any location", block_id);
            }
        };

        // Hedged path: spawn primary, race against hedge delay.
        let mut primary_done = false;
        let self1 = self.clone();
        let bid = block_id.to_string();
        let loc0 = locations[0].clone();
        let mut primary = tokio::spawn(async move {
            self1
                .read_block_from_location(&loc0, &bid, offset, length, expected)
                .await
        });

        tokio::select! {
            result = &mut primary => {
                let r = result.unwrap_or_else(|e| Err(anyhow::anyhow!("Task error: {}", e)));
                if r.is_ok() {
                    // Primary succeeded before hedge delay — no need to hedge.
                    return r;
                }
                tracing::warn!(
                    "Primary fast-failed for block {}, launching hedge immediately",
                    block_id
                );
                // Mark primary as exhausted so we don't re-poll it below.
                primary_done = true;
            }
            _ = tokio::time::sleep(hedge_delay) => {
                tracing::debug!("Hedge triggered for block {} after {:?}", block_id, hedge_delay);
            }
        }

        // Launch hedge to the next location.
        let self2 = self.clone();
        let bid2 = block_id.to_string();
        let loc1 = locations[1].clone();
        let mut hedge = tokio::spawn(async move {
            self2
                .read_block_from_location(&loc1, &bid2, offset, length, expected)
                .await
        });

        if primary_done {
            // Primary already exhausted — only hedge can help.
            primary.abort(); // no-op since already done, but explicit
            let hr = hedge
                .await
                .unwrap_or_else(|e| Err(anyhow::anyhow!("Hedge task error: {}", e)));
            if hr.is_ok() {
                return hr;
            }
            tracing::warn!("Hedge also failed for block {}", block_id);
            // Fall through to sequential fallback below.
        } else {
            // Both are still running — race them.
            // Collect which finished first and its result, then handle the sibling OUTSIDE
            // the select! to keep this future cancellation-safe.
            enum Winner {
                Primary(anyhow::Result<Vec<u8>>),
                Hedge(anyhow::Result<Vec<u8>>),
            }

            let winner = tokio::select! {
                result = &mut primary => Winner::Primary(
                    result.unwrap_or_else(|e| Err(anyhow::anyhow!("Primary task error: {}", e)))
                ),
                result = &mut hedge => Winner::Hedge(
                    result.unwrap_or_else(|e| Err(anyhow::anyhow!("Hedge task error: {}", e)))
                ),
            };

            match winner {
                Winner::Primary(r) if r.is_ok() => {
                    hedge.abort();
                    return r;
                }
                Winner::Hedge(r) if r.is_ok() => {
                    primary.abort();
                    return r;
                }
                Winner::Primary(_) => {
                    tracing::warn!(
                        "Primary hedged read failed for block {}, waiting for hedge",
                        block_id
                    );
                    let hr = hedge
                        .await
                        .unwrap_or_else(|e| Err(anyhow::anyhow!("Hedge task error: {}", e)));
                    if hr.is_ok() {
                        return hr;
                    }
                    tracing::warn!("Hedge also failed for block {}", block_id);
                    // Fall through to sequential fallback below.
                }
                Winner::Hedge(_) => {
                    tracing::warn!(
                        "Hedge read failed for block {}, waiting for primary",
                        block_id
                    );
                    let pr = primary
                        .await
                        .unwrap_or_else(|e| Err(anyhow::anyhow!("Primary task error: {}", e)));
                    if pr.is_ok() {
                        return pr;
                    }
                    tracing::warn!("Primary also failed for block {}", block_id);
                    // Fall through to sequential fallback below.
                }
            }
        }

        // Both hedged replicas failed — fall back to remaining replicas sequentially.
        tracing::warn!(
            "Hedged read failed for block {} (first 2 replicas), trying remaining",
            block_id
        );
        for location in locations.iter().skip(2) {
            match self
                .read_block_from_location(location, block_id, offset, length, expected)
                .await
            {
                Ok(data) => return Ok(data),
                Err(e) => {
                    tracing::warn!("Failed to read block {} from {}: {}", block_id, location, e)
                }
            }
        }

        bail!("Failed to read block {} from any location", block_id)
    }

    /// Read an EC-encoded block by fetching all k+m shards concurrently and reconstructing.
    async fn read_ec_block(&self, block: &crate::dfs::BlockInfo) -> anyhow::Result<Vec<u8>> {
        let data_shards = block.ec_data_shards as usize;
        let parity_shards = block.ec_parity_shards as usize;
        let original_size = block.original_size as usize;
        let total = data_shards + parity_shards;

        if block.shard_blake3.len() != total {
            bail!(
                "EC block {} has no BLAKE3 recorded for each shard",
                block.block_id
            );
        }
        let expected = block_hash(block)?;
        // Fetch all shards concurrently; each is verified against its BLAKE3,
        // and one that fails is not used (it counts as missing).
        let mut fetch_futs = Vec::new();
        for (i, loc) in block.locations.iter().enumerate() {
            let block_id = block.block_id.clone();
            let loc = loc.clone();
            let self_clone = self.clone();
            let expected = block.shard_blake3.get(i).and_then(|h| integrity::parse(h));
            fetch_futs.push(async move {
                let result = match expected {
                    Some(expected) => {
                        self_clone
                            .read_block_from_location(&loc, &block_id, 0, 0, expected)
                            .await
                    }
                    None => Err(anyhow!("shard {} has no BLAKE3", i)),
                };
                (i, result)
            });
        }
        let results = futures_util::future::join_all(fetch_futs).await;

        let mut opt_shards: Vec<Option<Vec<u8>>> = vec![None; total];
        let mut available = 0usize;
        for (i, result) in results {
            if i >= total {
                continue;
            }
            if let Ok(data) = result {
                opt_shards[i] = Some(data);
                available += 1;
            }
        }

        if available < data_shards {
            bail!(
                "EC block {} unrecoverable: only {}/{} shards available",
                block.block_id,
                available,
                data_shards
            );
        }

        // Fast path: all data shards present — just concatenate
        let all_data_ok = opt_shards[..data_shards].iter().all(|s| s.is_some());
        let data = if all_data_ok {
            let mut result = Vec::new();
            for s in &opt_shards[..data_shards] {
                result.extend_from_slice(s.as_ref().unwrap());
            }
            result.truncate(original_size);
            result
        } else {
            // Degraded read: RS decode
            dfs_common::erasure::decode(&mut opt_shards, data_shards, parity_shards, original_size)?
        };
        // Shards that match their own hashes may still be shards of other
        // data (a faulty encoder): the decoded data must be the block's.
        let actual = integrity::hash(&data);
        if actual != expected {
            return Err(Corrupt(format!(
                "EC block {} decodes to data with BLAKE3 {}, expected {}",
                block.block_id,
                integrity::hex(&actual),
                integrity::hex(&expected)
            ))
            .into());
        }
        Ok(data)
    }

    /// Helper function to fetch a single block from any available location.
    /// For EC blocks, uses the EC read path (concurrent shard fetch + RS decode if needed).
    pub async fn fetch_single_block(&self, block: &dfs::BlockInfo) -> anyhow::Result<Vec<u8>> {
        if block.locations.is_empty() {
            bail!("Block {} has no locations", block.block_id);
        }
        if block.ec_data_shards > 0 {
            self.read_ec_block(block).await
        } else {
            self.read_block_range(&block.locations, &block.block_id, 0, 0, block_hash(block)?)
                .await
        }
    }

    pub async fn exists(
        &self,
        path: &str,
    ) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        let (info_resp, _) = self
            .execute_rpc(Some(path), |mut client| {
                let path = path.to_string();
                async move {
                    let info_req = tonic::Request::new(GetFileInfoRequest { path });
                    client.get_file_info(info_req).await
                }
            })
            .await?;
        Ok(info_resp.into_inner().found)
    }

    /// Moves `[split_key, end of its range)` from the shard that owns
    /// `split_key` to a standby shard. Returns once the range is frozen; the
    /// move completes in the background.
    pub async fn split_range(&self, split_key: &str) -> anyhow::Result<crate::dfs::SplitInfo> {
        let (resp, _) = self
            .execute_rpc(Some(split_key), |mut client| {
                let req = crate::dfs::SplitRangeRequest {
                    split_key: split_key.to_string(),
                };
                async move { client.split_range(tonic::Request::new(req)).await }
            })
            .await?;
        resp.into_inner()
            .split
            .ok_or_else(|| anyhow::anyhow!("The Master returned no split"))
    }

    /// Moves the copy of `block_id` (a block of `path`) on `source` to
    /// `target`. Returns once the move is scheduled; the block's locations
    /// change when the target reports the copy.
    pub async fn move_block(
        &self,
        path: &str,
        block_id: &str,
        source: &str,
        target: &str,
    ) -> anyhow::Result<()> {
        let (resp, _) = self
            .execute_rpc(Some(path), |mut client| {
                let req = crate::dfs::MoveBlockRequest {
                    path: path.to_string(),
                    block_id: block_id.to_string(),
                    source: source.to_string(),
                    target: target.to_string(),
                };
                async move { client.move_block(tonic::Request::new(req)).await }
            })
            .await?;
        let resp = resp.into_inner();
        if !resp.success {
            bail!("Move rejected: {}", resp.error_message);
        }
        Ok(())
    }

    /// The versions of `path` that were replaced or deleted and are still kept.
    pub async fn list_versions(&self, path: &str) -> anyhow::Result<Vec<crate::dfs::OldVersion>> {
        let (resp, _) = self
            .execute_rpc(Some(path), |mut client| {
                let path = path.to_string();
                let req = crate::dfs::ListVersionsRequest { path };
                async move { client.list_versions(tonic::Request::new(req)).await }
            })
            .await?;
        Ok(resp.into_inner().versions)
    }

    /// Makes an old version of `path` the current one again.
    pub async fn restore_version(&self, path: &str, generation: u64) -> anyhow::Result<()> {
        let m = self.session.begin();
        let (resp, _) = self
            .execute_rpc(Some(path), |mut client| {
                let m = m.clone();
                let path = path.to_string();
                async move {
                    let req = crate::dfs::RestoreVersionRequest {
                        path,
                        generation,
                        session: m.proto(),
                    };
                    m.observed(client.restore_version(tonic::Request::new(req)).await)
                }
            })
            .await?;
        let resp = resp.into_inner();
        if !resp.success {
            bail!("{}", resp.error_message);
        }
        Ok(())
    }

    pub async fn list_nodes(&self) -> anyhow::Result<Vec<crate::dfs::MasterNode>> {
        let (resp, _) = self
            .execute_rpc(Some("/"), |mut client| async move {
                let req = crate::dfs::ListNodesRequest {};
                client.list_nodes(tonic::Request::new(req)).await
            })
            .await?;
        Ok(resp.into_inner().nodes)
    }

    /// Has all ranges move off the Master `id`, or lets it have some again.
    pub async fn drain_node(&self, id: u64, draining: bool) -> anyhow::Result<()> {
        let (resp, _) = self
            .execute_rpc(Some("/"), |mut client| async move {
                let req = crate::dfs::DrainNodeRequest { id, draining };
                client.drain_node(tonic::Request::new(req)).await
            })
            .await?;
        if !resp.into_inner().success {
            bail!("There is no node {}", id);
        }
        Ok(())
    }

    /// Best-effort discard of a write this client staged but did not publish.
    async fn abort_write(&self, path: &str, writer_id: &str) {
        if let Err(e) = self.abort_writes(path, writer_id, false).await {
            tracing::warn!("Could not abort write {} of {}: {:#}", writer_id, path, e);
        }
    }

    /// Discards the staged write `writer_id` of `path` or, with `prefix`,
    /// every staged write of `path` whose id starts with `writer_id`.
    pub async fn abort_writes(
        &self,
        path: &str,
        writer_id: &str,
        prefix: bool,
    ) -> anyhow::Result<()> {
        let m = self.session.begin();
        self.execute_rpc(Some(path), |mut client| {
            let req = crate::dfs::AbortWriteRequest {
                path: path.to_string(),
                writer_id: writer_id.to_string(),
                prefix,
                session: m.proto(),
            };
            let m = m.clone();
            async move { m.observed(client.abort_write(tonic::Request::new(req)).await) }
        })
        .await?;
        Ok(())
    }

    /// Publishes, in one step, a version of `req.path` made of sealed staged
    /// writes (see ComposeFileRequest).
    pub async fn compose_file(
        &self,
        req: crate::dfs::ComposeFileRequest,
    ) -> anyhow::Result<crate::dfs::FileMetadata> {
        let path = req.path.clone();
        let m = self.session.begin();
        let (resp, _) = self
            .execute_rpc(Some(&path), |mut client| {
                let mut req = req.clone();
                req.session = m.proto();
                let m = m.clone();
                async move { m.observed(client.compose_file(tonic::Request::new(req)).await) }
            })
            .await?;
        let resp = resp.into_inner();
        if !resp.success {
            bail!("Failed to compose {}: {}", path, resp.error_message);
        }
        resp.metadata
            .ok_or_else(|| anyhow!("ComposeFile returned no metadata"))
    }

    pub async fn delete_file(&self, path: &str) -> anyhow::Result<()> {
        self.delete_file_if_empty(path, "", &[]).await
    }

    /// Delete `path`; with an `empty_prefix`, only if no file other than
    /// `path` and `also_delete` is under it, deleting `also_delete` and
    /// aborting the staged writes under the prefix in the same step (S3
    /// DeleteBucket). The error then carries NOT_EMPTY.
    pub async fn delete_file_if_empty(
        &self,
        path: &str,
        empty_prefix: &str,
        also_delete: &[String],
    ) -> anyhow::Result<()> {
        let m = self.session.begin();
        let (delete_resp, _) = self
            .execute_rpc(Some(path), |mut client| {
                let path = path.to_string();
                let empty_prefix = empty_prefix.to_string();
                let also_delete = also_delete.to_vec();
                let m = m.clone();
                async move {
                    let delete_req = tonic::Request::new(DeleteFileRequest {
                        path,
                        empty_prefix,
                        also_delete,
                        session: m.proto(),
                    });
                    let response = m.observed(client.delete_file(delete_req).await)?;
                    let inner = response.get_ref();
                    if !inner.success && inner.error_message == "Not Leader" {
                        return Err(tonic::Status::unavailable(format!(
                            "Not Leader|{}",
                            inner.leader_hint
                        )));
                    }
                    Ok(response)
                }
            })
            .await?;
        let delete_resp = delete_resp.into_inner();

        if !delete_resp.success {
            bail!("Failed to delete file: {}", delete_resp.error_message);
        }

        Ok(())
    }

    /// Replaces the attributes of `path`'s current version that start with
    /// `prefix` by `attributes`, without a new version (see
    /// UpdateAttributesRequest). With `if_generation` > 0, only if the
    /// current version has that generation.
    pub async fn update_attributes(
        &self,
        path: &str,
        prefix: &str,
        attributes: HashMap<String, String>,
        if_generation: u64,
    ) -> anyhow::Result<()> {
        let m = self.session.begin();
        let (resp, _) = self
            .execute_rpc(Some(path), |mut client| {
                let req = crate::dfs::UpdateAttributesRequest {
                    path: path.to_string(),
                    prefix: prefix.to_string(),
                    attributes: attributes.clone(),
                    if_generation,
                    session: m.proto(),
                };
                let m = m.clone();
                async move {
                    let response =
                        m.observed(client.update_attributes(tonic::Request::new(req)).await)?;
                    let inner = response.get_ref();
                    if !inner.success && inner.error_message == "Not Leader" {
                        return Err(tonic::Status::unavailable(format!(
                            "Not Leader|{}",
                            inner.leader_hint
                        )));
                    }
                    Ok(response)
                }
            })
            .await?;
        let resp = resp.into_inner();
        if !resp.success {
            bail!("{}", resp.error_message);
        }
        Ok(())
    }

    pub async fn rename_file(&self, source: &str, dest: &str) -> anyhow::Result<()> {
        // Use source path for routing
        let m = self.session.begin();
        let (rename_resp, _) = self
            .execute_rpc(Some(source), |mut client| {
                let source = source.to_string();
                let dest = dest.to_string();
                let m = m.clone();
                async move {
                    let rename_req = tonic::Request::new(RenameRequest {
                        source_path: source,
                        dest_path: dest,
                        session: m.proto(),
                    });
                    let response = m.observed(client.rename(rename_req).await)?;
                    let inner = response.get_ref();

                    if !inner.success && inner.error_message == "Not Leader" {
                        return Err(tonic::Status::unavailable(format!(
                            "Not Leader|{}",
                            inner.leader_hint
                        )));
                    }
                    if !inner.redirect_hint.is_empty() {
                        return Err(tonic::Status::out_of_range(format!(
                            "REDIRECT:{}",
                            inner.redirect_hint
                        )));
                    }
                    Ok(response)
                }
            })
            .await?;
        let rename_resp = rename_resp.into_inner();
        if rename_resp.success {
            Ok(())
        } else {
            bail!("Failed to rename file: {}", rename_resp.error_message);
        }
    }

    pub async fn initiate_shuffle(&self, prefix: &str) -> anyhow::Result<()> {
        let (resp, _) = self
            .execute_rpc(Some(prefix), |mut client| {
                let prefix = prefix.to_string();
                async move {
                    let req = tonic::Request::new(crate::dfs::InitiateShuffleRequest { prefix });
                    let response = client.initiate_shuffle(req).await?;
                    let inner = response.get_ref();
                    if !inner.success && inner.error_message == "Not Leader" {
                        return Err(tonic::Status::unavailable(format!(
                            "Not Leader|{}",
                            inner.leader_hint
                        )));
                    }
                    if !inner.error_message.is_empty()
                        && inner.error_message.starts_with("REDIRECT:")
                    {
                        return Err(tonic::Status::out_of_range(inner.error_message.clone()));
                    }
                    Ok(response)
                }
            })
            .await?;

        if resp.into_inner().success {
            Ok(())
        } else {
            bail!("Failed to initiate shuffle")
        }
    }

    /// Peers of the shard owning `key` in the cached ShardMap (empty if unknown).
    fn shard_peers_for_key(&self, key: &str) -> Vec<String> {
        let map = self.shard_map.read().unwrap();
        map.get_shard(key)
            .and_then(|shard_id| map.get_shard_peers(&shard_id))
            .unwrap_or_default()
    }

    async fn execute_rpc<F, Fut, R>(&self, key: Option<&str>, f: F) -> anyhow::Result<(R, String)>
    where
        F: Fn(
            MasterServiceClient<
                tonic::service::interceptor::InterceptedService<
                    Channel,
                    fn(tonic::Request<()>) -> Result<tonic::Request<()>, tonic::Status>,
                >,
            >,
        ) -> Fut,
        Fut: std::future::Future<Output = Result<R, tonic::Status>>,
    {
        let mut initial_targets = Vec::new();
        if let Some(k) = key {
            initial_targets = self.shard_peers_for_key(k);
            // The ShardMap starts empty. When Config Servers are configured, load it
            // before the first routed RPC instead of falling back to the default
            // master address (which may be unreachable, so no REDIRECT would ever
            // trigger a refresh).
            if initial_targets.is_empty() && !self.config_server_addrs.is_empty() {
                if let Err(e) = self.refresh_shard_map().await {
                    tracing::warn!("ShardMap refresh before routing failed: {}", e);
                }
                initial_targets = self.shard_peers_for_key(k);
            }
        }

        if initial_targets.is_empty() {
            initial_targets = self.master_addrs.clone();
        }

        self.execute_rpc_internal(
            &initial_targets,
            self.max_retries,
            self.initial_backoff_ms,
            f,
        )
        .await
    }

    async fn execute_rpc_internal<F, Fut, T>(
        &self,
        masters: &[String],
        max_retries: usize,
        initial_backoff_ms: u64,
        f: F,
    ) -> anyhow::Result<(T, String)>
    where
        F: Fn(
            MasterServiceClient<
                tonic::service::interceptor::InterceptedService<
                    Channel,
                    fn(tonic::Request<()>) -> Result<tonic::Request<()>, tonic::Status>,
                >,
            >,
        ) -> Fut,
        Fut: std::future::Future<Output = Result<T, tonic::Status>>,
    {
        let mut attempt = 0;
        let mut backoff = Duration::from_millis(initial_backoff_ms);
        let mut leader_hint: Option<String> = None;
        // Following a leader or shard redirect is routing, not a failed try,
        // so it does not use up max_retries; it is bounded separately.
        const MAX_REDIRECTS: usize = 8;
        let mut redirects = 0;

        loop {
            attempt += 1;

            let targets = if let Some(hint) = leader_hint.take() {
                tracing::info!("Using leader hint: {}", hint);
                let mut t = vec![hint];
                t.extend_from_slice(masters);
                t
            } else {
                masters.to_vec()
            };

            for master_addr in targets {
                if master_addr.is_empty() {
                    continue;
                }

                let addr = master_addr.clone();
                let resolved_addr = self.resolve_url(&addr);
                // Bounded, so an unresponsive Master (partitioned, or a black-holed
                // connection) makes us try the next one instead of hanging forever.
                let endpoint = match self.tls.grpc_endpoint(&resolved_addr, Role::Master) {
                    Ok(endpoint) => endpoint
                        .connect_timeout(MASTER_CONNECT_TIMEOUT)
                        .timeout(MASTER_RPC_TIMEOUT),
                    Err(e) => {
                        tracing::error!("Invalid URL {}: {}", resolved_addr, e);
                        continue;
                    }
                };

                let channel = match endpoint.connect().await {
                    Ok(channel) => channel,
                    Err(e) => {
                        tracing::error!(
                            "Failed to connect to {} (resolved: {}): {}",
                            addr,
                            resolved_addr,
                            e
                        );
                        continue;
                    }
                };

                let client = MasterServiceClient::with_interceptor(
                    channel,
                    dfs_common::telemetry::tracing_interceptor
                        as fn(tonic::Request<()>) -> Result<tonic::Request<()>, tonic::Status>,
                );
                let client = client.max_decoding_message_size(MAX_GRPC_MESSAGE_SIZE);

                match f(client).await {
                    Ok(res) => return Ok((res, master_addr)),
                    Err(status) => {
                        let msg = status.message();
                        tracing::info!(
                            "RPC to {} failed: code={:?}, message={}",
                            master_addr,
                            status.code(),
                            msg
                        );
                        if msg.starts_with("REDIRECT:") {
                            let parts: Vec<&str> = msg.splitn(2, ':').collect();
                            if parts.len() > 1 && !parts[1].is_empty() {
                                leader_hint = Some(parts[1].to_string());
                                tracing::info!(
                                    "Received SHARD REDIRECT to: {}. Refreshing ShardMap...",
                                    parts[1]
                                );

                                // Refresh shard map in background or inline
                                let self_clone = self.clone();
                                tokio::spawn(async move {
                                    let _ = self_clone.refresh_shard_map().await;
                                });
                                break;
                            }
                        }

                        if msg.starts_with("Not Leader|") || msg.starts_with("LEADER_CHANGED|") {
                            let parts: Vec<&str> = msg.split('|').collect();
                            if parts.len() > 1 && !parts[1].is_empty() {
                                leader_hint = Some(parts[1].to_string());
                                tracing::info!("Received leader hint: {}", parts[1]);
                                break;
                            }
                        }

                        // A range moving between shards: retry, with a fresh map.
                        if msg.starts_with("RANGE_UNAVAILABLE") {
                            let self_clone = self.clone();
                            tokio::spawn(async move {
                                let _ = self_clone.refresh_shard_map().await;
                            });
                        }

                        // A timed-out Master may be partitioned: try the next one.
                        if msg.contains("Not Leader")
                            || msg.starts_with("LEADER_CHANGED")
                            || matches!(
                                status.code(),
                                tonic::Code::Unavailable
                                    | tonic::Code::Cancelled
                                    | tonic::Code::DeadlineExceeded
                            )
                        {
                            continue;
                        }
                        return Err(status.into());
                    }
                }
            }

            // A redirect within the budget is followed at once and does not
            // count as a try. Past it the servers are sending the request in
            // a circle (during a split, the target redirects to the source,
            // which answers RANGE_UNAVAILABLE): back off as after a failure.
            let free_redirect = leader_hint.is_some() && redirects < MAX_REDIRECTS;
            if free_redirect {
                redirects += 1;
                attempt -= 1;
            }
            if attempt >= max_retries {
                break;
            }

            if free_redirect {
                tracing::info!("Retrying with leader hint...");
            } else {
                tracing::info!("No leader found, retrying in {:?}...", backoff);
                sleep(backoff).await;
                backoff = std::cmp::min(backoff * 2, Duration::from_secs(5));
            }
        }

        bail!("No available leader found after retries")
    }

    pub async fn refresh_shard_map(&self) -> anyhow::Result<()> {
        if self.config_server_addrs.is_empty() {
            return Ok(());
        }

        use crate::dfs::config_service_client::ConfigServiceClient;
        use crate::dfs::FetchShardMapRequest;

        for addr in &self.config_server_addrs {
            if let Ok(channel) = self.connect_endpoint(addr, Role::ConfigServer).await {
                let mut client = ConfigServiceClient::new(channel);
                if let Ok(resp) = client.fetch_shard_map(FetchShardMapRequest {}).await {
                    let resp = resp.into_inner();
                    let peers = resp
                        .shards
                        .into_iter()
                        .map(|(id, p)| (id, p.peers))
                        .collect();
                    let new_map =
                        ShardMap::from_parts(resp.range_starts.into_iter().collect(), peers)
                            .map_err(|e| {
                                anyhow::anyhow!("Invalid ShardMap from {}: {}", addr, e)
                            })?;
                    self.set_shard_map(new_map);
                    tracing::info!(
                        "Successfully refreshed ShardMap from Config server {}",
                        addr
                    );
                    return Ok(());
                }
            }
        }
        bail!("Failed to refresh ShardMap from any Config server")
    }
}

#[cfg(test)]
mod tests {
    use super::{write_block_retrying, Arc, ChunkServerServiceClient, TERM_AHEAD_RETRIES};
    use crate::dfs::chunk_server_service_server::{ChunkServerService, ChunkServerServiceServer};
    use crate::dfs::{
        ReadBlockRequest, ReadBlockResponse, ReplicateBlockRequest, ReplicateBlockResponse,
        WriteBlockRequest, WriteBlockResponse,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// A ChunkServer that refuses the first `refusals` writes as TERM_AHEAD,
    /// as one that has not heard the new leader's term yet.
    struct TermAheadChunkServer {
        refusals: usize,
        writes: Arc<AtomicUsize>,
    }

    #[tonic::async_trait]
    impl ChunkServerService for TermAheadChunkServer {
        async fn write_block(
            &self,
            request: tonic::Request<WriteBlockRequest>,
        ) -> Result<tonic::Response<WriteBlockResponse>, tonic::Status> {
            assert_eq!(request.get_ref().data, b"data");
            if self.writes.fetch_add(1, Ordering::SeqCst) < self.refusals {
                return Err(tonic::Status::unavailable("TERM_AHEAD: test"));
            }
            Ok(tonic::Response::new(WriteBlockResponse {
                success: true,
                error_message: String::new(),
                replicas_written: 1,
                replica_blake3: vec![integrity::hash(b"data").to_vec()],
                downstream: vec![],
            }))
        }

        async fn read_block(
            &self,
            _: tonic::Request<ReadBlockRequest>,
        ) -> Result<tonic::Response<ReadBlockResponse>, tonic::Status> {
            Err(tonic::Status::unimplemented("test"))
        }

        async fn replicate_block(
            &self,
            _: tonic::Request<ReplicateBlockRequest>,
        ) -> Result<tonic::Response<ReplicateBlockResponse>, tonic::Status> {
            Err(tonic::Status::unimplemented("test"))
        }
    }

    async fn write_with_refusals(refusals: usize) -> (Result<(), tonic::Status>, usize) {
        use dfs_common::security::{test_certs::TestPki, Role};
        let pki = TestPki::new();
        let tls = pki.tls(&[Role::ChunkServer]);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let incoming = tls.grpc_incoming(listener).unwrap();
        let writes = Arc::new(AtomicUsize::new(0));
        tokio::spawn(
            tls.grpc_server()
                .add_service(ChunkServerServiceServer::new(TermAheadChunkServer {
                    refusals,
                    writes: writes.clone(),
                }))
                .serve_with_incoming(incoming),
        );
        let channel = pki
            .tls(&[Role::Client])
            .connect(&addr, Role::ChunkServer)
            .await
            .unwrap();
        let mut client = ChunkServerServiceClient::new(channel);
        let result = write_block_retrying(
            &mut client,
            WriteBlockRequest {
                block_id: "b".into(),
                data: b"data".to_vec(),
                master_term: 2,
                ..Default::default()
            },
        )
        .await
        .map(|_| ());
        (result, writes.load(Ordering::SeqCst))
    }

    /// A ChunkServer serving `data` for any block id, with the outboard of
    /// `data` (a replica whose own checks pass, whatever the bytes).
    struct StaticChunkServer {
        data: Vec<u8>,
    }

    #[tonic::async_trait]
    impl ChunkServerService for StaticChunkServer {
        async fn write_block(
            &self,
            _: tonic::Request<WriteBlockRequest>,
        ) -> Result<tonic::Response<WriteBlockResponse>, tonic::Status> {
            Err(tonic::Status::unimplemented("test"))
        }

        async fn read_block(
            &self,
            request: tonic::Request<ReadBlockRequest>,
        ) -> Result<tonic::Response<ReadBlockResponse>, tonic::Status> {
            let req = request.into_inner();
            let total = self.data.len() as u64;
            let length = if req.length == 0 {
                total - req.offset
            } else {
                req.length
            };
            let (start, end) = integrity::widen(total, req.offset, length);
            Ok(tonic::Response::new(ReadBlockResponse {
                data: self.data[start as usize..end as usize].to_vec(),
                data_offset: start,
                total_size: total,
                outboard: integrity::outboard(&self.data).1,
            }))
        }

        async fn replicate_block(
            &self,
            _: tonic::Request<ReplicateBlockRequest>,
        ) -> Result<tonic::Response<ReplicateBlockResponse>, tonic::Status> {
            Err(tonic::Status::unimplemented("test"))
        }
    }

    async fn serve_static(
        pki: &dfs_common::security::test_certs::TestPki,
        data: Vec<u8>,
    ) -> String {
        let tls = pki.tls(&[Role::ChunkServer]);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let incoming = tls.grpc_incoming(listener).unwrap();
        tokio::spawn(
            tls.grpc_server()
                .add_service(ChunkServerServiceServer::new(StaticChunkServer { data }))
                .serve_with_incoming(incoming),
        );
        addr
    }

    /// A replica whose bytes differ from the recorded BLAKE3 is detected on
    /// read, also for a range, and the read fails over to the next replica.
    #[tokio::test]
    async fn a_corrupt_replica_is_detected_on_read_and_failed_over() {
        const G: usize = integrity::GROUP_LEN as usize;
        let pki = dfs_common::security::test_certs::TestPki::new();
        let good: Vec<u8> = (0..3 * G + 7).map(|i| (i % 251) as u8).collect();
        let root = integrity::hash(&good);
        let mut bad = good.clone();
        bad[G + 5] ^= 1;
        let bad_addr = serve_static(&pki, bad).await;
        let good_addr = serve_static(&pki, good.clone()).await;
        let client = Client::new(vec![], vec![], pki.tls(&[Role::Client]));
        let both = [bad_addr.clone(), good_addr];

        for (offset, length) in [(G as u64, 100), (0, 0), (G as u64 + 5, 1)] {
            let end = if length == 0 {
                good.len()
            } else {
                (offset + length) as usize
            };
            assert_eq!(
                client
                    .read_block_range(&both, "b", offset, length, root)
                    .await
                    .unwrap(),
                good[offset as usize..end],
                "range {}+{}",
                offset,
                length
            );
        }
        let err = client
            .read_block_range(std::slice::from_ref(&bad_addr), "b", G as u64 + 1, 10, root)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("from any location"), "{}", err);
        let err = client
            .read_block_from_location(&bad_addr, "b", G as u64 + 1, 10, root)
            .await
            .unwrap_err();
        assert!(err.downcast_ref::<Corrupt>().is_some(), "{}", err);
        // Its outboard holds the corrupt group's chaining value, so even a
        // range of its intact groups does not verify: nothing of it is used.
        assert!(client
            .read_block_range(&[bad_addr], "b", 2 * G as u64, 10, root)
            .await
            .is_err());
    }

    /// An EC read checks each shard against its BLAKE3 and the decoded data
    /// against the block's, also when it decodes around a bad shard: shards
    /// that match their own hashes but encode other data (a faulty encoder)
    /// are refused.
    #[tokio::test]
    async fn an_ec_read_verifies_the_decoded_data() {
        let pki = dfs_common::security::test_certs::TestPki::new();
        let data: Vec<u8> = (0..100_001).map(|i| (i % 253) as u8).collect();
        let shards = dfs_common::erasure::encode(&data, 2, 1).unwrap();
        let mut locations = Vec::new();
        for shard in &shards {
            locations.push(serve_static(&pki, shard.clone()).await);
        }
        let client = Client::new(vec![], vec![], pki.tls(&[Role::Client]));
        let block = crate::dfs::BlockInfo {
            block_id: "00000000-0000-4000-8000-000000000001".into(),
            locations: locations.clone(),
            blake3: integrity::hash(&data).to_vec(),
            shard_blake3: shards.iter().map(|s| integrity::hash(s).to_vec()).collect(),
            ec_data_shards: 2,
            ec_parity_shards: 1,
            original_size: data.len() as u64,
            ..Default::default()
        };
        assert_eq!(client.read_ec_block(&block).await.unwrap(), data);
        // Data shard 0 is bad: decoded from shard 1 and the parity.
        let degraded = crate::dfs::BlockInfo {
            locations: vec![
                locations[1].clone(),
                locations[1].clone(),
                locations[2].clone(),
            ],
            ..block.clone()
        };
        assert_eq!(client.read_ec_block(&degraded).await.unwrap(), data);

        let mut other = data.clone();
        other[0] ^= 1;
        for block in [block, degraded] {
            let substituted = crate::dfs::BlockInfo {
                blake3: integrity::hash(&other).to_vec(),
                ..block
            };
            let err = client.read_ec_block(&substituted).await.unwrap_err();
            assert!(err.downcast_ref::<Corrupt>().is_some(), "{}", err);
        }
    }

    // Right after a failover a ChunkServer may not know the new leader's
    // term yet: the write is retried, not failed.
    #[tokio::test]
    async fn a_pipeline_begins_at_the_first_server_that_can_be_reached() {
        use dfs_common::security::{test_certs::TestPki, Role};
        let pki = TestPki::new();
        let tls = pki.tls(&[Role::ChunkServer]);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let up = listener.local_addr().unwrap().to_string();
        let incoming = tls.grpc_incoming(listener).unwrap();
        tokio::spawn(
            tls.grpc_server()
                .add_service(ChunkServerServiceServer::new(TermAheadChunkServer {
                    refusals: 0,
                    writes: Default::default(),
                }))
                .serve_with_incoming(incoming),
        );
        // A port that was free a moment ago, and a name that does not exist.
        let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let down = free.local_addr().unwrap().to_string();
        drop(free);
        let gone = "stopped.invalid:50052".to_string();
        let client = super::Client::new(vec![], vec![], pki.tls(&[Role::Client]));
        for dead in [vec![], vec![down.clone()], vec![gone.clone(), down.clone()]] {
            let mut servers = dead.clone();
            servers.extend([up.clone(), gone.clone()]);
            let (_, pipeline) = client.connect_pipeline(&servers).await.unwrap();
            assert_eq!(pipeline, &servers[dead.len()..]);
        }
        let dead = [gone, down.clone()];
        let none = client.connect_pipeline(&dead).await;
        let error = format!("{:#}", none.unwrap_err());
        assert!(error.contains(&down), "{error}");
    }

    #[tokio::test]
    async fn a_write_refused_as_term_ahead_is_retried() {
        let (result, writes) = write_with_refusals(2).await;
        assert!(result.is_ok(), "{:?}", result);
        assert_eq!(writes, 3);
    }

    #[tokio::test]
    async fn term_ahead_retries_are_bounded() {
        let (result, writes) = write_with_refusals(usize::MAX).await;
        assert_eq!(result.unwrap_err().code(), tonic::Code::Unavailable);
        assert_eq!(writes, TERM_AHEAD_RETRIES + 1);
    }

    /// A server that two Masters send a request around in a circle (as the
    /// source and target of a split do before the split's commit reaches
    /// the target): the client backs off instead of giving up at once.
    #[tokio::test]
    async fn redirect_loop_backs_off() {
        use dfs_common::security::{test_certs::TestPki, Role};
        let pki = TestPki::new();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        let tls = pki.tls(&[Role::Master]);
        let incoming = tls.bind_grpc(addr).await.unwrap();
        tokio::spawn(
            tls.grpc_server()
                .add_routes(tonic::service::Routes::default())
                .serve_with_incoming(incoming),
        );
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        let master = addr.to_string();
        let client = super::Client::new(vec![master.clone()], vec![], pki.tls(&[Role::Client]));
        let calls = std::sync::atomic::AtomicUsize::new(0);
        let start = std::time::Instant::now();
        let result: anyhow::Result<((), String)> = client
            .execute_rpc_internal(std::slice::from_ref(&master), 3, 100, |_client| {
                let n = calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let master = master.clone();
                async move {
                    Err(if n.is_multiple_of(2) {
                        tonic::Status::out_of_range(format!("REDIRECT:{}", master))
                    } else {
                        tonic::Status::unavailable("RANGE_UNAVAILABLE: moving; retry")
                    })
                }
            })
            .await;
        assert!(result.is_err());
        // Past the 8 free redirects, the 3 tries wait 100 ms and 200 ms.
        assert!(
            start.elapsed() >= std::time::Duration::from_millis(300),
            "gave up after {:?} and {} calls",
            start.elapsed(),
            calls.load(std::sync::atomic::Ordering::SeqCst)
        );
    }

    use super::*;

    #[test]
    fn test_ec_encode_produces_correct_shard_count() {
        let data: Vec<u8> = (0..1024u16).map(|i| (i % 256) as u8).collect();
        let shards = dfs_common::erasure::encode(&data, 4, 2).unwrap();
        assert_eq!(shards.len(), 6);
        // Each shard should be ceil(1024/4) = 256 bytes
        for s in &shards {
            assert_eq!(s.len(), 256);
        }
    }

    #[test]
    fn test_ec_shard_size_calculation() {
        assert_eq!(dfs_common::erasure::shard_len(1000, 4), 250);
        assert_eq!(dfs_common::erasure::shard_len(1001, 4), 251); // ceiling
        assert_eq!(dfs_common::erasure::shard_len(4, 4), 1);
    }

    fn make_client() -> Client {
        Client::new(
            vec!["localhost:50051".to_string()],
            vec![],
            dfs_common::security::test_certs::throwaway(&[Role::Client]),
        )
    }

    #[tokio::test]
    async fn test_read_block_from_location_unreachable_returns_error() {
        let client = make_client();
        let result = client
            .read_block_from_location("localhost:19999", "block-x", 0, 0, [0; 32])
            .await;
        assert!(result.is_err(), "Expected error for unreachable server");
    }

    #[tokio::test]
    async fn test_fetch_single_block_empty_locations_returns_error() {
        let client = make_client();
        let block = crate::dfs::BlockInfo {
            block_id: "b1".to_string(),
            size: 0,
            locations: vec![],
            blake3: vec![1; 32],
            shard_blake3: vec![],
            ec_data_shards: 0,
            ec_parity_shards: 0,
            original_size: 0,
            ..Default::default()
        };
        let result = client.fetch_single_block(&block).await;
        assert!(result.is_err());
        let msg = format!("{}", result.unwrap_err());
        assert!(msg.contains("no locations"), "Got: {}", msg);
    }

    #[test]
    fn test_client_hedge_delay_default_is_none() {
        let client = make_client();
        assert!(client.hedge_delay_ms.is_none());
    }

    #[test]
    fn test_client_with_hedge_delay_sets_field() {
        let client = make_client().with_hedge_delay(50);
        assert_eq!(client.hedge_delay_ms, Some(50));
    }

    #[tokio::test]
    async fn test_fetch_single_block_no_hedge_when_one_location() {
        // With hedge enabled but only 1 location, should still work (no panic)
        let client = make_client().with_hedge_delay(1);
        let block = crate::dfs::BlockInfo {
            block_id: "b1".to_string(),
            size: 0,
            locations: vec!["localhost:19999".to_string()], // unreachable
            blake3: vec![1; 32],
            shard_blake3: vec![],
            ec_data_shards: 0,
            ec_parity_shards: 0,
            original_size: 0,
            ..Default::default()
        };
        // Should fail gracefully (not panic) even with hedge enabled
        let result = client.fetch_single_block(&block).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_fetch_single_block_hedge_disabled_with_two_locations() {
        // Hedge disabled: tries locations sequentially, both unreachable → error
        let client = make_client(); // no hedge
        let block = crate::dfs::BlockInfo {
            block_id: "b2".to_string(),
            size: 0,
            locations: vec!["localhost:19997".to_string(), "localhost:19998".to_string()],
            blake3: vec![1; 32],
            shard_blake3: vec![],
            ec_data_shards: 0,
            ec_parity_shards: 0,
            original_size: 0,
            ..Default::default()
        };
        let result = client.fetch_single_block(&block).await;
        assert!(result.is_err());
    }

    #[test]
    fn test_ec_read_normal_path_no_decode_needed() {
        // All 4 data shards available — just concatenate
        let original = vec![42u8; 5000];
        let shards = dfs_common::erasure::encode(&original, 4, 2).unwrap();

        // Simulate: all data shards present
        let mut combined = Vec::new();
        for s in &shards[..4] {
            combined.extend_from_slice(s);
        }
        combined.truncate(5000);
        assert_eq!(combined, original);
    }

    #[test]
    fn test_ec_read_degraded_with_two_missing_shards() {
        let original = vec![99u8; 3333];
        let shards = dfs_common::erasure::encode(&original, 4, 2).unwrap();

        // Shards 1 and 3 unavailable
        let mut opt: Vec<Option<Vec<u8>>> = shards.iter().map(|s| Some(s.clone())).collect();
        opt[1] = None;
        opt[3] = None;

        let recovered = dfs_common::erasure::decode(&mut opt, 4, 2, original.len()).unwrap();
        assert_eq!(recovered, original);
    }
}

/// A page of files and common prefixes, in order.
#[derive(Debug, Default)]
pub struct ListedPage {
    pub files: Vec<crate::dfs::FileMetadata>,
    pub common_prefixes: Vec<String>,
    /// More entries follow the last one.
    pub truncated: bool,
}

/// The first `max` entries of the union of the shards' pages. Each shard
/// listed its first `max` entries, so every entry of the union's first `max`
/// is among them; an entry two shards list (a common prefix that spans
/// them, or a file during a split) is listed once.
pub fn merge_pages(pages: Vec<crate::dfs::ListPageResponse>, max: usize) -> ListedPage {
    let mut truncated = false;
    let mut entries = std::collections::BTreeMap::new();
    for page in pages {
        truncated |= page.truncated;
        for p in page.common_prefixes {
            entries.entry(p).or_insert(None);
        }
        for f in page.files {
            entries.entry(f.path.clone()).or_insert(Some(f));
        }
    }
    truncated |= entries.len() > max;
    let mut out = ListedPage {
        truncated,
        ..Default::default()
    };
    for (name, entry) in entries.into_iter().take(max) {
        match entry {
            Some(f) => out.files.push(f),
            None => out.common_prefixes.push(name),
        }
    }
    out
}

#[cfg(test)]
mod merge_tests {
    use super::*;
    use crate::dfs::{FileMetadata, ListPageResponse};

    fn page(files: &[&str], prefixes: &[&str], truncated: bool) -> ListPageResponse {
        ListPageResponse {
            files: files
                .iter()
                .map(|p| FileMetadata {
                    path: p.to_string(),
                    ..Default::default()
                })
                .collect(),
            common_prefixes: prefixes.iter().map(|p| p.to_string()).collect(),
            truncated,
        }
    }

    #[test]
    fn merged_page_takes_the_first_entries_of_all_shards_once() {
        // Sorted union: /b/a, /b/d/ (from both shards), /b/m, /b/n.
        let m = merge_pages(
            vec![
                page(&["/b/a", "/b/m"], &["/b/d/"], false),
                page(&["/b/n"], &["/b/d/"], false),
            ],
            3,
        );
        let files: Vec<_> = m.files.iter().map(|f| f.path.as_str()).collect();
        assert_eq!(files, ["/b/a", "/b/m"]);
        assert_eq!(m.common_prefixes, ["/b/d/"]);
        assert!(m.truncated);
        // A shard with more entries makes the page truncated.
        let t = merge_pages(vec![page(&["/b/a"], &[], true), page(&[], &[], false)], 3);
        assert!(t.truncated);
        let all = merge_pages(
            vec![page(&["/b/a"], &[], false), page(&["/b/n"], &[], false)],
            3,
        );
        assert!(!all.truncated);
        assert_eq!(all.files.len(), 2);
    }
}

#[cfg(test)]
mod session_tests {
    use super::*;

    /// Every attempt of a request has its seq and client id; an expired
    /// session moves later requests, not the attempts of earlier ones, to
    /// a new client id. A request answered or given up is acknowledged.
    #[test]
    fn test_requests_keep_their_identity_across_attempts() {
        let session = Session::new();
        let first = session.begin();
        let second = session.begin();
        let a = first.proto().unwrap();
        let _ = first.observed::<()>(Err(tonic::Status::unavailable("LEADER_CHANGED|x")));
        let b = first.proto().unwrap();
        assert_eq!((a.client_id.clone(), a.seq), (b.client_id.clone(), b.seq));

        // The second's only attempt was refused: it moves to the new
        // session and is retried. The first may have been applied (its
        // leader changed): it keeps its id and fails.
        let s1 = second.proto().unwrap();
        assert_eq!(s1.client_id, a.client_id);
        let moved = second.observed::<()>(Err(tonic::Status::failed_precondition(
            "SESSION_EXPIRED: the session of client c expired",
        )));
        assert_eq!(
            moved.unwrap_err().code(),
            tonic::Code::Unavailable,
            "retried"
        );
        assert_ne!(second.proto().unwrap().client_id, a.client_id);
        let failed = first.observed::<()>(Err(tonic::Status::failed_precondition(
            "SESSION_EXPIRED: the session of client c expired",
        )));
        assert_eq!(failed.unwrap_err().code(), tonic::Code::FailedPrecondition);
        assert_eq!(first.proto().unwrap().client_id, a.client_id);
        let third = session.begin();
        let c = third.proto().unwrap();
        assert_ne!(c.client_id, a.client_id, "a new session");
        assert_eq!(c.client_id, second.proto().unwrap().client_id);
        assert_eq!(c.acked_below, a.seq, "the first is still outstanding");
        drop(first);
        drop(second);
        assert_eq!(third.proto().unwrap().acked_below, c.seq);
    }

    /// An attempt dropped unanswered (a timeout, a hedge that lost) may
    /// have been applied: a request refused as expired after one fails.
    /// Refusals before proposing (Not Leader) leave a request movable.
    #[test]
    fn test_an_unanswered_attempt_keeps_a_request_in_its_session() {
        let expired = || {
            Err::<(), _>(tonic::Status::failed_precondition(
                "SESSION_EXPIRED: the session of client c expired",
            ))
        };
        let session = Session::new();
        let refused = session.begin();
        let _ = refused.proto();
        let _ = refused.observed::<()>(Err(tonic::Status::unavailable("Not Leader|x")));
        let _ = refused.proto();
        let moved = refused.observed(expired());
        assert_eq!(moved.unwrap_err().code(), tonic::Code::Unavailable);

        let hedged = session.begin();
        let id = hedged.proto().unwrap().client_id;
        let _ = hedged.proto(); // the first is dropped unanswered
        let failed = hedged.observed(expired());
        assert_eq!(failed.unwrap_err().code(), tonic::Code::FailedPrecondition);
        assert_eq!(hedged.proto().unwrap().client_id, id);
    }
}
