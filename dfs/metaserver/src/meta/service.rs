//! The Master's gRPC service on the key-value store. Every Master serves every
//! request: it does what is needed in steps, at the leaders of the ranges.

use super::blocks::{select_servers_rack_aware, ChunkServerStatus};
use super::checks::{check_min_replicas, NO_SUCH_CONTAINER, TOO_FEW_REPLICAS};
use super::keeper::Keeper;
use super::placement::Known;
use super::step::{Done, Step, Steps};
use super::*;
use crate::dfs::master_service_server::MasterService;
use crate::dfs::*;

use dfs_common::masters::{fence_id, MasterList as Listed, View as ListView};
use raftstore::multi::node::MultiNode;
use std::collections::BTreeMap;
use tonic::{Request, Response, Status};

type Reply<T> = std::result::Result<Response<T>, Status>;

/// Copies of a block, if there are as many servers.
const COPIES: usize = 3;
/// The term that ChunkServers fence writes with. There is nothing to fence:
/// blocks are written once, and which of them count is decided when the write
/// is published.
const TERM: u64 = 1;

pub struct Service<T> {
    pub steps: Arc<T>,
    pub node: MultiNode,
    pub keeper: Arc<Keeper>,
    pub node_id: usize,
    pub address: String,
    pub masters: Arc<Known>,
    /// See `Placement::dead_ms`.
    pub dead_ms: u64,
    pub min_write_replicas: usize,
    /// Whether each block of a write has to outlive the loss of any one rack.
    pub survive_rack_loss: bool,
}

impl<T> Clone for Service<T> {
    fn clone(&self) -> Self {
        Service {
            steps: self.steps.clone(),
            node: self.node.clone(),
            keeper: self.keeper.clone(),
            node_id: self.node_id,
            address: self.address.clone(),
            masters: self.masters.clone(),
            dead_ms: self.dead_ms,
            min_write_replicas: self.min_write_replicas,
            survive_rack_loss: self.survive_rack_loss,
        }
    }
}

/// Whether at least `readable` of the copies or shards on `servers` are left
/// when any one rack is lost. A server that is not known does not count, and
/// one without a rack is one of its own.
fn outlives_a_rack(
    servers: &[String],
    readable: usize,
    known: &HashMap<String, ChunkServerStatus>,
) -> bool {
    let rack = |server: &String| {
        let status = known.get(server)?;
        let named = !status.rack_id.is_empty();
        Some(if named { &status.rack_id } else { server }.clone())
    };
    let racks: Vec<String> = servers.iter().filter_map(rack).collect();
    let left = |lost: &String| racks.iter().filter(|r| *r != lost).count();
    !racks.is_empty() && racks.iter().all(|lost| left(lost) >= readable)
}

fn unavailable(e: KvError) -> Status {
    Status::unavailable(format!("{e:?}"))
}

fn request_id(session: Option<ClientSession>) -> std::result::Result<RequestId, Status> {
    match session {
        Some(s) if !s.client_id.is_empty() => Ok(RequestId {
            client: s.client_id,
            stamp: s.seq,
        }),
        _ => Err(Status::invalid_argument("session is required")),
    }
}

/// Success, and the error message if there is none.
fn outcome(answer: Answer) -> (bool, String) {
    match answer {
        Ok(_) => (true, String::new()),
        Err(e) => (false, e),
    }
}

impl<T: Steps + 'static> Service<T> {
    fn cluster(&self) -> std::result::Result<u64, Status> {
        let never = || Status::unavailable("This Master has not taken part yet");
        self.masters.cluster().ok_or_else(never)
    }

    async fn step(&self, step: Step) -> std::result::Result<Done, Status> {
        self.steps.run(step).await.map_err(unavailable)
    }

    async fn request(
        &self,
        path: String,
        session: Option<ClientSession>,
        op: Op,
    ) -> std::result::Result<Answer, Status> {
        let id = request_id(session)?;
        let answer = crate::meta::request(&*self.steps, &path, id, op);
        answer.await.map_err(unavailable)
    }

    /// Whether the bucket of a write is there. To be asked after the write was
    /// staged and before it is published (bucket.rs).
    async fn check_container(&self, container: &str) -> std::result::Result<Answer, Status> {
        if !container.is_empty() {
            let marker = container.to_string();
            if self.step(Step::IsOpen { marker }).await? != Done::Yes(true) {
                let e = format!("{NO_SUCH_CONTAINER}: {container} does not exist");
                return Ok(Err(e));
            }
        }
        Ok(Ok(crate::meta::Reply::Done))
    }

    /// Refuses a write with a replicated block whose copies are all in one rack.
    /// (An encoded one has all of its shards where `choose_servers` said.)
    /// If that may only seem so, as this Master has not heard a server that has
    /// a copy, it is no refusal: the client asks again, or another one.
    fn check_racks(
        &self,
        blocks: &[BlockReport],
    ) -> std::result::Result<std::result::Result<(), String>, Status> {
        if !self.survive_rack_loss {
            return Ok(Ok(()));
        }
        let state = self.keeper.state.lock().expect("Mutex poisoned");
        let mut copied = blocks.iter().filter(|b| b.shard_blake3.is_empty());
        match copied.find(|b| !outlives_a_rack(&b.locations, 1, &state.chunk_servers)) {
            None => Ok(Ok(())),
            Some(block) => {
                let known = |l: &String| state.chunk_servers.contains_key(l);
                if let Some(server) = block.locations.iter().find(|l| !known(l)) {
                    return Err(Status::unavailable(format!(
                        "This Master does not hear ChunkServer {server}"
                    )));
                }
                Ok(Err(format!(
                    "{TOO_FEW_REPLICAS}: block {} has copies in one rack only: {:?}",
                    block.block_id, block.locations
                )))
            }
        }
    }

    /// Servers for a new block, by the encoding of its write.
    fn choose_servers(
        &self,
        (data, parity): (i32, i32),
    ) -> std::result::Result<Vec<String>, Status> {
        let state = self.keeper.state.lock().expect("Mutex poisoned");
        let servers = state.chunk_servers.iter();
        let servers: Vec<_> = servers.map(|(a, s)| (a.clone(), s.clone())).collect();
        let encoded = data > 0 && parity > 0;
        let needed = if encoded {
            (data + parity) as usize
        } else {
            self.min_write_replicas
        };
        if servers.len() < needed {
            return Err(Status::unavailable(format!(
                "Need {} chunk servers for a write, only {} available",
                needed,
                servers.len()
            )));
        }
        let wanted = if encoded { needed } else { COPIES };
        let chosen = select_servers_rack_aware(&servers, wanted);
        let readable = if encoded { data as usize } else { 1 };
        if self.survive_rack_loss && !outlives_a_rack(&chosen, readable, &state.chunk_servers) {
            return Err(Status::unavailable(
                "A write needs ChunkServers in more racks than are alive",
            ));
        }
        Ok(chosen)
    }

    /// One page of the files with a prefix; those that go on with the delimiter
    /// are one entry (S3 ListObjects).
    async fn page(&self, req: ListPageRequest) -> std::result::Result<ListPageResponse, KvError> {
        const FILES: usize = 1_000;
        let mut out = ListPageResponse::default();
        let mut count = 0;
        let mut from = req.prefix.as_bytes().to_vec();
        loop {
            let list = Step::List {
                prefix: req.prefix.clone(),
                after: req.start_after.clone(),
                from: from.clone(),
                limit: FILES,
            };
            let (files, end) = list_step(&*self.steps, list).await?;
            let full = files.len() == FILES;
            let mut passed = None;
            for file in files {
                let path = file.path.as_str();
                passed = Some(end_of(&path_key(path)));
                if req.exclude.iter().any(|e| e == path) {
                    continue;
                }
                let rest = &path[req.prefix.len()..];
                let cut = Some(&req.delimiter).filter(|d| !d.is_empty());
                let cut = cut.and_then(|d| rest.find(d.as_str()).map(|i| i + d.len()));
                let common = cut.map(|i| path[..req.prefix.len() + i].to_string());
                if let Some(common) = &common {
                    // The rest of it need not be read.
                    passed = Some(end_of(common.as_bytes()));
                    if req.start_after.starts_with(common.as_str())
                        || out.common_prefixes.last() == Some(common)
                    {
                        continue;
                    }
                }
                if count == req.max_entries {
                    out.truncated = true;
                    return Ok(out);
                }
                count += 1;
                match common {
                    Some(common) => out.common_prefixes.push(common),
                    None => out.files.push(FileMetadata {
                        blocks: vec![],
                        ..file
                    }),
                }
            }
            match (passed, end) {
                (Some(passed), _) if full => from = passed,
                (_, Some(end)) => from = end,
                _ => return Ok(out),
            }
        }
    }

    async fn staged(
        &self,
        req: ListStagedWritesRequest,
    ) -> std::result::Result<Vec<StagedWrite>, KvError> {
        let mut from = req.path_prefix.as_bytes().to_vec();
        let mut writes = Vec::new();
        loop {
            let list = Step::ListStaged {
                prefix: req.path_prefix.clone(),
                writer_prefix: req.writer_id_prefix.clone(),
                from,
            };
            let (found, end) = match self.steps.run(list).await? {
                Done::Files(found, end) => (found, end),
                other => return Err(step::unexpected(other)),
            };
            writes.extend(found.into_iter().map(|write| StagedWrite {
                writer_id: write.writer_id.clone(),
                metadata: Some(write),
            }));
            match end {
                Some(end) => from = end,
                None => return Ok(writes),
            }
        }
    }
}

#[tonic::async_trait]
impl<T: Steps + 'static> MasterService for Service<T> {
    async fn get_file_info(&self, req: Request<GetFileInfoRequest>) -> Reply<GetFileInfoResponse> {
        let path = req.into_inner().path;
        let metadata = get(&*self.steps, &path).await.map_err(unavailable)?;
        if metadata.is_some() {
            let now = now_ms().map_err(|e| Status::internal(e.to_string()))?;
            self.keeper.read(&path, now);
        }
        Ok(Response::new(GetFileInfoResponse {
            found: metadata.is_some(),
            metadata,
        }))
    }

    async fn create_file(&self, req: Request<CreateFileRequest>) -> Reply<CreateFileResponse> {
        let req = req.into_inner();
        if req.writer_id.is_empty() {
            return Err(Status::invalid_argument("writer_id is required"));
        }
        dfs_common::erasure::check_requested(req.ec_data_shards, req.ec_parity_shards)
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        let op = Op::Create {
            writer_id: req.writer_id,
            ec: (req.ec_data_shards, req.ec_parity_shards),
            precondition: req.precondition,
        };
        let answer = self.request(req.path, req.session, op).await?;
        let (success, error_message) = outcome(answer);
        Ok(Response::new(CreateFileResponse {
            success,
            error_message,
        }))
    }

    async fn allocate_block(
        &self,
        req: Request<AllocateBlockRequest>,
    ) -> Reply<AllocateBlockResponse> {
        let req = req.into_inner();
        let (path, writer_id) = (req.path.clone(), req.writer_id.clone());
        let ec = match self.step(Step::Staged { path, writer_id }).await? {
            Done::File(Some(write)) => (write.ec_data_shards, write.ec_parity_shards),
            // The request itself says so, or has an answer already.
            _ => (0, 0),
        };
        let op = Op::Allocate {
            writer_id: req.writer_id,
            block_id: dfs_common::ids::new_block_id(),
            locations: self.choose_servers(ec)?,
        };
        let (block_id, locations) = match self.request(req.path, req.session, op).await? {
            Ok(crate::meta::Reply::Block {
                block_id,
                locations,
            }) => (block_id, locations),
            Ok(other) => return Err(Status::internal(format!("no block: {other:?}"))),
            Err(e) => return Err(Status::not_found(e)),
        };
        Ok(Response::new(AllocateBlockResponse {
            block: Some(BlockInfo {
                block_id,
                locations: locations.clone(),
                ec_data_shards: ec.0,
                ec_parity_shards: ec.1,
                ..Default::default()
            }),
            chunk_server_addresses: locations,
            ec_data_shards: ec.0,
            ec_parity_shards: ec.1,
            master_term: TERM,
            shard_id: fence_id(self.cluster()?),
        }))
    }

    async fn complete_file(
        &self,
        req: Request<CompleteFileRequest>,
    ) -> Reply<CompleteFileResponse> {
        let req = req.into_inner();
        if req.writer_id.is_empty() {
            return Err(Status::invalid_argument("writer_id is required"));
        }
        let copies = match check_min_replicas(&req.blocks, self.min_write_replicas) {
            Ok(()) => self.check_racks(&req.blocks)?,
            few => few,
        };
        let mut answer = match copies {
            Ok(()) => self.check_container(&req.container).await?,
            Err(e) => Err(e),
        };
        if answer.is_ok() {
            let op = if req.stage_only {
                Op::Seal {
                    writer_id: req.writer_id,
                    size: req.size,
                    etag_md5: req.etag_md5,
                    created_at_ms: req.created_at_ms,
                    blocks: req.blocks,
                    attributes: req.attributes,
                    part_of: req.part_of,
                }
            } else {
                Op::Complete {
                    writer_id: req.writer_id,
                    size: req.size,
                    etag_md5: req.etag_md5,
                    created_at_ms: req.created_at_ms,
                    blocks: req.blocks,
                    precondition: req.precondition,
                    attributes: req.attributes,
                }
            };
            answer = self.request(req.path, req.session, op).await?;
        }
        let metadata = version(&answer);
        let (success, error_message) = outcome(answer);
        Ok(Response::new(CompleteFileResponse {
            success,
            error_message,
            metadata,
        }))
    }

    async fn compose_file(&self, req: Request<ComposeFileRequest>) -> Reply<ComposeFileResponse> {
        let mut req = req.into_inner();
        let mut answer = self.check_container(&req.container).await?;
        if answer.is_ok() {
            let (path, session) = (req.path.clone(), req.session.take());
            let op = Op::Compose(Box::new(req));
            answer = self.request(path, session, op).await?;
        }
        let metadata = version(&answer);
        let (success, error_message) = outcome(answer);
        Ok(Response::new(ComposeFileResponse {
            success,
            error_message,
            metadata,
        }))
    }

    async fn abort_write(&self, req: Request<AbortWriteRequest>) -> Reply<AbortWriteResponse> {
        let req = req.into_inner();
        let op = Op::Abort {
            writer_id: req.writer_id,
            prefix: req.prefix,
        };
        let _ = self.request(req.path, req.session, op).await?;
        Ok(Response::new(AbortWriteResponse {}))
    }

    async fn update_attributes(
        &self,
        req: Request<UpdateAttributesRequest>,
    ) -> Reply<UpdateAttributesResponse> {
        let req = req.into_inner();
        let op = Op::SetAttributes {
            prefix: req.prefix,
            attributes: req.attributes,
            if_generation: req.if_generation,
        };
        let answer = self.request(req.path, req.session, op).await?;
        let (success, error_message) = outcome(answer);
        Ok(Response::new(UpdateAttributesResponse {
            success,
            error_message,
        }))
    }

    async fn delete_file(&self, req: Request<DeleteFileRequest>) -> Reply<DeleteFileResponse> {
        let req = req.into_inner();
        let answer = if req.empty_prefix.is_empty() {
            self.request(req.path, req.session, Op::Delete).await?
        } else {
            let id = request_id(req.session)?;
            let (prefix, with) = (&req.empty_prefix, &req.also_delete);
            let deleted = bucket::delete(&*self.steps, &req.path, prefix, with, id);
            deleted.await.map_err(unavailable)?
        };
        let (success, error_message) = outcome(answer);
        Ok(Response::new(DeleteFileResponse {
            success,
            error_message,
        }))
    }

    async fn rename(&self, req: Request<RenameRequest>) -> Reply<RenameResponse> {
        let req = req.into_inner();
        let id = request_id(req.session)?;
        let renamed = rename::rename(&*self.steps, &req.source_path, &req.dest_path, &id);
        let (success, error_message) = outcome(renamed.await.map_err(unavailable)?);
        Ok(Response::new(RenameResponse {
            success,
            error_message,
        }))
    }

    async fn list_files(&self, req: Request<ListFilesRequest>) -> Reply<ListFilesResponse> {
        let prefix = req.into_inner().path;
        let files = list(&*self.steps, &prefix, "", usize::MAX);
        let files = files.await.map_err(unavailable)?;
        Ok(Response::new(ListFilesResponse {
            files: files.into_iter().map(|f| f.path).collect(),
        }))
    }

    async fn list_page(&self, req: Request<ListPageRequest>) -> Reply<ListPageResponse> {
        let page = self.page(req.into_inner()).await.map_err(unavailable)?;
        Ok(Response::new(page))
    }

    async fn list_staged_writes(
        &self,
        req: Request<ListStagedWritesRequest>,
    ) -> Reply<ListStagedWritesResponse> {
        let writes = self.staged(req.into_inner()).await.map_err(unavailable)?;
        Ok(Response::new(ListStagedWritesResponse { writes }))
    }

    async fn heartbeat(&self, req: Request<HeartbeatRequest>) -> Reply<HeartbeatResponse> {
        let req = req.into_inner();
        let cluster = self.cluster()?;
        if req.cluster != cluster {
            return Err(Status::failed_precondition(format!(
                "ChunkServer {} is of cluster {:016x}, and this Master of {cluster:016x}",
                req.chunk_server_address, req.cluster
            )));
        }
        let heartbeat = self.keeper.heartbeat(&*self.steps, req);
        Ok(Response::new(HeartbeatResponse {
            commands: heartbeat.await,
            master_term: TERM,
            cluster,
            masters: self.masters.copy().map(list_message),
        }))
    }

    async fn list_masters(&self, _: Request<ListMastersRequest>) -> Reply<MasterList> {
        let list = self.masters.copy().map(list_message);
        let list = list.ok_or_else(|| Status::unavailable("There is no list of Masters yet"))?;
        Ok(Response::new(list))
    }

    async fn report_bad_block(
        &self,
        req: Request<ReportBadBlockRequest>,
    ) -> Reply<ReportBadBlockResponse> {
        // Clients tell every Master; the one that leads the file's range finds
        // the block in its next round.
        let req = req.into_inner();
        let mut state = self.keeper.state.lock().expect("Mutex poisoned");
        state.suspect_copy(&req.block_id, &req.location);
        Ok(Response::new(ReportBadBlockResponse {}))
    }

    async fn move_block(&self, req: Request<MoveBlockRequest>) -> Reply<MoveBlockResponse> {
        let req = req.into_inner();
        let file = get(&*self.steps, &req.path).await.map_err(unavailable)?;
        let mut state = self.keeper.state.lock().expect("Mutex poisoned");
        state.files = file.map(|f| (f.path.clone(), f)).into_iter().collect();
        let moved = state.schedule_move(&req.path, &req.block_id, &req.source, &req.target);
        state.files = BTreeMap::new();
        Ok(Response::new(MoveBlockResponse {
            success: moved.is_ok(),
            error_message: moved.err().unwrap_or_default(),
        }))
    }

    async fn list_versions(
        &self,
        req: Request<ListVersionsRequest>,
    ) -> Reply<ListVersionsResponse> {
        let path = req.into_inner().path;
        let Done::Versions(old) = self.step(Step::Versions { path }).await? else {
            return Err(Status::internal("no versions"));
        };
        let version = |old: Old| OldVersion {
            metadata: Some(old.version),
            since_ms: old.since_ms,
        };
        Ok(Response::new(ListVersionsResponse {
            versions: old.into_iter().map(version).collect(),
        }))
    }

    async fn restore_version(
        &self,
        req: Request<RestoreVersionRequest>,
    ) -> Reply<RestoreVersionResponse> {
        let req = req.into_inner();
        let op = Op::Restore {
            generation: req.generation,
        };
        let answer = self.request(req.path, req.session, op).await?;
        let metadata = version(&answer);
        let (success, error_message) = outcome(answer);
        Ok(Response::new(RestoreVersionResponse {
            success,
            error_message,
            metadata,
        }))
    }

    async fn list_nodes(&self, _: Request<ListNodesRequest>) -> Reply<ListNodesResponse> {
        let Done::Nodes(Some(nodes)) = self.step(Step::Nodes).await? else {
            return Err(Status::unavailable("No Master has written itself in yet"));
        };
        let node = |n: placement::Node| MasterNode {
            id: n.id as u64,
            url: n.url,
            rack: n.rack,
            last_seen_ms: n.at_ms,
            draining: n.draining,
            replicas: n.replicas as u64,
            leads: n.leads as u64,
            address: n.address,
            listed: n.listed,
        };
        Ok(Response::new(ListNodesResponse {
            nodes: nodes.nodes.into_iter().map(node).collect(),
        }))
    }

    async fn drain_node(&self, req: Request<DrainNodeRequest>) -> Reply<DrainNodeResponse> {
        let req = req.into_inner();
        let (node, draining) = (req.id as usize, req.draining);
        let done = self.step(Step::Drain { node, draining }).await?;
        Ok(Response::new(DrainNodeResponse {
            success: done == Done::Yes(true),
        }))
    }

    async fn forget_node(&self, req: Request<ForgetNodeRequest>) -> Reply<ForgetNodeResponse> {
        let forget = Step::ForgetNode {
            node: req.into_inner().id as usize,
            dead_ms: self.dead_ms,
        };
        let done = self.step(forget).await?;
        Ok(Response::new(ForgetNodeResponse {
            success: done == Done::Yes(true),
        }))
    }
}

fn list_message(list: ListView<Listed>) -> MasterList {
    let master = |(id, address)| ListedMaster { id, address };
    MasterList {
        cluster: list.cluster,
        number: list.number,
        masters: list.list.into_iter().map(master).collect(),
    }
}

fn version(answer: &Answer) -> Option<FileMetadata> {
    match answer {
        Ok(crate::meta::Reply::Version(version)) => Some((**version).clone()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn copies_have_to_outlive_a_rack() {
        let server = |(address, rack): (&str, &str)| {
            let status = ChunkServerStatus {
                last_heartbeat: 0,
                used_space: 0,
                available_space: 1,
                chunk_count: 0,
                rack_id: rack.to_string(),
            };
            (address.to_string(), status)
        };
        let known = [("a1", "a"), ("a2", "a"), ("b1", "b"), ("x", ""), ("y", "")];
        let known: HashMap<_, _> = known.into_iter().map(server).collect();
        let ok = |servers: &[&str], readable| {
            let servers: Vec<String> = servers.iter().map(|s| s.to_string()).collect();
            outlives_a_rack(&servers, readable, &known)
        };
        assert!(ok(&["a1", "b1"], 1));
        assert!(ok(&["a1", "a2", "b1"], 1));
        assert!(!ok(&["a1", "a2"], 1), "both on one machine");
        assert!(!ok(&["a1"], 1) && !ok(&[], 1));
        assert!(!ok(&["a1", "gone"], 1), "it is not known where that is");
        assert!(ok(&["x", "y"], 1), "without racks each is one");
        // Two data shards and one for parity.
        assert!(!ok(&["a1", "a2", "b1"], 2));
        assert!(ok(&["a1", "b1", "x"], 2));
    }
}
