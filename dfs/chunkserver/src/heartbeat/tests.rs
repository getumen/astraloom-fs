//! Rounds of heartbeats to Masters that are made up here, over real
//! connections.

use super::*;
use crate::dfs::master_service_server::{MasterService, MasterServiceServer};
use crate::dfs::*;
use dfs_common::security::test_certs::TestPki;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use tonic::{Request, Response};

const CLUSTER: u64 = 7;

/// A Master that answers as it is told, and notes who called.
#[derive(Clone, Default)]
struct Fake(Arc<Mutex<Inner>>);

#[derive(Default)]
struct Inner {
    cluster: u64,
    list: MasterList,
    commands: Vec<ChunkServerCommand>,
    refuses: bool,
    heartbeats: Vec<HeartbeatRequest>,
    asked: usize,
}

impl Fake {
    fn inner(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.0.lock().unwrap()
    }

    /// (heartbeats, questions for the list)
    fn calls(&self) -> (usize, usize) {
        let inner = self.inner();
        (inner.heartbeats.len(), inner.asked)
    }
}

/// The calls that a ChunkServer does not make.
macro_rules! unused {
    ($($name:ident($request:ty) -> $answer:ty;)*) => {$(
        fn $name<'life0, 'async_trait>(
            &'life0 self,
            _: Request<$request>,
        ) -> Pin<Box<dyn Future<Output = Result<Response<$answer>, Status>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async { Err(Status::unimplemented("not in this test")) })
        }
    )*};
}

#[tonic::async_trait]
impl MasterService for Fake {
    async fn heartbeat(
        &self,
        request: Request<HeartbeatRequest>,
    ) -> Result<Response<HeartbeatResponse>, Status> {
        let mut inner = self.inner();
        inner.heartbeats.push(request.into_inner());
        if inner.refuses {
            return Err(Status::unavailable("not now"));
        }
        Ok(Response::new(HeartbeatResponse {
            commands: inner.commands.clone(),
            master_term: 1,
            cluster: inner.cluster,
            masters: Some(inner.list.clone()),
        }))
    }

    async fn list_masters(
        &self,
        _: Request<ListMastersRequest>,
    ) -> Result<Response<MasterList>, Status> {
        let mut inner = self.inner();
        inner.asked += 1;
        Ok(Response::new(inner.list.clone()))
    }

    unused! {
        get_file_info(GetFileInfoRequest) -> GetFileInfoResponse;
        create_file(CreateFileRequest) -> CreateFileResponse;
        allocate_block(AllocateBlockRequest) -> AllocateBlockResponse;
        complete_file(CompleteFileRequest) -> CompleteFileResponse;
        list_files(ListFilesRequest) -> ListFilesResponse;
        list_page(ListPageRequest) -> ListPageResponse;
        list_staged_writes(ListStagedWritesRequest) -> ListStagedWritesResponse;
        delete_file(DeleteFileRequest) -> DeleteFileResponse;
        update_attributes(UpdateAttributesRequest) -> UpdateAttributesResponse;
        abort_write(AbortWriteRequest) -> AbortWriteResponse;
        compose_file(ComposeFileRequest) -> ComposeFileResponse;
        rename(RenameRequest) -> RenameResponse;
        report_bad_block(ReportBadBlockRequest) -> ReportBadBlockResponse;
        move_block(MoveBlockRequest) -> MoveBlockResponse;
        list_versions(ListVersionsRequest) -> ListVersionsResponse;
        restore_version(RestoreVersionRequest) -> RestoreVersionResponse;
        list_nodes(ListNodesRequest) -> ListNodesResponse;
        drain_node(DrainNodeRequest) -> DrainNodeResponse;
        forget_node(ForgetNodeRequest) -> ForgetNodeResponse;
    }
}

struct Net {
    pki: TestPki,
    dir: tempfile::TempDir,
}

impl Net {
    fn new() -> Self {
        Net {
            pki: TestPki::new(),
            dir: tempfile::tempdir().unwrap(),
        }
    }

    /// A Master of the cluster, and its address.
    async fn master(&self) -> (Fake, String) {
        let fake = Fake::default();
        fake.inner().cluster = CLUSTER;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let tls = self.pki.tls(&[Role::Master]);
        let incoming = tls.grpc_incoming(listener).unwrap();
        let service = MasterServiceServer::new(fake.clone());
        tokio::spawn(
            tls.grpc_server()
                .add_service(service)
                .serve_with_incoming(incoming),
        );
        (fake, address)
    }

    /// Takes connections and never says anything.
    async fn mute(&self) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            let mut open = Vec::new();
            loop {
                open.push(listener.accept().await);
            }
        });
        address
    }

    fn reader(&self, seeds: &[&String]) -> Heartbeats {
        let seeds = seeds.iter().map(|s| s.to_string()).collect();
        let tls = self.pki.tls(&[Role::ChunkServer]);
        let dir = self.dir.path().to_path_buf();
        Heartbeats::new(MyChunkServer::new(dir, None, seeds, tls), "a".into())
    }
}

fn list(cluster: u64, number: u64, addresses: &[&String]) -> MasterList {
    let masters = addresses.iter().zip(1..).map(|(address, id)| ListedMaster {
        id,
        address: address.to_string(),
    });
    MasterList {
        cluster,
        number,
        masters: masters.collect(),
    }
}

#[tokio::test]
async fn a_master_new_in_the_list_is_told_in_the_same_round() {
    let net = Net::new();
    let ((one, at_one), (two, at_two), (three, at_three)) =
        (net.master().await, net.master().await, net.master().await);
    one.inner().list = list(CLUSTER, 1, &[&at_one, &at_two]);
    two.inner().list = list(CLUSTER, 2, &[&at_one, &at_two, &at_three]);
    three.inner().list = list(CLUSTER, 2, &[&at_one, &at_two, &at_three]);

    // It knows one address. That one knows the second, and only the second
    // knows the third.
    let reader = net.reader(&[&at_one]);
    reader.round().await;
    assert_eq!(one.calls(), (1, 1), "asked first, as it was not listed yet");
    assert_eq!(two.calls(), (1, 0));
    assert_eq!(three.calls(), (1, 0));
    assert_eq!(three.inner().heartbeats[0].cluster, CLUSTER);

    reader.round().await;
    let calls = [one.calls(), two.calls(), three.calls()];
    assert_eq!(calls, [(2, 1), (2, 0), (2, 0)], "one each in a round");
}

#[tokio::test]
async fn a_seed_that_is_not_listed_is_asked_and_gets_no_heartbeat() {
    let net = Net::new();
    let ((one, at_one), (seed, at_seed)) = (net.master().await, net.master().await);
    one.inner().list = list(CLUSTER, 1, &[&at_one]);
    seed.inner().list = list(CLUSTER, 1, &[&at_one]);

    let reader = net.reader(&[&at_one, &at_seed]);
    reader.round().await;
    reader.round().await;
    assert_eq!(seed.calls(), (0, 2));

    // The seed is asked also with a list, or the reader would not learn of a
    // Master that took the place of all that it knows.
    let (new, at_new) = net.master().await;
    seed.inner().list = list(CLUSTER, 2, &[&at_new]);
    new.inner().list = list(CLUSTER, 2, &[&at_new]);
    reader.round().await;
    assert_eq!(new.calls(), (1, 0));
}

#[tokio::test]
async fn a_master_that_does_not_answer_delays_no_other() {
    let net = Net::new();
    let (mute, (well, at_well)) = (net.mute().await, net.master().await);
    well.inner().list = list(CLUSTER, 1, &[&mute, &at_well]);
    let reader = net.reader(&[&mute, &at_well]);

    let round = tokio::spawn(async move { reader.round().await });
    let told = async {
        while well.calls().0 == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    // Far less than the time that the other one is given.
    let in_time = tokio::time::timeout(RPC_TIMEOUT / 2, told).await;
    assert!(
        in_time.is_ok(),
        "it waited for the one that does not answer"
    );
    assert!(
        !round.is_finished(),
        "the other one does not hold up a round"
    );
    round.abort();
}

#[tokio::test]
async fn the_commands_of_another_cluster_are_ignored() {
    let net = Net::new();
    let (one, at_one) = net.master().await;
    one.inner().list = list(CLUSTER, 1, &[&at_one]);
    let reader = net.reader(&[&at_one]);
    reader.round().await;

    let check = |id: &str| ChunkServerCommand {
        r#type: CommandType::Check as i32,
        check_block_ids: vec![id.to_string()],
        ..Default::default()
    };
    let (ours, theirs) = (
        "00000000-0000-4000-8000-000000000001",
        "00000000-0000-4000-8000-000000000002",
    );
    // This server has neither block, and says so to who asks.
    let absent = || async {
        one.inner().heartbeats.clear();
        for _ in 0..200 {
            reader.round().await;
            let heartbeats = std::mem::take(&mut one.inner().heartbeats);
            let mut absent = heartbeats.into_iter().flat_map(|h| h.absent_blocks);
            if let Some(id) = absent.next() {
                return Some(id);
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        None
    };

    {
        // The address belongs to a Master of another cluster now.
        let mut inner = one.inner();
        inner.cluster = CLUSTER + 1;
        inner.list = list(CLUSTER + 1, 9, &[&at_one]);
        inner.commands = vec![check(theirs)];
    }
    reader.round().await;
    {
        let mut inner = one.inner();
        inner.cluster = CLUSTER;
        inner.commands = vec![check(ours)];
    }
    assert_eq!(absent().await.as_deref(), Some(ours));
    assert_eq!(reader.server.masters().cluster(), Some(CLUSTER));
}

#[tokio::test]
async fn a_bad_block_is_reported_until_each_master_has_taken_it() {
    let net = Net::new();
    let ((one, at_one), (two, at_two)) = (net.master().await, net.master().await);
    for master in [&one, &two] {
        master.inner().list = list(CLUSTER, 1, &[&at_one, &at_two]);
    }
    two.inner().refuses = true;
    let reader = net.reader(&[&at_one]);
    reader.server.bad_blocks().found("b");
    for _ in 0..2 {
        reader.round().await;
    }
    two.inner().refuses = false;
    for _ in 0..2 {
        reader.round().await;
    }
    let told = |master: &Fake| -> Vec<usize> {
        let inner = master.inner();
        inner
            .heartbeats
            .iter()
            .map(|h| h.bad_blocks.len())
            .collect()
    };
    assert_eq!(told(&one), [1, 0, 0, 0]);
    assert_eq!(told(&two), [1, 1, 1, 0]);
}
