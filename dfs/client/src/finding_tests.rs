//! How the client finds Masters and goes from one to another, with Masters that
//! are made up here, over real connections.

use super::*;
use crate::dfs::master_service_server::{MasterService, MasterServiceServer};
use crate::dfs::*;
use dfs_common::security::test_certs::TestPki;
use std::future::Future;
use std::pin::Pin;
use std::sync::Mutex;
use tonic::{Request, Response, Status};

/// A Master that knows a list, and answers a rename as it is told.
#[derive(Clone, Default)]
struct Fake(Arc<Mutex<Inner>>);

#[derive(Default)]
struct Inner {
    list: MasterList,
    /// The next answers; after them each rename succeeds.
    refusals: Vec<Status>,
    renames: usize,
}

/// The calls that these tests do not make.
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
    async fn list_masters(
        &self,
        _: Request<ListMastersRequest>,
    ) -> Result<Response<MasterList>, Status> {
        Ok(Response::new(self.0.lock().unwrap().list.clone()))
    }

    async fn rename(&self, _: Request<RenameRequest>) -> Result<Response<RenameResponse>, Status> {
        let mut inner = self.0.lock().unwrap();
        inner.renames += 1;
        if !inner.refusals.is_empty() {
            return Err(inner.refusals.remove(0));
        }
        Ok(Response::new(RenameResponse {
            success: true,
            ..Default::default()
        }))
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
        report_bad_block(ReportBadBlockRequest) -> ReportBadBlockResponse;
        move_block(MoveBlockRequest) -> MoveBlockResponse;
        list_versions(ListVersionsRequest) -> ListVersionsResponse;
        restore_version(RestoreVersionRequest) -> RestoreVersionResponse;
        list_nodes(ListNodesRequest) -> ListNodesResponse;
        drain_node(DrainNodeRequest) -> DrainNodeResponse;
        forget_node(ForgetNodeRequest) -> ForgetNodeResponse;
        heartbeat(HeartbeatRequest) -> HeartbeatResponse;
    }
}

/// A Master and its address.
async fn master(pki: &TestPki) -> (Fake, String) {
    let fake = Fake::default();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let tls = pki.tls(&[Role::Master]);
    let incoming = tls.grpc_incoming(listener).unwrap();
    let service = MasterServiceServer::new(fake.clone());
    tokio::spawn(
        tls.grpc_server()
            .add_service(service)
            .serve_with_incoming(incoming),
    );
    (fake, address)
}

impl Fake {
    fn knows(&self, number: u64, addresses: &[&str]) {
        let masters = addresses.iter().zip(1..).map(|(address, id)| ListedMaster {
            id,
            address: address.to_string(),
        });
        self.0.lock().unwrap().list = MasterList {
            cluster: 7,
            number,
            masters: masters.collect(),
        };
    }

    fn refuses(&self, with: &[Status]) {
        self.0.lock().unwrap().refusals = with.to_vec();
    }

    fn renames(&self) -> usize {
        self.0.lock().unwrap().renames
    }
}

fn client(pki: &TestPki, seeds: &[&str]) -> Client {
    let seeds = seeds.iter().map(|s| s.to_string()).collect();
    Client::new(seeds, pki.tls(&[Role::Client])).with_retry_config(3, 10)
}

#[tokio::test]
async fn a_request_goes_on_to_a_master_that_the_client_was_not_started_with() {
    let pki = TestPki::new();
    let ((cut_off, seed), (other, at_other)) = (master(&pki).await, master(&pki).await);
    cut_off.knows(3, &[&seed, &at_other]);
    // It finds no leader, as long as it is asked.
    cut_off.refuses(&vec![Status::unavailable("no leader"); 100]);
    let client = client(&pki, &[&seed]);
    client.rename_file("/a", "/b").await.unwrap();
    assert_eq!(other.renames(), 1);
    // It stays with the one that answered.
    let before = cut_off.renames();
    client.rename_file("/a", "/b").await.unwrap();
    assert_eq!((cut_off.renames(), other.renames()), (before, 2));
}

#[tokio::test]
async fn a_refusal_for_now_is_tried_again_and_another_one_is_not() {
    let pki = TestPki::new();
    let (one, seed) = master(&pki).await;
    one.knows(1, &[&seed]);
    let client = client(&pki, &[&seed]);
    one.refuses(&[Status::unavailable("a"), Status::deadline_exceeded("b")]);
    client.rename_file("/a", "/b").await.unwrap();
    assert_eq!(one.renames(), 3);

    one.refuses(&vec![Status::unavailable("a"); 100]);
    let error = client.rename_file("/a", "/b").await.unwrap_err();
    assert!(error.to_string().contains("No Master answers"), "{error}");
    assert_eq!(one.renames(), 6, "as often as it was told to try");

    one.refuses(&[Status::invalid_argument("never")]);
    client.rename_file("/a", "/b").await.unwrap_err();
    assert_eq!(one.renames(), 7);
}
