//! A ChunkServer's gRPC port, served as the binary serves it
//! (`ClusterTls::grpc_server`), admits only clients with a certificate of the
//! cluster CA, and only for the methods their role may call.

use dfs_chunkserver::chunkserver::MyChunkServer;
use dfs_chunkserver::dfs::chunk_server_service_client::ChunkServerServiceClient;
use dfs_chunkserver::dfs::chunk_server_service_server::ChunkServerServiceServer;
use dfs_chunkserver::dfs::{ReadBlockRequest, ReplicateBlockRequest};
use dfs_common::security::test_certs::TestPki;
use dfs_common::security::{ClusterTls, Role};
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint, Identity};
use tonic::Code;

struct Server {
    addr: std::net::SocketAddr,
    _dir: tempfile::TempDir,
}

async fn chunk_server(pki: &TestPki) -> Server {
    serve(pki.tls(&[Role::ChunkServer])).await
}

async fn serve(tls: ClusterTls) -> Server {
    let dir = tempfile::tempdir().unwrap();
    let service = MyChunkServer::new(dir.path().to_path_buf(), None, vec![], tls.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let incoming = tls.grpc_incoming(listener).unwrap();
    tokio::spawn(
        tls.grpc_server()
            .add_service(ChunkServerServiceServer::new(service))
            .serve_with_incoming(incoming),
    );
    Server { addr, _dir: dir }
}

/// ReadBlock of a block that does not exist: NotFound once admitted.
async fn read(
    connect: impl std::future::Future<Output = Result<Channel, tonic::transport::Error>>,
) -> Result<(), tonic::Status> {
    let channel = connect
        .await
        .map_err(|e| tonic::Status::unavailable(format!("connect: {:?}", e)))?;
    ChunkServerServiceClient::new(channel)
        .read_block(ReadBlockRequest {
            block_id: "00000000-0000-4000-8000-0000000000ff".into(),
            offset: 0,
            length: 0,
        })
        .await
        .map(|_| ())
}

/// A client endpoint that trusts the cluster CA and presents `identity`.
fn endpoint(pki: &TestPki, server: &Server, identity: Option<(String, String)>) -> Endpoint {
    let mut tls = ClientTlsConfig::new()
        .ca_certificate(Certificate::from_pem(pki.ca_pem()))
        .domain_name(Role::ChunkServer.san());
    if let Some((cert, key)) = identity {
        tls = tls.identity(Identity::from_pem(cert, key));
    }
    Endpoint::from_shared(format!("https://{}", server.addr))
        .unwrap()
        .tls_config(tls)
        .unwrap()
}

/// Rejected by the TLS handshake, not by the service.
fn assert_rejected_by_tls(result: Result<(), tonic::Status>) {
    let status = result.expect_err("the call must fail");
    assert!(
        matches!(status.code(), Code::Unavailable | Code::Unknown),
        "expected a transport failure, got {:?}",
        status
    );
}

#[tokio::test]
async fn grpc_rejects_a_client_without_a_certificate() {
    let pki = TestPki::new();
    let server = chunk_server(&pki).await;
    assert_rejected_by_tls(read(endpoint(&pki, &server, None).connect()).await);
}

#[tokio::test]
async fn grpc_rejects_a_certificate_of_another_ca() {
    let pki = TestPki::new();
    let server = chunk_server(&pki).await;
    let forged = TestPki::new().issue(&[Role::Client.san(), Role::ChunkServer.san()]);
    assert_rejected_by_tls(read(endpoint(&pki, &server, Some(forged)).connect()).await);
}

#[tokio::test]
async fn grpc_accepts_a_certificate_of_the_cluster_ca() {
    let pki = TestPki::new();
    let server = chunk_server(&pki).await;
    let client = pki.issue(&[Role::Client.san()]);
    let status = read(endpoint(&pki, &server, Some(client)).connect())
        .await
        .expect_err("the block does not exist");
    assert_eq!(status.code(), Code::NotFound, "{:?}", status);

    // The way the cluster's own clients connect.
    let tls = pki.tls(&[Role::Client]);
    let endpoint = tls
        .grpc_endpoint(&server.addr.to_string(), Role::ChunkServer)
        .unwrap();
    let status = read(endpoint.connect())
        .await
        .expect_err("the block does not exist");
    assert_eq!(status.code(), Code::NotFound, "{:?}", status);
}

#[tokio::test]
async fn grpc_checks_the_role_of_the_caller() {
    let pki = TestPki::new();
    let server = chunk_server(&pki).await;
    let replicate = |role: Role| {
        let tls = pki.tls(&[role]);
        let addr = server.addr.to_string();
        async move {
            let channel = tls.connect(&addr, Role::ChunkServer).await.unwrap();
            ChunkServerServiceClient::new(channel)
                .replicate_block(ReplicateBlockRequest {
                    block_id: "00000000-0000-4000-8000-000000000001".into(),
                    data: b"data".to_vec(),
                    next_servers: vec![],
                    expected_blake3: vec![],
                    master_term: 0,
                    shard_id: "shard-1".into(),
                    restore: false,
                    copy_name: 0,
                })
                .await
                .map(|_| ())
        }
    };
    for role in [Role::Client, Role::Admin, Role::Master] {
        let status = replicate(role).await.unwrap_err();
        assert_eq!(
            status.code(),
            Code::PermissionDenied,
            "{}: {:?}",
            role,
            status
        );
    }
    // A ChunkServer is admitted (and fenced: term 0 is stale).
    if let Err(status) = replicate(Role::ChunkServer).await {
        assert_ne!(status.code(), Code::PermissionDenied, "{:?}", status);
    }
}

#[tokio::test]
async fn clients_verify_the_role_of_the_server() {
    let pki = TestPki::new();
    let server = chunk_server(&pki).await;
    // A client expecting a Master does not take a ChunkServer for one.
    let tls = pki.tls(&[Role::Admin]);
    let endpoint = tls
        .grpc_endpoint(&server.addr.to_string(), Role::Master)
        .unwrap();
    assert_rejected_by_tls(read(endpoint.connect()).await);
}

// A renewed certificate or a new CA is used without a restart, on both ends,
// including by an endpoint created before the reload.
#[tokio::test]
async fn grpc_ends_follow_reloaded_files() {
    let old = TestPki::new();
    let new = TestPki::new();
    let server_dir = tempfile::tempdir().unwrap();
    let client_dir = tempfile::tempdir().unwrap();
    let server_tls =
        ClusterTls::load(&old.write_files(server_dir.path(), &[Role::ChunkServer])).unwrap();
    server_tls.require_server_role(Role::ChunkServer).unwrap();
    let client_tls =
        ClusterTls::load(&old.write_files(client_dir.path(), &[Role::Client])).unwrap();
    let server = serve(server_tls.clone()).await;
    let addr = server.addr.to_string();
    let endpoint = client_tls.grpc_endpoint(&addr, Role::ChunkServer).unwrap();
    let status = read(endpoint.clone().connect()).await.unwrap_err();
    assert_eq!(status.code(), Code::NotFound, "{:?}", status);

    new.write_files(server_dir.path(), &[Role::ChunkServer]);
    assert!(server_tls.reload().unwrap());
    assert_rejected_by_tls(read(endpoint.clone().connect()).await);

    new.write_files(client_dir.path(), &[Role::Client]);
    assert!(client_tls.reload().unwrap());
    let status = read(endpoint.connect()).await.unwrap_err();
    assert_eq!(status.code(), Code::NotFound, "{:?}", status);
}
