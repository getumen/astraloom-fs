use super::test_certs::TestPki;
use super::*;
use axum::routing::{get, post};
use std::net::SocketAddr;

fn ders(pem: &str) -> Vec<CertificateDer<'static>> {
    rustls_pemfile::certs(&mut pem.as_bytes())
        .collect::<Result<_, _>>()
        .unwrap()
}

/// Verifies a server against `role`, with a CA of the test's choosing.
#[derive(Debug)]
struct FixedRoleVerifier {
    inner: Arc<rustls::client::WebPkiServerVerifier>,
    role: Role,
}

impl ServerCertVerifier for FixedRoleVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        self.inner.verify_server_cert(
            end_entity,
            intermediates,
            &self.role.server_name(),
            ocsp_response,
            now,
        )
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.inner.supported_verify_schemes()
    }
}

/// A client trusting `trusted_ca` for servers of `server`, presenting
/// `identity` (certificate and key PEM) if given.
fn http_client(
    trusted_ca: &str,
    identity: Option<(String, String)>,
    server: Role,
) -> reqwest::Client {
    let mut roots = RootCertStore::empty();
    for cert in ders(trusted_ca) {
        roots.add(cert).unwrap();
    }
    let verifier = FixedRoleVerifier {
        inner: rustls::client::WebPkiServerVerifier::builder_with_provider(
            Arc::new(roots),
            provider(),
        )
        .build()
        .unwrap(),
        role: server,
    };
    let builder = rustls::ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .unwrap()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(verifier));
    let config = match identity {
        None => builder.with_no_client_auth(),
        Some((cert, key)) => {
            let key = rustls_pemfile::private_key(&mut key.as_bytes())
                .unwrap()
                .unwrap();
            builder.with_client_auth_cert(ders(&cert), key).unwrap()
        }
    };
    reqwest::Client::builder()
        .no_proxy()
        .tls_backend_preconfigured(config)
        .build()
        .unwrap()
}

/// A server with the routes of a Master's HTTP port, its TLS and its access.
fn master_http_server(tls: &ClusterTls) -> SocketAddr {
    let app = axum::Router::new()
        .route("/health", get(|| async { "OK" }))
        .route("/raft/state", get(|| async { "{}" }))
        .route("/raft/append", post(|| async { "appended" }))
        .route("/raft/vote", post(|| async { "voted" }));
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let tls = tls.clone();
    tokio::spawn(async move {
        tls.serve_https(listener, app, HttpAccess::MASTER)
            .await
            .unwrap()
    });
    addr
}

async fn post_append(client: &reqwest::Client, addr: SocketAddr) -> Result<u16, String> {
    client
        .post(format!("https://{}/raft/append", addr))
        .body("{}")
        .send()
        .await
        .map(|r| r.status().as_u16())
        .map_err(|e| format!("{:?}", e))
}

#[tokio::test]
async fn raft_http_rejects_a_client_without_a_certificate() {
    let pki = TestPki::new();
    let addr = master_http_server(&pki.tls(&[Role::Master]));
    let client = http_client(&pki.ca_pem(), None, Role::Master);
    assert_eq!(post_append(&client, addr).await, Ok(401));
    // Observability stays open.
    let health = client
        .get(format!("https://{}/health", addr))
        .send()
        .await
        .unwrap();
    assert_eq!(health.status().as_u16(), 200);
    // A path not listed as open is closed for GET too.
    let vote = client
        .get(format!("https://{}/raft/vote", addr))
        .send()
        .await
        .unwrap();
    assert_eq!(vote.status().as_u16(), 401);
}

#[tokio::test]
async fn raft_http_rejects_a_certificate_of_another_ca() {
    let pki = TestPki::new();
    let addr = master_http_server(&pki.tls(&[Role::Master]));
    let other = TestPki::new();
    let forged = other.issue(&[Role::Master.san()]);
    let client = http_client(&pki.ca_pem(), Some(forged), Role::Master);
    let result = post_append(&client, addr).await;
    assert!(result.is_err(), "the handshake must fail, got {:?}", result);
}

#[tokio::test]
async fn raft_http_accepts_a_master_certificate_of_the_cluster_ca() {
    let pki = TestPki::new();
    let addr = master_http_server(&pki.tls(&[Role::Master]));
    let master = pki.tls(&[Role::Master]);
    let client = master
        .http_client(Role::Master, Duration::from_secs(5))
        .unwrap();
    assert_eq!(post_append(&client, addr).await, Ok(200));
}

#[tokio::test]
async fn raft_http_rejects_other_roles_of_the_cluster_ca() {
    let pki = TestPki::new();
    let addr = master_http_server(&pki.tls(&[Role::Master]));
    for role in [Role::ChunkServer, Role::Client, Role::Admin] {
        let client = pki
            .tls(&[role])
            .http_client(Role::Master, Duration::from_secs(5))
            .unwrap();
        assert_eq!(post_append(&client, addr).await, Ok(403), "{}", role);
    }
}

#[tokio::test]
async fn http_client_refuses_plaintext_and_servers_of_another_role() {
    let pki = TestPki::new();
    let addr = master_http_server(&pki.tls(&[Role::Master]));
    let master = pki.tls(&[Role::Master]);
    let client = master
        .http_client(Role::Master, Duration::from_secs(5))
        .unwrap();
    // It does not send a Raft RPC in the clear, even to a plaintext server.
    let plain = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let plain_addr = plain.local_addr().unwrap();
    let app = axum::Router::new().route("/raft/append", post(|| async { "appended" }));
    tokio::spawn(async move { axum::serve(plain, app).await.unwrap() });
    assert!(client
        .post(format!("http://{}/raft/append", plain_addr))
        .send()
        .await
        .is_err());
    // A client of another role does not take a Master for its peer.
    let client = master
        .http_client(Role::ChunkServer, Duration::from_secs(5))
        .unwrap();
    assert!(post_append(&client, addr).await.is_err());
}

#[test]
fn a_wildcard_certificate_grants_no_role() {
    let pki = TestPki::new();
    let (cert, _) = pki.issue(&[format!("*.{}", ROLE_DOMAIN)]);
    assert_eq!(cert_roles(&ders(&cert)[0]), vec![]);
    let (cert, _) = pki.issue(&[Role::Master.san(), Role::Admin.san(), "localhost".into()]);
    assert_eq!(cert_roles(&ders(&cert)[0]), vec![Role::Master, Role::Admin]);
}

#[test]
fn identities_are_checked_when_loaded() {
    let pki = TestPki::new();
    let other = TestPki::new();
    let (cert, key) = other.issue(&[Role::Master.san()]);
    assert!(ClusterTls::from_pem(pki.ca_pem().into(), cert.into(), key.into()).is_err());

    let client = pki.tls(&[Role::Client]);
    assert!(client.require_server_role(Role::Master).is_err());
    assert!(pki
        .tls(&[Role::Master])
        .require_server_role(Role::Master)
        .is_ok());
}

#[test]
fn internal_addresses_use_https() {
    assert_eq!(https_url("m1:50051").unwrap(), "https://m1:50051");
    assert_eq!(https_url("https://m1:50051").unwrap(), "https://m1:50051");
    assert!(https_url("http://m1:50051").is_err());
}

/// Every RPC of the protocol names the roles that may call it, so that a new
/// one is not denied to everyone (or, by an oversight, allowed to everyone).
#[test]
fn every_rpc_has_allowed_roles() {
    let proto = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../proto/dfs.proto"
    ))
    .unwrap();
    let mut service = None;
    let mut count = 0;
    for line in proto.lines().map(str::trim) {
        if let Some(rest) = line.strip_prefix("service ") {
            service = rest.split_whitespace().next();
        } else if let Some(rest) = line.strip_prefix("rpc ") {
            let method = rest.split([' ', '(']).next().unwrap();
            let path = format!("/dfs.{}/{}", service.unwrap(), method);
            assert!(!grpc_allowed_roles(&path).is_empty(), "{}", path);
            count += 1;
        }
    }
    assert!(count > 20, "parsed {} RPCs", count);
    assert!(grpc_allowed_roles("/dfs.MasterService/NoSuchMethod").is_empty());
}

// cert-manager renews certificates in place, and a cluster may move to a new
// CA: the files are read again without a restart. Here the server and then
// the client move to a new CA.
#[tokio::test]
async fn http_ends_follow_reloaded_files() {
    let old = TestPki::new();
    let new = TestPki::new();
    let server_dir = tempfile::tempdir().unwrap();
    let client_dir = tempfile::tempdir().unwrap();
    let server_files = old.write_files(server_dir.path(), &[Role::Master]);
    let client_files = old.write_files(client_dir.path(), &[Role::Master]);
    let server = ClusterTls::load(&server_files).unwrap();
    server.require_server_role(Role::Master).unwrap();
    let client = ClusterTls::load(&client_files).unwrap();
    let addr = master_http_server(&server);
    let raft_client = client
        .http_client(Role::Master, Duration::from_secs(5))
        .unwrap();
    assert_eq!(post_append(&raft_client, addr).await, Ok(200));
    assert!(!server.reload().unwrap(), "nothing changed yet");

    // The server moves to the new CA: the old client is refused.
    new.write_files(server_dir.path(), &[Role::Master]);
    assert!(server.reload().unwrap());
    let fresh = client
        .http_client(Role::Master, Duration::from_secs(5))
        .unwrap();
    assert!(post_append(&fresh, addr).await.is_err());

    // The client follows.
    new.write_files(client_dir.path(), &[Role::Master]);
    assert!(client.reload().unwrap());
    let raft_client = client
        .http_client(Role::Master, Duration::from_secs(5))
        .unwrap();
    assert_eq!(post_append(&raft_client, addr).await, Ok(200));
}

// The Raft HTTP client is built once, at start.
#[tokio::test]
async fn a_client_built_before_a_reload_uses_the_new_files() {
    let old = TestPki::new();
    let new = TestPki::new();
    let dir = tempfile::tempdir().unwrap();
    let addr = master_http_server(&new.tls(&[Role::Master]));
    let client = ClusterTls::load(&old.write_files(dir.path(), &[Role::Master])).unwrap();
    let raft_client = client
        .http_client(Role::Master, Duration::from_secs(5))
        .unwrap();
    assert!(post_append(&raft_client, addr).await.is_err());
    new.write_files(dir.path(), &[Role::Master]);
    assert!(client.reload().unwrap());
    assert_eq!(post_append(&raft_client, addr).await, Ok(200));
}

#[test]
fn a_reload_keeps_the_files_in_use_when_the_new_ones_are_refused() {
    let pki = TestPki::new();
    let dir = tempfile::tempdir().unwrap();
    let tls = ClusterTls::load(&pki.write_files(dir.path(), &[Role::Master])).unwrap();
    tls.require_server_role(Role::Master).unwrap();
    // A certificate without the server's role.
    pki.write_files(dir.path(), &[Role::Client]);
    assert!(tls.reload().is_err());
    assert_eq!(tls.roles(), vec![Role::Master]);
    // A key that does not match the certificate.
    pki.write_files(dir.path(), &[Role::Master]);
    std::fs::write(
        dir.path().join("tls.key"),
        TestPki::new().issue(&[Role::Master.san()]).1,
    )
    .unwrap();
    assert!(tls.reload().is_err());
    assert_eq!(tls.roles(), vec![Role::Master]);
}

/// Without it a connection whose other end is gone stays until the process
/// ends.
#[tokio::test]
async fn a_grpc_connection_that_does_not_answer_is_closed() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let pki = TestPki::new();
    let tls = pki.tls(&[Role::Master, Role::Client]);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let incoming = tls.grpc_incoming(listener).unwrap();
    let (interval, timeout) = (Duration::from_millis(200), Duration::from_millis(200));
    tokio::spawn(
        grpc_server_with_keepalive(interval, timeout)
            .add_routes(tonic::service::Routes::default())
            .serve_with_incoming(incoming),
    );
    let config = tls.client_config(Role::Master, &[b"h2"]).unwrap();
    let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
    let mut stream = tokio_rustls::TlsConnector::from(Arc::new(config))
        .connect(Role::Master.server_name(), tcp)
        .await
        .unwrap();
    // The start of HTTP/2 with empty settings, and then nothing.
    let hello = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\0\0\0\x04\0\0\0\0\0";
    stream.write_all(hello).await.unwrap();
    let mut answer = Vec::new();
    let closed = tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut answer));
    // How it ends does not matter.
    let _ = closed.await.expect("the connection is still open");
}
