//! Mutual TLS for every internal interface of the cluster.
//!
//! Every process holds a certificate issued by the cluster CA and presents it
//! on every connection it makes inside the cluster; every server requires one.
//! There is no plaintext mode.
//!
//! A certificate names the roles of its holder as DNS names under
//! [`ROLE_DOMAIN`] in its subjectAltName, e.g. `master.dfs.internal` (Consul
//! does the same with `server.<dc>.consul`). The name serves both ways:
//!
//! - a client connecting to a Master verifies that the server's certificate is
//!   valid for `master.dfs.internal`, whatever host name or proxy it dialled;
//! - a server authorizes a request by the roles of the client's certificate:
//!   [`grpc_allowed_roles`] per gRPC method, [`HttpAccess`] per HTTP port.
//!
//! A wildcard name (`*.dfs.internal`) grants no role.

use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::CryptoProvider;
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::server::danger::ClientCertVerifier;
use rustls::server::WebPkiClientVerifier;
use rustls::{DigitallySignedStruct, RootCertStore, SignatureScheme};
use std::fmt;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use tonic::transport::{Channel, Endpoint};

/// The domain under which certificates name their roles.
pub const ROLE_DOMAIN: &str = "dfs.internal";

/// What the holder of a certificate is.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Role {
    Master,
    ConfigServer,
    ChunkServer,
    /// A file system client such as the S3 gateway.
    Client,
    /// An operator (`dfs_cli`): a client that may also change the cluster.
    Admin,
}

impl Role {
    pub const ALL: [Role; 5] = [
        Role::Master,
        Role::ConfigServer,
        Role::ChunkServer,
        Role::Client,
        Role::Admin,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Role::Master => "master",
            Role::ConfigServer => "config",
            Role::ChunkServer => "chunkserver",
            Role::Client => "client",
            Role::Admin => "admin",
        }
    }

    /// The subjectAltName DNS name that grants this role.
    pub fn san(self) -> String {
        format!("{}.{}", self.name(), ROLE_DOMAIN)
    }

    fn server_name(self) -> ServerName<'static> {
        ServerName::try_from(self.san()).expect("role names are valid DNS names")
    }
}

impl fmt::Display for Role {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// The roles a certificate grants. It does not verify the certificate: the
/// TLS handshake has done that.
pub fn cert_roles(cert: &CertificateDer<'_>) -> Vec<Role> {
    let Ok(cert) = webpki::EndEntityCert::try_from(cert) else {
        return Vec::new();
    };
    let valid_for = |name: String| {
        ServerName::try_from(name)
            .map(|name| cert.verify_is_valid_for_subject_name(&name).is_ok())
            .unwrap_or(false)
    };
    // A certificate valid for any name under the domain is a wildcard.
    if valid_for(format!("not-a-role.{}", ROLE_DOMAIN)) {
        return Vec::new();
    }
    Role::ALL
        .into_iter()
        .filter(|role| valid_for(role.san()))
        .collect()
}

/// The roles allowed to call a gRPC method, by its request path
/// (`/dfs.MasterService/GetFileInfo`). None for a method not listed here.
pub fn grpc_allowed_roles(path: &str) -> &'static [Role] {
    use Role::*;
    const USERS: &[Role] = &[Client, Admin];
    let Some((service, method)) = path.strip_prefix('/').and_then(|p| p.split_once('/')) else {
        return &[];
    };
    match (service, method) {
        (
            "dfs.MasterService",
            "GetFileInfo" | "CreateFile" | "AllocateBlock" | "CompleteFile" | "ListFiles"
            | "ListPage" | "ListStagedWrites" | "DeleteFile" | "UpdateAttributes" | "AbortWrite"
            | "ComposeFile" | "Rename" | "GetSafeModeStatus" | "GetClusterInfo" | "ListVersions"
            | "RestoreVersion",
        ) => USERS,
        ("dfs.MasterService", "GetBlockLocations") => &[Client, Admin, ChunkServer],
        // A reader that found a copy failing verification.
        ("dfs.MasterService", "ReportBadBlock") => &[Client, Admin],
        (
            "dfs.MasterService",
            "SetSafeMode" | "MoveBlock" | "AddRaftServer" | "RemoveRaftServer" | "SplitRange"
            | "InitiateShuffle" | "ListNodes" | "DrainNode",
        ) => &[Admin],
        // Cross-shard transactions and range moves, between Masters.
        (
            "dfs.MasterService",
            "PrepareTransaction" | "CommitTransaction" | "AbortTransaction" | "InquireTransaction"
            | "ReceiveRange",
        ) => &[Master],
        ("dfs.MasterService", "RegisterChunkServer" | "Heartbeat") => &[ChunkServer],
        // The write pipeline and EC reconstruction read and write other
        // ChunkServers; replication is between ChunkServers only.
        ("dfs.ChunkServerService", "WriteBlock" | "ReadBlock") => &[Client, Admin, ChunkServer],
        ("dfs.ChunkServerService", "ReplicateBlock") => &[ChunkServer],
        ("dfs.ConfigService", "FetchShardMap") => &[Master, ChunkServer, Client, Admin],
        (
            "dfs.ConfigService",
            "RegisterMaster" | "ShardHeartbeat" | "BeginSplit" | "DecideSplit" | "GetSplit",
        ) => &[Master],
        _ => &[],
    }
}

/// The paths of a cluster CA, a certificate it issued and its key, from
/// flags or the environment. Every binary takes them, and none starts
/// without them.
#[derive(clap::Args, Debug, Clone)]
pub struct TlsArgs {
    /// PEM file of the cluster CA: peers must present a certificate it issued.
    #[arg(long, env = "DFS_CA_CERT")]
    pub ca_cert: PathBuf,
    /// PEM certificate (chain) of this process, issued by the cluster CA.
    #[arg(long, env = "DFS_TLS_CERT")]
    pub tls_cert: PathBuf,
    /// PEM private key of --tls-cert.
    #[arg(long, env = "DFS_TLS_KEY")]
    pub tls_key: PathBuf,
}

impl TlsArgs {
    /// The paths from DFS_CA_CERT, DFS_TLS_CERT and DFS_TLS_KEY.
    pub fn from_env() -> anyhow::Result<Self> {
        let var = |name: &str| {
            std::env::var_os(name).map(PathBuf::from).ok_or_else(|| {
                anyhow::anyhow!("{} is not set: the cluster requires mutual TLS", name)
            })
        };
        Ok(TlsArgs {
            ca_cert: var("DFS_CA_CERT")?,
            tls_cert: var("DFS_TLS_CERT")?,
            tls_key: var("DFS_TLS_KEY")?,
        })
    }
}

/// The cluster CA and this process's certificate and key.
///
/// Loaded from files ([`ClusterTls::load`]), they are read again by
/// [`ClusterTls::reload`] (every minute with [`ClusterTls::spawn_reloader`]),
/// so that a renewed certificate (cert-manager rewrites the Secret's files)
/// or a new CA is used without a restart. Every TLS connection made or
/// accepted after a reload uses the new files; open connections keep theirs.
#[derive(Clone)]
pub struct ClusterTls(Arc<Inner>);

struct Inner {
    /// Where the files are, if they came from files.
    paths: Option<TlsArgs>,
    /// The role this process serves as, checked again on every reload.
    server_role: std::sync::Mutex<Option<Role>>,
    current: std::sync::RwLock<Arc<Material>>,
}

/// One version of the files, parsed and checked.
struct Material {
    ca_pem: Vec<u8>,
    cert_pem: Vec<u8>,
    key_pem: Vec<u8>,
    chain: Vec<CertificateDer<'static>>,
    certified: Arc<rustls::sign::CertifiedKey>,
    roles: Vec<Role>,
    /// Requires a client certificate of the CA (gRPC ports).
    required_clients: Arc<dyn ClientCertVerifier>,
    /// Accepts a connection without a client certificate, but one that is
    /// presented must be the CA's (HTTP ports).
    optional_clients: Arc<dyn ClientCertVerifier>,
    servers: Arc<rustls::client::WebPkiServerVerifier>,
}

impl fmt::Debug for ClusterTls {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClusterTls")
            .field("roles", &self.roles())
            .finish_non_exhaustive()
    }
}

/// Installs ring as the process's rustls provider. Every binary calls it
/// first.
pub fn install_crypto_provider() {
    let _ = rustls::crypto::ring::default_provider().install_default();
}

fn provider() -> Arc<CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

/// How often [`ClusterTls::spawn_reloader`] reads the files again.
pub const RELOAD_PERIOD: Duration = Duration::from_secs(60);

/// How long a TLS handshake may take on a gRPC port.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

impl Material {
    /// Fails unless the certificate is a client certificate issued by the CA
    /// and the key is a private key of it.
    fn parse(ca_pem: Vec<u8>, cert_pem: Vec<u8>, key_pem: Vec<u8>) -> anyhow::Result<Self> {
        let mut roots = RootCertStore::empty();
        for cert in rustls_pemfile::certs(&mut ca_pem.as_slice()) {
            roots.add(cert?)?;
        }
        anyhow::ensure!(!roots.is_empty(), "The CA file holds no certificate");
        let chain =
            rustls_pemfile::certs(&mut cert_pem.as_slice()).collect::<Result<Vec<_>, _>>()?;
        anyhow::ensure!(
            !chain.is_empty(),
            "The certificate file holds no certificate"
        );
        let key = rustls_pemfile::private_key(&mut key_pem.as_slice())?
            .ok_or_else(|| anyhow::anyhow!("The key file holds no private key"))?;
        let roots = Arc::new(roots);

        let required_clients =
            WebPkiClientVerifier::builder_with_provider(roots.clone(), provider()).build()?;
        required_clients
            .verify_client_cert(&chain[0], &chain[1..], UnixTime::now())
            .map_err(|e| {
                anyhow::anyhow!(
                    "The certificate is not a client certificate of the CA: {}",
                    e
                )
            })?;
        let optional_clients =
            WebPkiClientVerifier::builder_with_provider(roots.clone(), provider())
                .allow_unauthenticated()
                .build()?;
        let servers =
            rustls::client::WebPkiServerVerifier::builder_with_provider(roots.clone(), provider())
                .build()?;
        let signing_key = provider()
            .key_provider
            .load_private_key(key)
            .map_err(|e| anyhow::anyhow!("The key file holds no usable private key: {}", e))?;
        let certified = rustls::sign::CertifiedKey::new(chain.clone(), signing_key);
        certified
            .keys_match()
            .map_err(|e| anyhow::anyhow!("The key does not belong to the certificate: {}", e))?;

        let roles = cert_roles(&chain[0]);
        Ok(Material {
            ca_pem,
            cert_pem,
            key_pem,
            chain,
            certified: Arc::new(certified),
            roles,
            required_clients,
            optional_clients,
            servers,
        })
    }

    fn require_server_role(&self, role: Role) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.roles.contains(&role),
            "The certificate does not grant the role {}: it needs the subjectAltName DNS:{}",
            role,
            role.san()
        );
        self.servers
            .verify_server_cert(
                &self.chain[0],
                &self.chain[1..],
                &role.server_name(),
                &[],
                UnixTime::now(),
            )
            .map_err(|e| {
                anyhow::anyhow!(
                    "The certificate is not a server certificate for {}: {}",
                    role,
                    e
                )
            })?;
        Ok(())
    }
}

fn read_files(paths: &TlsArgs) -> anyhow::Result<(Vec<u8>, Vec<u8>, Vec<u8>)> {
    let read = |path: &PathBuf| {
        std::fs::read(path).map_err(|e| anyhow::anyhow!("Cannot read {}: {}", path.display(), e))
    };
    Ok((
        read(&paths.ca_cert)?,
        read(&paths.tls_cert)?,
        read(&paths.tls_key)?,
    ))
}

impl ClusterTls {
    pub fn load(args: &TlsArgs) -> anyhow::Result<Self> {
        let (ca, cert, key) = read_files(args)?;
        Ok(Self::new(
            Some(args.clone()),
            Material::parse(ca, cert, key)?,
        ))
    }

    /// Fails unless the certificate is a client certificate issued by the CA
    /// and the key is its private key.
    pub fn from_pem(ca_pem: Vec<u8>, cert_pem: Vec<u8>, key_pem: Vec<u8>) -> anyhow::Result<Self> {
        Ok(Self::new(None, Material::parse(ca_pem, cert_pem, key_pem)?))
    }

    fn new(paths: Option<TlsArgs>, material: Material) -> Self {
        ClusterTls(Arc::new(Inner {
            paths,
            server_role: std::sync::Mutex::new(None),
            current: std::sync::RwLock::new(Arc::new(material)),
        }))
    }

    fn current(&self) -> Arc<Material> {
        self.0.current.read().expect("TLS material lock").clone()
    }

    /// Reads the files again. Returns whether they changed; new files that
    /// fail the checks of [`ClusterTls::load`] (or no longer grant the
    /// server role) are refused, and the old ones stay in use.
    pub fn reload(&self) -> anyhow::Result<bool> {
        let Some(paths) = &self.0.paths else {
            return Ok(false);
        };
        let (ca, cert, key) = read_files(paths)?;
        {
            let current = self.current();
            if current.ca_pem == ca && current.cert_pem == cert && current.key_pem == key {
                return Ok(false);
            }
        }
        let material = Material::parse(ca, cert, key)?;
        if let Some(role) = *self.0.server_role.lock().expect("server role lock") {
            material.require_server_role(role)?;
        }
        *self.0.current.write().expect("TLS material lock") = Arc::new(material);
        Ok(true)
    }

    /// Calls [`ClusterTls::reload`] every [`RELOAD_PERIOD`].
    pub fn spawn_reloader(&self) -> tokio::task::JoinHandle<()> {
        let tls = self.clone();
        tokio::spawn(async move {
            let mut ticks = tokio::time::interval(RELOAD_PERIOD);
            ticks.tick().await;
            loop {
                ticks.tick().await;
                // Three small files: read them on the runtime thread.
                match tls.reload() {
                    Ok(true) => {
                        tracing::info!("Loaded new TLS files: certificate roles {:?}", tls.roles())
                    }
                    Ok(false) => {}
                    Err(e) => {
                        tracing::error!("Refused new TLS files, keeping the loaded ones: {:#}", e)
                    }
                }
            }
        })
    }

    pub fn roles(&self) -> Vec<Role> {
        self.current().roles.clone()
    }

    /// Fails unless the certificate grants `role` and is a server certificate
    /// for it, so that a server with the wrong certificate does not start.
    /// Reloaded files must pass the same check.
    pub fn require_server_role(&self, role: Role) -> anyhow::Result<()> {
        self.current().require_server_role(role)?;
        *self.0.server_role.lock().expect("server role lock") = Some(role);
        Ok(())
    }

    // ---- rustls configurations, all following reloads ----

    fn server_config(
        &self,
        clients: ClientAuth,
        alpn: &[&[u8]],
    ) -> anyhow::Result<rustls::ServerConfig> {
        let mut config = rustls::ServerConfig::builder_with_provider(provider())
            .with_safe_default_protocol_versions()?
            .with_client_cert_verifier(Arc::new(CurrentClientVerifier {
                tls: self.clone(),
                clients,
            }))
            .with_cert_resolver(Arc::new(CurrentCert(self.clone())));
        // No session resumption: a resumed session skips the certificate
        // checks, so a client would keep its access after the CA changed.
        config.session_storage = Arc::new(rustls::server::NoServerSessionStorage {});
        config.send_tls13_tickets = 0;
        config.alpn_protocols = alpn.iter().map(|p| p.to_vec()).collect();
        Ok(config)
    }

    fn client_config(&self, server: Role, alpn: &[&[u8]]) -> anyhow::Result<rustls::ClientConfig> {
        let mut config = rustls::ClientConfig::builder_with_provider(provider())
            .with_safe_default_protocol_versions()?
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(RoleServerVerifier {
                tls: self.clone(),
                role: server,
            }))
            .with_client_cert_resolver(Arc::new(CurrentCert(self.clone())));
        // Every connection verifies the server against the CA in use.
        config.resumption = rustls::client::Resumption::disabled();
        config.alpn_protocols = alpn.iter().map(|p| p.to_vec()).collect();
        Ok(config)
    }

    // ---- gRPC ----

    /// A gRPC server builder with the per-method role check. Serve it with
    /// `serve_with_incoming(tls.grpc_incoming(..))`, which requires mutual
    /// TLS.
    pub fn grpc_server(
        &self,
    ) -> tonic::transport::Server<tower_layer::Stack<GrpcRoleGuardLayer, tower_layer::Identity>>
    {
        tonic::transport::Server::builder().layer(GrpcRoleGuardLayer)
    }

    /// Mutual-TLS connections accepted on `listener`, for
    /// `serve_with_incoming`: clients must present a certificate of the CA.
    /// Handshakes run concurrently; failed ones are dropped.
    pub fn grpc_incoming(
        &self,
        listener: tokio::net::TcpListener,
    ) -> anyhow::Result<tokio_stream::wrappers::ReceiverStream<std::io::Result<GrpcConnection>>>
    {
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(
            self.server_config(ClientAuth::Required, &[b"h2"])?,
        ));
        let (tx, rx) = tokio::sync::mpsc::channel(64);
        tokio::spawn(async move {
            loop {
                let (tcp, remote_addr) = tokio::select! {
                    _ = tx.closed() => return,
                    accepted = listener.accept() => match accepted {
                        Ok(accepted) => accepted,
                        Err(e) => {
                            tracing::debug!("gRPC accept failed: {}", e);
                            tokio::time::sleep(Duration::from_millis(50)).await;
                            continue;
                        }
                    },
                };
                let _ = tcp.set_nodelay(true);
                let acceptor = acceptor.clone();
                let tx = tx.clone();
                tokio::spawn(async move {
                    match tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(tcp)).await {
                        Ok(Ok(stream)) => {
                            let roles = stream
                                .get_ref()
                                .1
                                .peer_certificates()
                                .and_then(|certs| certs.first())
                                .map(cert_roles)
                                .unwrap_or_default();
                            let peer = GrpcPeer {
                                remote_addr,
                                roles: Arc::from(roles),
                            };
                            let _ = tx.send(Ok(GrpcConnection { stream, peer })).await;
                        }
                        Ok(Err(e)) => {
                            tracing::debug!("gRPC TLS handshake with {} failed: {}", remote_addr, e)
                        }
                        Err(_) => {
                            tracing::debug!("gRPC TLS handshake with {} timed out", remote_addr)
                        }
                    }
                });
            }
        });
        Ok(tokio_stream::wrappers::ReceiverStream::new(rx))
    }

    /// Binds `addr` (see [`ClusterTls::grpc_incoming`]).
    pub async fn bind_grpc(
        &self,
        addr: std::net::SocketAddr,
    ) -> anyhow::Result<tokio_stream::wrappers::ReceiverStream<std::io::Result<GrpcConnection>>>
    {
        self.grpc_incoming(tokio::net::TcpListener::bind(addr).await?)
    }

    /// An endpoint for a gRPC server of the given role at `addr` (`host:port`
    /// or `https://host:port`).
    pub fn grpc_endpoint(&self, addr: &str, server: Role) -> anyhow::Result<GrpcEndpoint> {
        let url = https_url(addr)?;
        // The connector does TLS; tonic must not (it would refuse an https
        // URI without its own TLS configuration).
        let plain = format!("http://{}", &url["https://".len()..]);
        Ok(GrpcEndpoint {
            endpoint: Endpoint::from_shared(plain)?,
            connector: GrpcConnector {
                config: Arc::new(self.client_config(server, &[b"h2"])?),
                server,
            },
        })
    }

    pub async fn connect(&self, addr: &str, server: Role) -> anyhow::Result<Channel> {
        Ok(self.grpc_endpoint(addr, server)?.connect().await?)
    }

    // ---- HTTP ----

    /// An HTTPS client for the HTTP ports of servers of the given role. It
    /// refuses `http://` URLs.
    pub fn http_client(&self, server: Role, timeout: Duration) -> anyhow::Result<reqwest::Client> {
        Ok(reqwest::Client::builder()
            .timeout(timeout)
            .https_only(true)
            .no_proxy()
            .tls_backend_preconfigured(self.client_config(server, &[b"h2", b"http/1.1"])?)
            .build()?)
    }

    /// Serves `app` over HTTPS on `listener`, with `access` deciding who may
    /// call what.
    pub async fn serve_https(
        &self,
        listener: std::net::TcpListener,
        app: axum::Router,
        access: HttpAccess,
    ) -> anyhow::Result<()> {
        // A client certificate is optional in the handshake, so that
        // observability endpoints stay open; `HttpAccess` requires one for
        // everything else. One that is presented must be the CA's.
        let config = axum_server::tls_rustls::RustlsConfig::from_config(Arc::new(
            self.server_config(ClientAuth::Optional, &[b"h2", b"http/1.1"])?,
        ));
        let app = app.layer(axum::middleware::from_fn(move |req, next| {
            http_guard(access, req, next)
        }));
        listener.set_nonblocking(true)?;
        axum_server::from_tcp(listener)
            .acceptor(PeerRolesAcceptor {
                inner: axum_server::tls_rustls::RustlsAcceptor::new(config),
            })
            .serve(app.into_make_service())
            .await?;
        Ok(())
    }

    /// Binds `addr` and serves `app` (see [`ClusterTls::serve_https`]).
    pub async fn bind_https(
        &self,
        addr: std::net::SocketAddr,
        app: axum::Router,
        access: HttpAccess,
    ) -> anyhow::Result<()> {
        let listener = std::net::TcpListener::bind(addr)?;
        self.serve_https(listener, app, access).await
    }
}

#[derive(Clone, Copy, Debug)]
enum ClientAuth {
    Required,
    Optional,
}

/// The loaded certificate, for both ends of a connection.
#[derive(Debug)]
struct CurrentCert(ClusterTls);

impl rustls::server::ResolvesServerCert for CurrentCert {
    fn resolve(
        &self,
        _hello: rustls::server::ClientHello<'_>,
    ) -> Option<Arc<rustls::sign::CertifiedKey>> {
        Some(self.0.current().certified.clone())
    }
}

impl rustls::client::ResolvesClientCert for CurrentCert {
    fn resolve(
        &self,
        _root_hint_subjects: &[&[u8]],
        _sigschemes: &[SignatureScheme],
    ) -> Option<Arc<rustls::sign::CertifiedKey>> {
        Some(self.0.current().certified.clone())
    }

    fn has_certs(&self) -> bool {
        true
    }
}

/// Verifies client certificates against the loaded CA.
#[derive(Debug)]
struct CurrentClientVerifier {
    tls: ClusterTls,
    clients: ClientAuth,
}

impl CurrentClientVerifier {
    fn inner(&self) -> Arc<dyn ClientCertVerifier> {
        let current = self.tls.current();
        match self.clients {
            ClientAuth::Required => current.required_clients.clone(),
            ClientAuth::Optional => current.optional_clients.clone(),
        }
    }
}

impl ClientCertVerifier for CurrentClientVerifier {
    fn offer_client_auth(&self) -> bool {
        true
    }

    fn client_auth_mandatory(&self) -> bool {
        matches!(self.clients, ClientAuth::Required)
    }

    fn root_hint_subjects(&self) -> &[rustls::DistinguishedName] {
        // Optional in TLS; the CA may change, and our clients have one
        // certificate anyway.
        &[]
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        now: UnixTime,
    ) -> Result<rustls::server::danger::ClientCertVerified, rustls::Error> {
        self.inner()
            .verify_client_cert(end_entity, intermediates, now)
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.inner().verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.inner().verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.inner().supported_verify_schemes()
    }
}

/// A gRPC endpoint whose connections use mutual TLS with the loaded files.
#[derive(Clone)]
pub struct GrpcEndpoint {
    endpoint: Endpoint,
    connector: GrpcConnector,
}

impl GrpcEndpoint {
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.endpoint = self.endpoint.connect_timeout(timeout);
        self
    }

    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.endpoint = self.endpoint.timeout(timeout);
        self
    }

    pub async fn connect(self) -> Result<Channel, tonic::transport::Error> {
        self.endpoint.connect_with_connector(self.connector).await
    }

    pub fn connect_lazy(self) -> Channel {
        self.endpoint.connect_with_connector_lazy(self.connector)
    }
}

/// Dials TCP and does the TLS handshake for tonic.
#[derive(Clone)]
struct GrpcConnector {
    config: Arc<rustls::ClientConfig>,
    server: Role,
}

impl tower_service::Service<http::Uri> for GrpcConnector {
    type Response = hyper_util::rt::TokioIo<tokio_rustls::client::TlsStream<tokio::net::TcpStream>>;
    type Error = Box<dyn std::error::Error + Send + Sync>;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, uri: http::Uri) -> Self::Future {
        let connector = tokio_rustls::TlsConnector::from(self.config.clone());
        let server_name = self.server.server_name();
        Box::pin(async move {
            let host = uri
                .host()
                .ok_or("no host in the address")?
                .trim_start_matches('[')
                .trim_end_matches(']')
                .to_string();
            let port = uri.port_u16().ok_or("no port in the address")?;
            let tcp = tokio::net::TcpStream::connect((host.as_str(), port)).await?;
            tcp.set_nodelay(true)?;
            let stream = connector.connect(server_name, tcp).await?;
            Ok(hyper_util::rt::TokioIo::new(stream))
        })
    }
}

/// The client of a gRPC connection, in each request's extensions.
#[derive(Clone, Debug)]
pub struct GrpcPeer {
    pub remote_addr: std::net::SocketAddr,
    /// The roles of the client certificate.
    pub roles: Arc<[Role]>,
}

/// An accepted gRPC connection, after the mutual-TLS handshake.
pub struct GrpcConnection {
    stream: tokio_rustls::server::TlsStream<tokio::net::TcpStream>,
    peer: GrpcPeer,
}

impl tonic::transport::server::Connected for GrpcConnection {
    type ConnectInfo = GrpcPeer;

    fn connect_info(&self) -> GrpcPeer {
        self.peer.clone()
    }
}

impl tokio::io::AsyncRead for GrpcConnection {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl tokio::io::AsyncWrite for GrpcConnection {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

/// `https://` + `addr`, or `addr` if it is already an https URL. Internal
/// addresses have no other scheme.
pub fn https_url(addr: &str) -> anyhow::Result<String> {
    if addr.starts_with("https://") {
        Ok(addr.to_string())
    } else if addr.contains("://") {
        anyhow::bail!(
            "{}: internal connections use mutual TLS; give host:port or https://host:port",
            addr
        )
    } else {
        Ok(format!("https://{}", addr))
    }
}

/// Verifies a server certificate against the role name instead of the host
/// name in the URL, which may be an IP address, a proxy or a pod name.
#[derive(Debug)]
struct RoleServerVerifier {
    tls: ClusterTls,
    role: Role,
}

impl ServerCertVerifier for RoleServerVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        self.tls.current().servers.verify_server_cert(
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
        self.tls
            .current()
            .servers
            .verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.tls
            .current()
            .servers
            .verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.tls.current().servers.supported_verify_schemes()
    }
}

// ---- HTTP authorization ----

/// Who may call what on an HTTP port: GET and HEAD of the `open` paths need
/// no client certificate; every other request needs one granting one of
/// `roles`.
#[derive(Clone, Copy, Debug)]
pub struct HttpAccess {
    pub open: &'static [&'static str],
    pub roles: &'static [Role],
}

impl HttpAccess {
    /// A Master's HTTP port: Raft from Masters, observability for anyone.
    pub const MASTER: HttpAccess = HttpAccess {
        open: &["/health", "/metrics", "/raft/state", "/shards"],
        roles: &[Role::Master],
    };
    /// A Config Server's HTTP port: Raft from Config Servers.
    pub const CONFIG_SERVER: HttpAccess = HttpAccess {
        open: &["/raft/state", "/shards"],
        roles: &[Role::ConfigServer],
    };
    /// A ChunkServer's HTTP port: observability only.
    pub const CHUNK_SERVER: HttpAccess = HttpAccess {
        open: &["/health", "/metrics"],
        roles: &[],
    };
}

/// The roles of the client certificate of an HTTPS connection; None without one.
#[derive(Clone, Debug)]
struct PeerRoles(Option<Arc<[Role]>>);

async fn http_guard(
    access: HttpAccess,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    let open = (req.method() == http::Method::GET || req.method() == http::Method::HEAD)
        && access.open.contains(&req.uri().path());
    if open {
        return next.run(req).await;
    }
    match req
        .extensions()
        .get::<PeerRoles>()
        .and_then(|p| p.0.clone())
    {
        None => (
            http::StatusCode::UNAUTHORIZED,
            "A client certificate of the cluster CA is required",
        )
            .into_response(),
        Some(roles) if roles.iter().any(|r| access.roles.contains(r)) => next.run(req).await,
        Some(_) => (
            http::StatusCode::FORBIDDEN,
            "The client certificate does not grant a role allowed here",
        )
            .into_response(),
    }
}

/// The rustls acceptor, adding the client certificate's roles to every
/// request of the connection.
#[derive(Clone)]
struct PeerRolesAcceptor {
    inner: axum_server::tls_rustls::RustlsAcceptor,
}

impl<I, S> axum_server::accept::Accept<I, S> for PeerRolesAcceptor
where
    I: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    S: Send + 'static,
{
    type Stream = tokio_rustls::server::TlsStream<I>;
    type Service = axum::middleware::AddExtension<S, PeerRoles>;
    type Future =
        Pin<Box<dyn Future<Output = std::io::Result<(Self::Stream, Self::Service)>> + Send>>;

    fn accept(&self, stream: I, service: S) -> Self::Future {
        let inner = self.inner.clone();
        Box::pin(async move {
            let (stream, service) = inner.accept(stream, service).await?;
            let roles = stream
                .get_ref()
                .1
                .peer_certificates()
                .and_then(|certs| certs.first())
                .map(|cert| Arc::from(cert_roles(cert)));
            Ok((
                stream,
                tower_layer::Layer::layer(&axum::Extension(PeerRoles(roles)), service),
            ))
        })
    }
}

// ---- gRPC authorization ----

/// Rejects a gRPC call unless the client certificate grants a role
/// [`grpc_allowed_roles`] allows for the method.
#[derive(Clone, Copy, Debug, Default)]
pub struct GrpcRoleGuardLayer;

impl<S> tower_layer::Layer<S> for GrpcRoleGuardLayer {
    type Service = GrpcRoleGuard<S>;

    fn layer(&self, inner: S) -> Self::Service {
        GrpcRoleGuard { inner }
    }
}

#[derive(Clone, Debug)]
pub struct GrpcRoleGuard<S> {
    inner: S,
}

impl<S, B> tower_service::Service<http::Request<B>> for GrpcRoleGuard<S>
where
    S: tower_service::Service<http::Request<B>, Response = http::Response<tonic::body::BoxBody>>
        + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
    B: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: http::Request<B>) -> Self::Future {
        let roles: Vec<Role> = req
            .extensions()
            .get::<GrpcPeer>()
            .map(|peer| peer.roles.to_vec())
            .unwrap_or_default();
        let allowed = grpc_allowed_roles(req.uri().path());
        if roles.iter().any(|r| allowed.contains(r)) {
            let clone = self.inner.clone();
            let mut inner = std::mem::replace(&mut self.inner, clone);
            Box::pin(inner.call(req))
        } else {
            let status = tonic::Status::permission_denied(format!(
                "{} is not allowed for client roles {:?}",
                req.uri().path(),
                roles
            ));
            Box::pin(std::future::ready(Ok(status.into_http())))
        }
    }
}

/// TLS for the public S3 port: a server certificate only.
pub async fn get_axum_tls_config(
    cert_path: &str,
    key_path: &str,
) -> anyhow::Result<axum_server::tls_rustls::RustlsConfig> {
    axum_server::tls_rustls::RustlsConfig::from_pem_file(cert_path, key_path)
        .await
        .map_err(Into::into)
}

/// A throwaway cluster CA for tests, generated in memory.
#[cfg(any(test, feature = "test-certs"))]
pub mod test_certs {
    use super::{ClusterTls, Role};
    use rcgen::{
        BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, KeyPair,
    };

    pub struct TestPki {
        ca: rcgen::Certificate,
        ca_key: KeyPair,
    }

    impl Default for TestPki {
        fn default() -> Self {
            Self::new()
        }
    }

    impl TestPki {
        pub fn new() -> Self {
            // tonic's TLS needs a process-wide provider, as the binaries install.
            let _ = rustls::crypto::ring::default_provider().install_default();
            let ca_key = KeyPair::generate().expect("key");
            let mut params = CertificateParams::new(Vec::<String>::new()).expect("params");
            params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
            params
                .distinguished_name
                .push(DnType::CommonName, "dfs test CA");
            let ca = params.self_signed(&ca_key).expect("CA");
            TestPki { ca, ca_key }
        }

        pub fn ca_pem(&self) -> String {
            self.ca.pem()
        }

        /// A certificate and key, PEM, for the given subjectAltNames.
        pub fn issue(&self, names: &[String]) -> (String, String) {
            let mut params = CertificateParams::new(names.to_vec()).expect("params");
            params.distinguished_name.push(
                DnType::CommonName,
                names.first().map_or("dfs", |n| n.as_str()),
            );
            params.extended_key_usages = vec![
                ExtendedKeyUsagePurpose::ServerAuth,
                ExtendedKeyUsagePurpose::ClientAuth,
            ];
            let key = KeyPair::generate().expect("key");
            let cert = params
                .signed_by(&key, &self.ca, &self.ca_key)
                .expect("certificate");
            (cert.pem(), key.serialize_pem())
        }

        /// The identity of a process with the given roles.
        pub fn tls(&self, roles: &[Role]) -> ClusterTls {
            let mut names: Vec<String> = roles.iter().map(|r| r.san()).collect();
            names.push("localhost".into());
            let (cert, key) = self.issue(&names);
            ClusterTls::from_pem(
                self.ca_pem().into_bytes(),
                cert.into_bytes(),
                key.into_bytes(),
            )
            .expect("test identity")
        }
    }

    impl TestPki {
        /// Writes the CA and a new certificate with the given roles to
        /// `dir` (ca.crt, tls.crt, tls.key, the layout of a Kubernetes TLS
        /// Secret), replacing what is there, and returns their paths.
        pub fn write_files(&self, dir: &std::path::Path, roles: &[Role]) -> super::TlsArgs {
            let mut names: Vec<String> = roles.iter().map(|r| r.san()).collect();
            names.push("localhost".into());
            let (cert, key) = self.issue(&names);
            let args = super::TlsArgs {
                ca_cert: dir.join("ca.crt"),
                tls_cert: dir.join("tls.crt"),
                tls_key: dir.join("tls.key"),
            };
            std::fs::write(&args.ca_cert, self.ca_pem()).expect("write ca.crt");
            std::fs::write(&args.tls_cert, cert).expect("write tls.crt");
            std::fs::write(&args.tls_key, key).expect("write tls.key");
            args
        }
    }

    /// An identity with the given roles, from a CA of its own: for tests that
    /// need one but make no connection.
    pub fn throwaway(roles: &[Role]) -> ClusterTls {
        TestPki::new().tls(roles)
    }
}

#[cfg(test)]
mod tests;
