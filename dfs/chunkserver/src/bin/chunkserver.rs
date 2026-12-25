use axum::{
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
    Router,
};
use clap::Parser;
use dfs_chunkserver::chunkserver::{MyChunkServer, MAX_GRPC_MESSAGE_SIZE};
use dfs_chunkserver::dfs::chunk_server_service_server::ChunkServerServiceServer;
use dfs_chunkserver::heartbeat::Heartbeats;
use dfs_common::security::{ClusterTls, HttpAccess, Role as PeerRole, TlsArgs};
use dfs_common::shutdown::spawn_vital;
use prometheus::{Encoder, Gauge, Registry, TextEncoder};
use std::path::PathBuf;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

// Axum state for sharing the ChunkServer
#[derive(Clone)]
struct AppState {
    chunk_server: MyChunkServer,
}

// Custom error type for Axum
struct InternalError;

impl IntoResponse for InternalError {
    fn into_response(self) -> Response {
        (StatusCode::INTERNAL_SERVER_ERROR, "Internal server error").into_response()
    }
}

#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {
    #[arg(short, long, default_value = "127.0.0.1:50052")]
    addr: String,

    /// Addresses (host:port) of some Masters of the cluster, separated by commas.
    /// The others are found from them. At least one should always be, or become
    /// again, the address of a Master.
    #[arg(long, env = "MASTERS", value_delimiter = ',', required = true)]
    masters: Vec<String>,

    #[arg(short, long, default_value = "/tmp/chunkserver_data")]
    storage_dir: PathBuf,

    /// Cold storage directory (HDD tier). If not set, tiering is disabled.
    #[arg(long)]
    cold_storage_dir: Option<PathBuf>,

    /// Address to advertise to master (defaults to addr if not specified)
    #[arg(long)]
    advertise_addr: Option<String>,

    #[arg(long, default_value = "8082")]
    http_port: u16,

    #[command(flatten)]
    tls: TlsArgs,

    #[command(flatten)]
    shutdown: dfs_common::shutdown::ShutdownArgs,

    /// Rack identifier for rack-aware replica placement.
    /// Defaults to empty string (rack unknown).
    #[arg(long, default_value = "")]
    rack_id: String,

    /// Seconds between the end of one scrub (every block read and checked
    /// against its BLAKE3) and the start of the next. The first starts an
    /// hour after the start, or after this if it is shorter.
    #[arg(long, default_value_t = 7 * 24 * 3600)]
    scrub_interval_secs: u64,

    /// The most the scrubber reads, in MiB per second; 0 is no limit.
    #[arg(long, default_value_t = 10)]
    scrub_mib_per_sec: u64,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "chunkserver=debug,dfs_chunkserver=debug".into()),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();

    let args = Args::parse();
    let tls = ClusterTls::load(&args.tls)?;
    tls.require_server_role(PeerRole::ChunkServer)?;
    let addr = args.addr.parse()?;

    let storage_dir = args.storage_dir.clone(); // Define storage_dir here
    let chunk_server = MyChunkServer::new(
        storage_dir.clone(), // Pass storage_dir
        args.cold_storage_dir.clone(),
        args.masters.clone(),
        tls.clone(),
    )
    .advertised_as(args.advertise_addr.as_ref().unwrap_or(&args.addr));

    // Start HTTP Server for metrics
    let app_state = AppState {
        chunk_server: chunk_server.clone(),
    };

    let app = Router::new()
        .route("/health", get(handle_health))
        .route("/metrics", get(handle_metrics))
        .with_state(app_state);

    let http_addr: std::net::SocketAddr = ([0, 0, 0, 0], args.http_port).into();
    let http_tls = tls.clone();

    spawn_vital("The HTTPS server", async move {
        tracing::info!("HTTPS server listening on {}", http_addr);
        http_tls
            .bind_https(http_addr, app, HttpAccess::CHUNK_SERVER)
            .await
    });

    // Start background scrubber

    let server_for_scrubber = chunk_server.clone();
    let scrub_interval = std::time::Duration::from_secs(args.scrub_interval_secs);
    let scrub_rate = (args.scrub_mib_per_sec > 0).then(|| args.scrub_mib_per_sec * 1024 * 1024);
    spawn_vital("The scrubber", async move {
        MyChunkServer::run_background_scrubber(
            server_for_scrubber,
            scrub_interval.min(std::time::Duration::from_secs(3600)),
            scrub_interval,
            scrub_rate,
        )
        .await;
    });

    spawn_vital(
        "The heartbeats",
        Heartbeats::new(chunk_server.clone(), args.rack_id.clone()).run(),
    );

    tracing::info!("ChunkServer gRPC server listening on {}", addr);

    tls.spawn_reloader();
    let incoming = tls.bind_grpc(addr).await?;
    let drain = args.shutdown.drain();
    dfs_common::shutdown::run_until_shutdown(drain, |stop| {
        tls.grpc_server()
            .add_service(
                ChunkServerServiceServer::new(chunk_server)
                    .max_decoding_message_size(MAX_GRPC_MESSAGE_SIZE),
            )
            .serve_with_incoming_shutdown(incoming, stop)
    })
    .await?;

    Ok(())
}

async fn handle_health() -> impl IntoResponse {
    (StatusCode::OK, "OK")
}

async fn handle_metrics(State(app_state): State<AppState>) -> Result<String, InternalError> {
    let storage_dir = app_state.chunk_server.get_storage_dir();
    let registry = Registry::new();

    let available_space_gauge = Gauge::new(
        "dfs_chunkserver_available_space_bytes",
        "Available space on chunkserver in bytes",
    )
    .unwrap();
    let used_space_gauge = Gauge::new(
        "dfs_chunkserver_used_space_bytes",
        "Used space on chunkserver in bytes",
    )
    .unwrap();
    let chunk_count_gauge = Gauge::new(
        "dfs_chunkserver_total_chunks",
        "Total number of chunks on this chunkserver",
    )
    .unwrap();

    registry
        .register(Box::new(available_space_gauge.clone()))
        .unwrap();
    registry
        .register(Box::new(used_space_gauge.clone()))
        .unwrap();
    registry
        .register(Box::new(chunk_count_gauge.clone()))
        .unwrap();

    // Gather stats
    let available_space = fs2::free_space(&storage_dir).unwrap_or(0);
    let total_space = fs2::total_space(&storage_dir).unwrap_or(0);
    let used_space = total_space.saturating_sub(available_space);
    let chunk_count = std::fs::read_dir(&storage_dir)
        .map(|read_dir| read_dir.count())
        .unwrap_or(0) as u64;

    available_space_gauge.set(available_space as f64);
    used_space_gauge.set(used_space as f64);
    chunk_count_gauge.set(chunk_count as f64);

    let mut buffer = vec![];
    let encoder = TextEncoder::new();
    encoder.encode(&registry.gather(), &mut buffer).unwrap();

    Ok(String::from_utf8(buffer).unwrap())
}
