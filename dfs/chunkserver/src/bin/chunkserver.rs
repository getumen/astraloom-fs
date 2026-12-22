use axum::{
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
    Router,
};
use clap::Parser;
use dfs_chunkserver::chunkserver::{EcRecord, Issuer, MyChunkServer, MAX_GRPC_MESSAGE_SIZE};
use dfs_chunkserver::dfs::chunk_server_service_server::ChunkServerServiceServer;
use dfs_chunkserver::dfs::master_service_client::MasterServiceClient;
use dfs_chunkserver::dfs::HeartbeatRequest;
use dfs_common::security::{ClusterTls, HttpAccess, Role as PeerRole, TlsArgs};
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

    #[arg(short, long, value_delimiter = ',')]
    config_servers: Vec<String>,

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

/// Limit for each Config Server / Master call made by the heartbeat loop.
const HEARTBEAT_RPC_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(3);
const HEARTBEAT_INTERVAL: std::time::Duration = std::time::Duration::from_secs(5);
const MIN_HEARTBEAT_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _ = rustls::crypto::ring::default_provider().install_default();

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
        args.config_servers.clone(), // Use config_servers as it's defined in Args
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

    tokio::spawn(async move {
        tracing::info!("HTTPS server listening on {}", http_addr);
        http_tls
            .bind_https(http_addr, app, HttpAccess::CHUNK_SERVER)
            .await
            .unwrap();
    });

    // Start background scrubber

    let server_for_scrubber = chunk_server.clone();
    let scrub_interval = std::time::Duration::from_secs(args.scrub_interval_secs);
    let scrub_rate = (args.scrub_mib_per_sec > 0).then(|| args.scrub_mib_per_sec * 1024 * 1024);
    tokio::spawn(async move {
        MyChunkServer::run_background_scrubber(
            server_for_scrubber,
            scrub_interval.min(std::time::Duration::from_secs(3600)),
            scrub_interval,
            scrub_rate,
        )
        .await;
    });

    // Registration and Heartbeat Loop
    let my_addr = args.advertise_addr.unwrap_or_else(|| args.addr.clone());
    let storage_dir_heartbeat = args.storage_dir.clone();
    let tls_heartbeat = tls.clone();
    let chunk_server_heartbeat = chunk_server.clone();
    // The Masters check what this server holds when they see a new one.
    let incarnation = uuid::Uuid::new_v4().to_string();

    tokio::spawn(async move {
        // 1. Initial Discovery
        // Check if shard map is already loaded
        let needs_fetch = {
            let shard_map = chunk_server_heartbeat.shard_map.lock().unwrap();
            shard_map.get_all_masters().is_empty()
        };

        if needs_fetch {
            loop {
                if chunk_server_heartbeat.refresh_shard_map().await.is_ok() {
                    tracing::info!("✓ Initial shard map fetched");
                    break;
                }
                tracing::warn!("✗ Failed to fetch initial shard map. Retrying...");
                tokio::time::sleep(tokio::time::Duration::from_secs(2)).await;
            }
        } else {
            tracing::info!("✓ Shard map already loaded from config file");
        }

        // 2. Main Loop: Refresh ShardMap & Heartbeat to all Masters
        let term_wanted = chunk_server_heartbeat.term_wanted();
        loop {
            let round_start = tokio::time::Instant::now();
            // Periodically refresh shard map. Bounded: an unreachable Config
            // Server must not stop the heartbeats that keep us registered.
            let _ = tokio::time::timeout(
                HEARTBEAT_RPC_TIMEOUT,
                chunk_server_heartbeat.refresh_shard_map(),
            )
            .await;

            // Gather stats
            let available_space = fs2::free_space(&storage_dir_heartbeat).unwrap_or(0);
            let total_space = fs2::total_space(&storage_dir_heartbeat).unwrap_or(0);
            let used_space = total_space.saturating_sub(available_space);

            // Count chunks
            let chunk_count = std::fs::read_dir(&storage_dir_heartbeat)
                .map(|read_dir| read_dir.count())
                .unwrap_or(0) as u64;

            // Identify all master leaders from ShardMap
            let masters = {
                let shard_map = chunk_server_heartbeat.shard_map.lock().unwrap();
                shard_map.get_all_masters()
            };

            // Drain any bad blocks detected by the scrubber
            let bad_blocks = {
                let mut pending = chunk_server_heartbeat
                    .pending_bad_blocks
                    .lock()
                    .expect("Mutex poisoned");
                std::mem::take(&mut *pending)
            };

            for master_addr in masters {
                let master_url = master_addr.clone();

                // Bounded per Master, so one unreachable Master does not delay
                // the heartbeats to the others.
                let endpoint = match tls_heartbeat.grpc_endpoint(&master_url, PeerRole::Master) {
                    Ok(e) => e
                        .connect_timeout(HEARTBEAT_RPC_TIMEOUT)
                        .timeout(HEARTBEAT_RPC_TIMEOUT),
                    Err(e) => {
                        tracing::error!("Invalid master URL {}: {}", master_url, e);
                        continue;
                    }
                };

                match endpoint.connect().await {
                    Ok(channel) => {
                        let mut client = MasterServiceClient::with_interceptor(
                            channel,
                            dfs_common::telemetry::tracing_interceptor
                                as fn(
                                    tonic::Request<()>,
                                )
                                    -> Result<tonic::Request<()>, tonic::Status>,
                        );
                        let request = tonic::Request::new(HeartbeatRequest {
                            chunk_server_address: my_addr.clone(),
                            used_space,
                            available_space,
                            chunk_count,
                            bad_blocks: bad_blocks.clone(),
                            rack_id: args.rack_id.clone(),
                            new_replicas: chunk_server_heartbeat.take_replica_reports(&master_url),
                            deleted_blocks: chunk_server_heartbeat.take_deleted_blocks(&master_url),
                            encoded_blocks: chunk_server_heartbeat.take_encode_reports(&master_url),
                            incarnation: incarnation.clone(),
                            absent_blocks: chunk_server_heartbeat.take_absent_blocks(&master_url),
                            verified_blocks: chunk_server_heartbeat
                                .take_verified_blocks(&master_url),
                            verified_encodes: chunk_server_heartbeat
                                .take_verify_reports(&master_url),
                        });

                        match client.heartbeat(request).await {
                            Ok(response) => {
                                tracing::debug!("Heartbeat successful to {}", master_url);
                                let resp = response.into_inner();
                                // Only a leader answers with success; a
                                // follower's term must not raise the fence.
                                if !resp.success {
                                    continue;
                                }
                                let shard_id = resp.shard_id.clone();
                                if shard_id.is_empty() {
                                    tracing::warn!(
                                        "Ignoring heartbeat response from {} with empty shard_id",
                                        master_url
                                    );
                                    continue;
                                }

                                // Update known_term for this shard from master's heartbeat response (epoch fencing)
                                chunk_server_heartbeat
                                    .observe_master_term(&shard_id, resp.master_term)
                                    .await;

                                use dfs_chunkserver::dfs::chunk_server_command::CommandType;
                                use dfs_chunkserver::dfs::ReplicaReport;
                                for command in resp.commands {
                                    match CommandType::try_from(command.r#type) {
                                        Ok(CommandType::Replicate) => {
                                            let chunk_server_clone = chunk_server_heartbeat.clone();
                                            let block_id = command.block_id.clone();
                                            let target =
                                                command.target_chunk_server_address.clone();
                                            let replaces = command.replaces_location.clone();
                                            let command_id = command.command_id.clone();
                                            let expected = command.blake3.clone();
                                            let copy_name = command.copy_name.unwrap_or(0);
                                            let master = master_url.clone();
                                            let shard = shard_id.clone();
                                            // The term of the Master that sent this response.
                                            let term = resp.master_term;

                                            tokio::spawn(async move {
                                                match chunk_server_clone
                                                    .initiate_replication(
                                                        Issuer {
                                                            shard_id: &shard,
                                                            term,
                                                        },
                                                        &block_id,
                                                        &target,
                                                        &expected,
                                                        copy_name,
                                                    )
                                                    .await
                                                {
                                                    // Tell the Master, so it records the copy.
                                                    Ok(()) => chunk_server_clone
                                                        .queue_replica_report(
                                                            &master,
                                                            ReplicaReport {
                                                                block_id,
                                                                location: target,
                                                                replaces_location: replaces,
                                                                command_id,
                                                                copy_name,
                                                            },
                                                        ),
                                                    Err(e) => tracing::warn!(
                                                        "Replication of block {} to {} failed: {}",
                                                        block_id,
                                                        target,
                                                        e
                                                    ),
                                                }
                                            });
                                        }
                                        Ok(CommandType::Delete) => {
                                            let chunk_server_clone = chunk_server_heartbeat.clone();
                                            let block_id = command.block_id.clone();
                                            let name = command.copy_name;
                                            let master = master_url.clone();
                                            let shard = shard_id.clone();
                                            // The term of the Master that sent this response.
                                            let term = resp.master_term;
                                            tokio::spawn(async move {
                                                match chunk_server_clone
                                                    .delete_copy(&shard, term, &block_id, name)
                                                    .await
                                                {
                                                    Ok(false) => {}
                                                    // Confirm, so the Master may place a copy here again.
                                                    Ok(true) => {
                                                        tracing::info!(
                                                            "Deleted block {} on Master's command",
                                                            block_id
                                                        );
                                                        chunk_server_clone
                                                            .queue_deleted_block(&master, block_id);
                                                    }
                                                    Err(e) => tracing::warn!(
                                                        "Failed to delete block {}: {}",
                                                        block_id,
                                                        e
                                                    ),
                                                }
                                            });
                                        }
                                        Ok(CommandType::ReconstructEcShard) => {
                                            let chunk_server_clone = chunk_server_heartbeat.clone();
                                            let block_id = command.block_id.clone();
                                            let copy_name = command.copy_name.unwrap_or(0);
                                            let shard_index = command.shard_index as usize;
                                            let data_shards = command.ec_data_shards as usize;
                                            let parity_shards = command.ec_parity_shards as usize;
                                            let sources = command.ec_shard_sources.clone();
                                            let record = EcRecord {
                                                blake3: command.blake3.clone(),
                                                shard_blake3: command.ec_shard_blake3.clone(),
                                                original_size: command.original_block_size,
                                            };
                                            let location =
                                                command.target_chunk_server_address.clone();
                                            let replaces = command.replaces_location.clone();
                                            let command_id = command.command_id.clone();
                                            let master = master_url.clone();

                                            tokio::spawn(async move {
                                                match chunk_server_clone
                                                    .reconstruct_ec_shard(
                                                        block_id.clone(),
                                                        shard_index,
                                                        data_shards,
                                                        parity_shards,
                                                        sources,
                                                        record,
                                                        copy_name,
                                                    )
                                                    .await
                                                {
                                                    Ok(()) => chunk_server_clone
                                                        .queue_replica_report(
                                                            &master,
                                                            ReplicaReport {
                                                                block_id,
                                                                location,
                                                                replaces_location: replaces,
                                                                command_id,
                                                                copy_name,
                                                            },
                                                        ),
                                                    Err(e) => {
                                                        tracing::error!(
                                                        "EC reconstruct failed for block {} shard {}: {}",
                                                        block_id,
                                                        shard_index,
                                                        e
                                                    );
                                                    }
                                                }
                                            });
                                        }
                                        Ok(CommandType::EncodeEc) => {
                                            let chunk_server_clone = chunk_server_heartbeat.clone();
                                            let master = master_url.clone();
                                            let shard = shard_id.clone();
                                            // The term of the Master that sent this response.
                                            let term = resp.master_term;
                                            tokio::spawn(async move {
                                                let c = command;
                                                match chunk_server_clone
                                                    .encode_to_ec(
                                                        Issuer {
                                                            shard_id: &shard,
                                                            term,
                                                        },
                                                        &c.block_id,
                                                        &c.ec_block_id,
                                                        c.ec_data_shards as usize,
                                                        c.ec_parity_shards as usize,
                                                        &c.ec_shard_targets,
                                                        &c.blake3,
                                                    )
                                                    .await
                                                {
                                                    Ok(shard_blake3) => chunk_server_clone
                                                        .queue_encode_report(
                                                            &master,
                                                            dfs_chunkserver::dfs::EcEncodeReport {
                                                                command_id: c.command_id,
                                                                block_id: c.block_id,
                                                                ec_block_id: c.ec_block_id,
                                                                shard_blake3,
                                                            },
                                                        ),
                                                    Err(e) => tracing::warn!(
                                                        "EC encode of block {} failed: {}",
                                                        c.block_id,
                                                        e
                                                    ),
                                                }
                                            });
                                        }
                                        Ok(CommandType::VerifyEc) => {
                                            let chunk_server_clone = chunk_server_heartbeat.clone();
                                            let master = master_url.clone();
                                            tokio::spawn(async move {
                                                let c = command;
                                                let record = EcRecord {
                                                    blake3: c.blake3,
                                                    shard_blake3: c.ec_shard_blake3,
                                                    original_size: c.original_block_size,
                                                };
                                                match chunk_server_clone
                                                    .verify_ec_encode(
                                                        &c.block_id,
                                                        c.ec_data_shards as usize,
                                                        c.ec_parity_shards as usize,
                                                        &c.ec_shard_sources,
                                                        &record,
                                                    )
                                                    .await
                                                {
                                                    Ok(verified) => chunk_server_clone
                                                        .queue_verify_report(
                                                            &master,
                                                            dfs_chunkserver::dfs::EcVerifyReport {
                                                                command_id: c.command_id,
                                                                ec_block_id: c.block_id,
                                                                verified,
                                                            },
                                                        ),
                                                    Err(e) => tracing::warn!(
                                                        "VERIFY_EC of block {} not done: {}",
                                                        c.block_id,
                                                        e
                                                    ),
                                                }
                                            });
                                        }
                                        Ok(CommandType::MoveToCold) => {
                                            let server_clone = chunk_server_heartbeat.clone();
                                            let block_id = command.block_id.clone();
                                            tokio::spawn(async move {
                                                match server_clone
                                                    .move_block_to_cold(&block_id)
                                                    .await
                                                {
                                                    Ok(()) => tracing::info!(
                                                        "Moved block {} to cold tier",
                                                        block_id
                                                    ),
                                                    Err(e) => tracing::warn!(
                                                        "Failed to move block {} to cold: {}",
                                                        block_id,
                                                        e
                                                    ),
                                                }
                                            });
                                        }
                                        Ok(CommandType::Verify) => {
                                            let server_clone = chunk_server_heartbeat.clone();
                                            let block_id = command.block_id.clone();
                                            let expected = command.blake3.clone();
                                            let master = master_url.clone();
                                            tokio::spawn(async move {
                                                match server_clone
                                                    .verify_copy(&block_id, &expected)
                                                    .await
                                                {
                                                    Ok(true) => server_clone
                                                        .queue_verified_block(&master, block_id),
                                                    Ok(false) => {} // reported as bad
                                                    Err(e) => tracing::warn!(
                                                        "VERIFY of block {} failed: {}",
                                                        block_id,
                                                        e
                                                    ),
                                                }
                                            });
                                        }
                                        Ok(CommandType::Check) => {
                                            let server_clone = chunk_server_heartbeat.clone();
                                            let master = master_url.clone();
                                            tokio::task::spawn_blocking(move || {
                                                server_clone
                                                    .check_held(&master, &command.check_block_ids)
                                            });
                                        }
                                        Ok(CommandType::Unknown) | Err(_) => {
                                            // No-op for unhandled command types
                                        }
                                    }
                                }
                            }
                            Err(e) => {
                                tracing::warn!("Heartbeat failed to {}: {}", master_url, e);
                                // Master might not be leader or is down
                            }
                        }
                    }
                    Err(e) => {
                        tracing::warn!("Failed to connect to master {}: {}", master_url, e);
                    }
                }
            }

            // The next round in 5 seconds, or at once when a write waits for
            // a term no Master has reported yet (a new leader's): only a
            // heartbeat response raises the term. At most one round a second,
            // however many writes wait.
            tokio::select! {
                _ = tokio::time::sleep(HEARTBEAT_INTERVAL) => {}
                _ = term_wanted.notified() => {
                    tokio::time::sleep_until(round_start + MIN_HEARTBEAT_INTERVAL).await;
                }
            }
        }
    });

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
