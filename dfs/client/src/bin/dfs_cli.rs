use clap::{Parser, Subcommand};
use dfs_client::dfs::master_service_client::MasterServiceClient;
use dfs_client::dfs::*;
use dfs_client::Client;
use dfs_common::security::{ClusterTls, Role, TlsArgs};
use std::path::PathBuf;
use std::sync::Arc;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

#[derive(Parser)]
#[command(
    author,
    version,
    about,
    long_about = "Rust Hadoop DFS CLI\n\nAutomatically discovers the Leader Master node and retries operations on failure."
)]
struct Cli {
    #[arg(short, long, default_value = "127.0.0.1:50051")]
    master: String,

    #[arg(long, value_delimiter = ',')]
    config_servers: Vec<String>,

    #[arg(long, default_value_t = 5)]
    max_retries: usize,

    #[arg(long, default_value_t = 500)]
    initial_backoff_ms: u64,

    #[arg(
        long,
        help = "Map internal hostnames to local addresses (e.g. master1:50051=localhost:50051)"
    )]
    host_alias: Vec<String>,

    /// PEM file of the cluster CA. Every command but presign and
    /// check-history needs it, --tls-cert and --tls-key.
    #[arg(long, env = "DFS_CA_CERT")]
    ca_cert: Option<PathBuf>,

    /// PEM certificate issued by the cluster CA (role admin, or client for
    /// file operations only).
    #[arg(long, env = "DFS_TLS_CERT")]
    tls_cert: Option<PathBuf>,

    /// PEM private key of --tls-cert.
    #[arg(long, env = "DFS_TLS_KEY")]
    tls_key: Option<PathBuf>,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    Ls,
    Put {
        source: PathBuf,
        dest: String,
        /// Erasure coding data shards (e.g. --ec-data 2 --ec-parity 2 for RS(2,2))
        #[arg(long, default_value_t = 0)]
        ec_data: i32,
        /// Erasure coding parity shards
        #[arg(long, default_value_t = 0)]
        ec_parity: i32,
        /// Largest block the file is split into, in bytes (default 64 MiB)
        #[arg(long)]
        block_size: Option<usize>,
    },
    Get {
        source: String,
        dest: PathBuf,
    },
    /// Inspect file metadata (including block locations)
    Inspect {
        path: String,
    },
    /// Delete a file (fails with "File not found" if it does not exist)
    Delete {
        path: String,
    },
    /// Rename a file (supports cross-shard rename)
    Rename {
        /// Source file path
        source: String,
        /// Destination file path
        dest: String,
    },
    /// Get or set Safe Mode status
    SafeMode {
        #[command(subcommand)]
        action: SafeModeAction,
    },
    /// Raft cluster management
    Cluster {
        #[command(subcommand)]
        action: ClusterAction,
    },
    /// Trigger background data shuffling for a prefix
    Shuffle {
        prefix: String,
    },
    /// Move the key range [split_key, end of its range) to a standby shard
    Split {
        split_key: String,
    },
    /// Move one replica of a block of a file to another ChunkServer
    MoveBlock {
        /// File that holds the block
        path: String,
        /// Block id (see `inspect`)
        block_id: String,
        /// ChunkServer that holds the replica
        source: String,
        /// Live ChunkServer that does not hold the block
        target: String,
    },
    /// List the versions of a file that were replaced or deleted and are kept
    Versions {
        path: String,
    },
    /// Make an old version of a file the current one again
    Restore {
        path: String,
        /// See `versions`
        generation: u64,
    },
    /// List the Masters and how many ranges each has
    Nodes,
    /// Move all ranges off a Master, so that it can be taken away
    Drain {
        id: u64,
        /// Let it have ranges again
        #[arg(long)]
        undo: bool,
    },
    /// Run performance benchmarks
    Benchmark {
        #[command(subcommand)]
        action: BenchmarkAction,
    },
    /// Check a JSONL history file for linearizability violations
    CheckHistory {
        /// Path to JSONL history file
        #[arg(default_value = "")]
        path: String,
        /// Run built-in self-tests instead
        #[arg(long)]
        self_test: bool,
    },
    /// Run concurrent workload and record operation history
    Workload {
        #[arg(long, default_value = "50")]
        ops: usize,
        #[arg(long, default_value = "5")]
        clients: usize,
        #[arg(long, default_value = "4")]
        key_space: usize,
        #[arg(long, default_value = "0.3")]
        rename_ratio: f64,
        #[arg(long)]
        history: String,
    },
    /// Generate a pre-signed URL for temporary access to an object
    Presign {
        /// S3 URL of the object (e.g. s3://bucket/key)
        url: String,
        /// HTTP method (GET, PUT, DELETE)
        #[arg(long, default_value = "GET")]
        method: String,
        /// URL validity in seconds (max 604800 = 7 days)
        #[arg(long, default_value_t = 3600)]
        expires: u64,
        /// S3 endpoint URL (overrides S3_ENDPOINT env var, default: http://localhost:9000)
        #[arg(long)]
        endpoint: Option<String>,
    },
}

#[derive(Subcommand)]
pub enum BenchmarkAction {
    /// Benchmark write throughput
    Write {
        /// Number of files to create
        #[arg(short, long, default_value_t = 100)]
        count: usize,
        /// Size of each file in bytes
        #[arg(short, long, default_value_t = 1048576)]
        size: usize,
        /// Number of concurrent tasks
        #[arg(short = 'n', long, default_value_t = 10)]
        concurrency: usize,
        /// Prefix for benchmark files
        #[arg(short, long, default_value = "bench_write")]
        prefix: String,
    },
    /// Benchmark read throughput
    Read {
        /// Prefix of files to read
        #[arg(short, long, default_value = "bench_write")]
        prefix: String,
        /// Number of concurrent tasks
        #[arg(short = 'n', long, default_value_t = 10)]
        concurrency: usize,
    },
    /// Benchmark sustained write throughput (stress test)
    StressWrite {
        /// Duration of the test in seconds
        #[arg(short, long, default_value_t = 30)]
        duration: u64,
        /// Size of each file in bytes
        #[arg(short, long, default_value_t = 1048576)]
        size: usize,
        /// Number of concurrent tasks
        #[arg(short = 'n', long, default_value_t = 10)]
        concurrency: usize,
        /// Prefix for benchmark files
        #[arg(short, long, default_value = "bench_stress")]
        prefix: String,
    },
}

#[derive(Subcommand)]
enum SafeModeAction {
    /// Get current Safe Mode status
    Get,
    /// Enter Safe Mode (block writes)
    Enter,
    /// Leave Safe Mode (allow writes)
    Leave,
}

#[derive(Subcommand)]
enum ClusterAction {
    /// Get cluster information
    Info,
    /// Add a server to the Raft cluster
    AddServer {
        /// Server ID to add
        server_id: u32,
        /// The server's Raft URL, https://HOST:HTTP-PORT
        server_address: String,
    },
    /// Remove a server from the Raft cluster
    RemoveServer {
        /// Server ID to remove
        server_id: u32,
    },
}

fn parse_s3_url(url: &str) -> anyhow::Result<(String, String)> {
    let path = url
        .strip_prefix("s3://")
        .ok_or_else(|| anyhow::anyhow!("URL must start with s3://"))?;
    let slash = path
        .find('/')
        .ok_or_else(|| anyhow::anyhow!("URL must contain a key (s3://bucket/key)"))?;
    let bucket = path[..slash].to_string();
    let key = path[slash + 1..].to_string();
    if bucket.is_empty() || key.is_empty() {
        anyhow::bail!("Bucket and key must not be empty");
    }
    Ok((bucket, key))
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _ = rustls::crypto::ring::default_provider().install_default();

    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "dfs_cli=info,dfs_client=info".into()),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();

    let cli = Cli::parse();

    if matches!(
        cli.command,
        Commands::Presign { .. } | Commands::CheckHistory { .. }
    ) {
        return run_offline(cli.command);
    }

    let missing =
        |flag: &str| anyhow::anyhow!("{} is required: the cluster requires mutual TLS", flag);
    let tls = ClusterTls::load(&TlsArgs {
        ca_cert: cli
            .ca_cert
            .clone()
            .ok_or_else(|| missing("--ca-cert (DFS_CA_CERT)"))?,
        tls_cert: cli
            .tls_cert
            .clone()
            .ok_or_else(|| missing("--tls-cert (DFS_TLS_CERT)"))?,
        tls_key: cli
            .tls_key
            .clone()
            .ok_or_else(|| missing("--tls-key (DFS_TLS_KEY)"))?,
    })?;

    let master_addrs: Vec<String> = cli
        .master
        .split(',')
        .map(|s| s.trim().to_string())
        .collect();

    let client = Client::new(master_addrs, cli.config_servers, tls.clone())
        .with_retry_config(cli.max_retries, cli.initial_backoff_ms);

    for alias_pair in cli.host_alias {
        if let Some((alias, real)) = alias_pair.split_once('=') {
            client.add_host_alias(alias.trim(), real.trim());
        }
    }

    let client = Arc::new(client);

    async fn connect_master(
        master: &str,
        tls: &ClusterTls,
    ) -> anyhow::Result<MasterServiceClient<tonic::transport::Channel>> {
        Ok(MasterServiceClient::new(
            tls.connect(master, Role::Master).await?,
        ))
    }
    match cli.command {
        Commands::Ls => {
            let files = client.list_all_files().await?;
            for file in files {
                println!("{}", file);
            }
        }
        Commands::Put {
            source,
            dest,
            ec_data,
            ec_parity,
            block_size,
        } => {
            let client = match block_size {
                Some(size) => (*client).clone().with_block_size(size),
                None => (*client).clone(),
            };
            if ec_data > 0 && ec_parity > 0 {
                client
                    .create_file_ec(&source, &dest, ec_data, ec_parity)
                    .await?;
                println!(
                    "File uploaded successfully with EC RS({},{})",
                    ec_data, ec_parity
                );
            } else {
                client.create_file(&source, &dest).await?;
                println!("File uploaded successfully with replication");
            }
        }
        Commands::Get { source, dest } => {
            client.get_file(&source, &dest).await?;
            println!("File downloaded successfully");
        }
        Commands::Delete { path } => {
            client.delete_file(&path).await?;
            println!("Deleted {}", path);
        }
        Commands::Inspect { path } => {
            let metadata = client.get_file_info(&path).await?;
            if let Some(meta) = metadata {
                println!("File Metadata for: {}", meta.path);
                println!("  Size: {} bytes", meta.size);
                if meta.ec_data_shards > 0 {
                    println!(
                        "  Storage: EC RS({},{})",
                        meta.ec_data_shards, meta.ec_parity_shards
                    );
                } else {
                    println!("  Storage: Replicated");
                }
                println!("  Blocks: {}", meta.blocks.len());
                for (i, block) in meta.blocks.iter().enumerate() {
                    if block.ec_data_shards > 0 {
                        println!(
                            "    Block {}: ID={}, Size={}, EC=RS({},{}), OriginalSize={}, Shards={:?}",
                            i, block.block_id, block.size,
                            block.ec_data_shards, block.ec_parity_shards,
                            block.original_size, block.locations
                        );
                    } else {
                        println!(
                            "    Block {}: ID={}, Size={}, Locations={:?}",
                            i, block.block_id, block.size, block.locations
                        );
                    }
                }
            } else {
                println!("File not found: {}", path);
            }
        }
        Commands::Split { split_key } => {
            let split = client.split_range(&split_key).await?;
            println!(
                "Split {}: moving [{}, {}) from {} to {}",
                split.split_id,
                split.start,
                split.end.as_deref().unwrap_or("end"),
                split.source_shard,
                split.target_shard
            );
        }
        Commands::Versions { path } => {
            for old in client.list_versions(&path).await? {
                let version = old.metadata.unwrap_or_default();
                println!(
                    "{}\t{} bytes\tETag {}\tuntil {} ms",
                    version.generation, version.size, version.etag_md5, old.since_ms
                );
            }
        }
        Commands::Restore { path, generation } => {
            client.restore_version(&path, generation).await?;
            println!("Restored {path} to version {generation}");
        }
        Commands::Nodes => {
            let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?;
            for node in client.list_nodes().await? {
                println!("{}", describe_node(&node, now.as_millis() as u64));
            }
        }
        Commands::Drain { id, undo } => {
            client.drain_node(id, !undo).await?;
            println!(
                "Node {id} is {}",
                if undo {
                    "in use again"
                } else {
                    "being emptied"
                }
            );
        }
        Commands::MoveBlock {
            path,
            block_id,
            source,
            target,
        } => {
            client
                .move_block(&path, &block_id, &source, &target)
                .await?;
            println!(
                "Scheduled move of block {} from {} to {}",
                block_id, source, target
            );
        }
        Commands::Rename { source, dest } => {
            client.rename_file(&source, &dest).await?;
            println!("File renamed successfully: {} -> {}", source, dest);
        }
        Commands::SafeMode { action } => {
            let mut grpc_client = connect_master(&cli.master, &tls).await?;

            match action {
                SafeModeAction::Get => {
                    let response = grpc_client
                        .get_safe_mode_status(GetSafeModeStatusRequest {})
                        .await?
                        .into_inner();

                    println!("Safe Mode Status:");
                    println!("  Active: {}", response.is_safe_mode);
                    println!("  Manual: {}", response.is_manual);
                    println!("  ChunkServers: {}", response.chunk_server_count);
                    println!(
                        "  Blocks: {}/{}",
                        response.reported_blocks, response.expected_blocks
                    );
                    println!("  Threshold: {}%", (response.threshold * 100.0) as u32);
                }
                SafeModeAction::Enter => {
                    let response = grpc_client
                        .set_safe_mode(SetSafeModeRequest { enter: true })
                        .await?
                        .into_inner();

                    if response.success {
                        println!("Entered Safe Mode");
                    } else {
                        println!("Failed to enter Safe Mode: {}", response.error_message);
                    }
                }
                SafeModeAction::Leave => {
                    let response = grpc_client
                        .set_safe_mode(SetSafeModeRequest { enter: false })
                        .await?
                        .into_inner();

                    if response.success {
                        println!("Left Safe Mode");
                    } else {
                        println!("Failed to leave Safe Mode: {}", response.error_message);
                    }
                }
            }
        }
        Commands::Cluster { action } => {
            let mut grpc_client = connect_master(&cli.master, &tls).await?;

            match action {
                ClusterAction::Info => {
                    let response = grpc_client
                        .get_cluster_info(GetClusterInfoRequest {})
                        .await?
                        .into_inner();

                    println!("Raft Cluster Info:");
                    println!("  Node ID: {}", response.node_id);
                    println!("  Role: {}", response.role);
                    println!("  Term: {}", response.current_term);
                    println!("  Leader ID: {}", response.leader_id);
                    println!("  Leader Address: {}", response.leader_address);
                    println!("  Commit Index: {}", response.commit_index);
                    println!("  Last Applied: {}", response.last_applied);
                    println!("  Members ({}):", response.members.len());
                    for member in response.members {
                        println!(
                            "    - [{}] {} {}",
                            member.server_id,
                            member.address,
                            if member.is_self { "(self)" } else { "" }
                        );
                    }
                }
                ClusterAction::AddServer {
                    server_id,
                    server_address,
                } => {
                    let response = grpc_client
                        .add_raft_server(AddRaftServerRequest {
                            server_id,
                            server_address: server_address.clone(),
                        })
                        .await?
                        .into_inner();

                    if response.success {
                        println!(
                            "Adding server {} ({}): catch-up started, then joint consensus",
                            server_id, server_address
                        );
                    } else {
                        anyhow::bail!(
                            "Failed to add server: {}{}",
                            response.error_message,
                            leader_hint_suffix(&response.leader_hint)
                        );
                    }
                }
                ClusterAction::RemoveServer { server_id } => {
                    let response = grpc_client
                        .remove_raft_server(RemoveRaftServerRequest { server_id })
                        .await?
                        .into_inner();

                    if response.success {
                        println!("Removing server {}: joint consensus started", server_id);
                    } else {
                        anyhow::bail!(
                            "Failed to remove server: {}{}",
                            response.error_message,
                            leader_hint_suffix(&response.leader_hint)
                        );
                    }
                }
            }
        }
        Commands::Shuffle { prefix } => {
            client.initiate_shuffle(&prefix).await?;
            println!("Triggered background shuffling for prefix: {}", prefix);
        }
        Commands::Presign { .. } | Commands::CheckHistory { .. } => {
            unreachable!("offline commands are handled before connecting")
        }
        Commands::Workload {
            ops,
            clients,
            key_space,
            rename_ratio,
            history,
        } => {
            let config = dfs_client::workload::WorkloadConfig {
                ops_per_client: ops,
                num_clients: clients,
                key_space,
                rename_ratio,
                history_path: history,
            };
            if let Err(e) = dfs_client::workload::run_workload(client, config).await {
                eprintln!("Workload failed: {}", e);
                std::process::exit(1);
            }
            println!("Workload completed.");
        }
        Commands::Benchmark { action } => {
            match action {
                BenchmarkAction::Write {
                    count,
                    size,
                    concurrency,
                    prefix,
                } => {
                    println!(
                        "🚀 Starting Write Benchmark: {} files, {} bytes each, concurrency={}",
                        count, size, concurrency
                    );

                    let start = std::time::Instant::now();
                    let mut latencies = Vec::with_capacity(count);
                    let mut join_set = tokio::task::JoinSet::new();
                    let client = Arc::new(client);
                    let run_id = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap()
                        .as_secs();

                    // Distribute work
                    for i in 0..count {
                        let client = Arc::clone(&client);
                        let prefix = prefix.clone();
                        join_set.spawn(async move {
                            let filename = format!("{}/{}/bench_{:010}", prefix, run_id, i);
                            let data = vec![0u8; size]; // Zero data for speed
                            let op_start = std::time::Instant::now();
                            let res = client.create_file_from_buffer(data, &filename).await;
                            (res, op_start.elapsed())
                        });

                        // Limit concurrency
                        if join_set.len() >= concurrency {
                            if let Some(res) = join_set.join_next().await {
                                let (res, lat) = res?;
                                res?;
                                latencies.push(lat);
                            }
                        }
                    }

                    // Wait for remaining
                    while let Some(res) = join_set.join_next().await {
                        let (res, lat) = res?;
                        res?;
                        latencies.push(lat);
                    }

                    let total_duration = start.elapsed();
                    print_stats("Write", count, size, total_duration, latencies);
                }
                BenchmarkAction::Read {
                    prefix,
                    concurrency,
                } => {
                    println!(
                        "🚀 Starting Read Benchmark: prefix={}, concurrency={}",
                        prefix, concurrency
                    );

                    // 1. List files
                    let all_files = client.list_all_files().await?;
                    let target_files: Vec<String> = all_files
                        .into_iter()
                        .filter(|f| f.starts_with(&prefix))
                        .collect();

                    if target_files.is_empty() {
                        println!("No files found matching prefix: {}", prefix);
                        return Ok(());
                    }

                    println!("Found {} files to read", target_files.len());

                    let start = std::time::Instant::now();
                    let mut latencies = Vec::with_capacity(target_files.len());
                    let mut total_bytes = 0;
                    let mut join_set = tokio::task::JoinSet::new();
                    let client = Arc::new(client);

                    for filename in target_files {
                        let client = Arc::clone(&client);
                        join_set.spawn(async move {
                            let op_start = std::time::Instant::now();
                            let res = client.get_file_content(&filename).await;
                            (res, op_start.elapsed())
                        });

                        if join_set.len() >= concurrency {
                            if let Some(res) = join_set.join_next().await {
                                let (res, lat) = res?;
                                let data = res?;
                                total_bytes += data.len();
                                latencies.push(lat);
                            }
                        }
                    }

                    while let Some(res) = join_set.join_next().await {
                        let (res, lat) = res?;
                        let data = res?;
                        total_bytes += data.len();
                        latencies.push(lat);
                    }

                    let total_duration = start.elapsed();
                    print_stats(
                        "Read",
                        latencies.len(),
                        total_bytes / latencies.len().max(1),
                        total_duration,
                        latencies,
                    );
                }
                BenchmarkAction::StressWrite {
                    duration,
                    size,
                    concurrency,
                    prefix,
                } => {
                    println!(
                        "🔥 Starting Write Stress Test: duration={}s, size={} bytes, concurrency={}",
                        duration, size, concurrency
                    );

                    let start = std::time::Instant::now();
                    let end_time = start + std::time::Duration::from_secs(duration);
                    let mut latencies = Vec::new();
                    let mut join_set = tokio::task::JoinSet::new();
                    let client = Arc::new(client);
                    let run_id = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap()
                        .as_secs();

                    let mut total_ops = 0;
                    let mut success_count = 0;
                    let mut error_count = 0;

                    let mut last_report = std::time::Instant::now();

                    loop {
                        let now = std::time::Instant::now();
                        if now >= end_time && join_set.is_empty() {
                            break;
                        }

                        // Report progress every 5 seconds
                        if now.duration_since(last_report).as_secs() >= 5 {
                            let elapsed = start.elapsed().as_secs_f64();
                            let current_throughput =
                                (success_count as f64 * size as f64) / (1024.0 * 1024.0) / elapsed;
                            println!(
                                "⏱️  Progress: {}s/{}s, Success: {}, Errors: {}, Current Throughput: {:.2} MB/s",
                                elapsed.round(),
                                duration,
                                success_count,
                                error_count,
                                current_throughput
                            );
                            last_report = now;
                        }

                        // Spawn new tasks if under concurrency limit and time remains
                        while join_set.len() < concurrency && std::time::Instant::now() < end_time {
                            let client = Arc::clone(&client);
                            let filename =
                                format!("{}/{}/stress_{:010}", prefix, run_id, total_ops);
                            let data = vec![0u8; size];
                            join_set.spawn(async move {
                                let op_start = std::time::Instant::now();
                                let res = client.create_file_from_buffer(data, &filename).await;
                                (res, op_start.elapsed())
                            });
                            total_ops += 1;
                        }

                        // Collect results
                        tokio::select! {
                            res = join_set.join_next(), if !join_set.is_empty() => {
                                if let Some(res) = res {
                                    match res {
                                        Ok((Ok(_), lat)) => {
                                            success_count += 1;
                                            latencies.push(lat);
                                        }
                                        Ok((Err(e), _)) => {
                                            error_count += 1;
                                            tracing::error!("Stress test operation failed: {}", e);
                                        }
                                        Err(e) => {
                                            error_count += 1;
                                            tracing::error!("Task Join Error: {}", e);
                                        }
                                    }
                                }
                            }
                            _ = tokio::time::sleep(std::time::Duration::from_millis(10)), if join_set.is_empty() && std::time::Instant::now() < end_time => {
                                // Just wait a bit to avoid busy loop if throttled
                            }
                            else => {
                                if std::time::Instant::now() >= end_time && join_set.is_empty() {
                                    break;
                                }
                            }
                        }
                    }

                    let total_duration = start.elapsed();
                    println!("\n🚨 Stress Test Completed!");
                    println!("Total Success: {}", success_count);
                    println!("Total Errors:  {}", error_count);
                    print_stats(
                        "Stress Write",
                        success_count,
                        size,
                        total_duration,
                        latencies,
                    );
                }
            }
        }
    }

    Ok(())
}

fn print_stats(
    name: &str,
    count: usize,
    avg_size: usize,
    total_duration: std::time::Duration,
    mut latencies: Vec<std::time::Duration>,
) {
    let total_size_mb = (count as f64 * avg_size as f64) / (1024.0 * 1024.0);
    let throughput = total_size_mb / total_duration.as_secs_f64();
    let ops_per_sec = count as f64 / total_duration.as_secs_f64();

    latencies.sort();
    let min = latencies.first().cloned().unwrap_or_default();
    let max = latencies.last().cloned().unwrap_or_default();
    let avg = if latencies.is_empty() {
        std::time::Duration::default()
    } else {
        latencies.iter().sum::<std::time::Duration>() / latencies.len() as u32
    };
    let p95 = latencies
        .get(latencies.len() * 95 / 100)
        .cloned()
        .unwrap_or_default();
    let p99 = latencies
        .get(latencies.len() * 99 / 100)
        .cloned()
        .unwrap_or_default();

    println!("\n📊 {} Benchmark Results:", name);
    println!("----------------------------------------");
    println!("Total Operations:  {}", count);
    println!("Total Time:        {:.2?}", total_duration);
    println!("Throughput:        {:.2} MB/s", throughput);
    println!("Throughput (OPS):  {:.2} ops/s", ops_per_sec);
    println!();
    println!("Latency Statistics:");
    println!("  Min:  {:.2?}", min);
    println!("  Avg:  {:.2?}", avg);
    println!("  P95:  {:.2?}", p95);
    println!("  P99:  {:.2?}", p99);
    println!("  Max:  {:.2?}", max);
    println!("----------------------------------------");
}

fn leader_hint_suffix(hint: &str) -> String {
    if hint.is_empty() {
        String::new()
    } else {
        format!(" (leader hint: {})", hint)
    }
}

/// Commands that do not talk to the cluster.
fn run_offline(command: Commands) -> anyhow::Result<()> {
    match command {
        Commands::Presign {
            url,
            method,
            expires,
            endpoint,
        } => {
            let access_key = std::env::var("AWS_ACCESS_KEY_ID")
                .map_err(|_| anyhow::anyhow!("AWS_ACCESS_KEY_ID environment variable not set"))?;
            let secret_key = std::env::var("AWS_SECRET_ACCESS_KEY").map_err(|_| {
                anyhow::anyhow!("AWS_SECRET_ACCESS_KEY environment variable not set")
            })?;
            let region = std::env::var("AWS_REGION")
                .or_else(|_| std::env::var("AWS_DEFAULT_REGION"))
                .unwrap_or_else(|_| "us-east-1".to_string());
            let endpoint_url = endpoint
                .or_else(|| std::env::var("S3_ENDPOINT").ok())
                .unwrap_or_else(|| "http://localhost:9000".to_string());

            let (bucket, key) = parse_s3_url(&url)?;

            let method_upper = method.to_uppercase();
            if !["GET", "PUT", "DELETE"].contains(&method_upper.as_str()) {
                anyhow::bail!(
                    "Unsupported method '{}'. Supported methods: GET, PUT, DELETE",
                    method
                );
            }

            if expires == 0 {
                anyhow::bail!("--expires must be at least 1 second");
            }
            if expires > 604_800 {
                anyhow::bail!(
                    "--expires {} exceeds the maximum of 604800 seconds (7 days)",
                    expires
                );
            }

            let params = dfs_common::auth::presign::PresignParams {
                endpoint: &endpoint_url,
                bucket: &bucket,
                key: &key,
                method: &method_upper,
                access_key: &access_key,
                secret_key: &secret_key,
                region: &region,
                expires_secs: expires,
            };

            let presigned_url = dfs_common::auth::presign::generate_presigned_url(&params);
            println!("{}", presigned_url);
        }
        Commands::CheckHistory { path, self_test } => {
            if self_test {
                match dfs_client::checker::run_self_tests() {
                    Ok(()) => {
                        println!("All checker self-tests passed.");
                    }
                    Err(e) => {
                        eprintln!("Checker self-test FAILED: {}", e);
                        std::process::exit(1);
                    }
                }
            } else {
                let file = std::fs::File::open(&path).unwrap_or_else(|e| {
                    eprintln!("Cannot open {}: {}", path, e);
                    std::process::exit(1);
                });
                let reader = std::io::BufReader::new(file);
                let ops = dfs_client::checker::parse_history(reader).unwrap_or_else(|e| {
                    eprintln!("Parse error: {}", e);
                    std::process::exit(1);
                });
                println!("Parsed {} operations", ops.len());
                match dfs_client::checker::check_linearizability(&ops) {
                    Ok(()) => {
                        println!("Linearizability check PASSED");
                    }
                    Err(violations) => {
                        eprintln!("Linearizability FAILED:");
                        for v in &violations {
                            eprintln!("  - {}", v);
                        }
                        std::process::exit(1);
                    }
                }
            }
        }
        _ => unreachable!("not an offline command"),
    }
    Ok(())
}

/// A line of `nodes`. A Master writes about itself every few seconds; what a
/// silent one wrote last is not true any more. It stays in the list, because
/// its id must not be used again with another disk.
fn describe_node(node: &dfs_client::dfs::MasterNode, now_ms: u64) -> String {
    let silent = now_ms.saturating_sub(node.last_seen_ms) / 1000;
    let state = if silent > 30 {
        format!("silent for {silent} s")
    } else {
        format!("{} ranges\tleads {}", node.replicas, node.leads)
    };
    let draining = if node.draining { "\tdraining" } else { "" };
    format!(
        "{}\t{}\track {:?}\t{state}{draining}",
        node.id, node.url, node.rack
    )
}

#[cfg(test)]
mod tests {
    #[test]
    fn test_parse_s3_url_valid() {
        let (bucket, key) = super::parse_s3_url("s3://mybucket/path/to/file.txt").unwrap();
        assert_eq!(bucket, "mybucket");
        assert_eq!(key, "path/to/file.txt");
    }

    #[test]
    fn test_parse_s3_url_invalid_no_scheme() {
        assert!(super::parse_s3_url("mybucket/key").is_err());
    }

    #[test]
    fn test_parse_s3_url_invalid_no_key() {
        assert!(super::parse_s3_url("s3://").is_err());
    }

    #[test]
    fn test_parse_s3_url_empty_key_after_slash() {
        assert!(super::parse_s3_url("s3://bucket/").is_err());
    }

    #[test]
    fn test_parse_s3_url_empty_bucket() {
        // "s3:///key" has empty bucket
        assert!(super::parse_s3_url("s3:///key").is_err());
    }

    #[test]
    fn a_silent_master_does_not_show_what_it_had() {
        let node = dfs_client::dfs::MasterNode {
            id: 3,
            url: "https://m3".to_string(),
            last_seen_ms: 1_000_000,
            draining: false,
            replicas: 5,
            leads: 2,
            rack: "a".to_string(),
        };
        let line = |now| super::describe_node(&node, now);
        assert_eq!(
            line(1_010_000),
            "3\thttps://m3\track \"a\"\t5 ranges\tleads 2"
        );
        assert_eq!(
            line(1_300_000),
            "3\thttps://m3\track \"a\"\tsilent for 300 s"
        );
        // The clocks differ a little.
        assert_eq!(line(999_000), line(1_010_000));
    }
}
