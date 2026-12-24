use axum::{
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use clap::Parser;
use dfs_common::security::{ClusterTls, HttpAccess, Role as PeerRole, TlsArgs};
use dfs_metaserver::dfs::master_service_server::MasterServiceServer;
use dfs_metaserver::master::{MasterState, MyMaster};
use dfs_metaserver::simple_raft::{
    AppendEntriesArgs, ClusterInfo, Event, InstallSnapshotArgs, RaftNode, RequestVoteArgs,
    RpcMessage, Start, TimeoutNowArgs,
};
use prometheus::{Encoder, Gauge, Registry, TextEncoder};
use std::sync::{Arc, Mutex};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

const MAX_GRPC_MESSAGE_SIZE: usize = 100 * 1024 * 1024;
#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {
    #[arg(short, long, default_value = "127.0.0.1:50051")]
    addr: String,

    #[arg(long, default_value = "1")]
    id: usize,

    /// The other initial members of a new cluster, ID=URL, each URL the
    /// member's Raft endpoint (https://HOST:HTTP-PORT).
    #[arg(long, value_delimiter = ',')]
    peers: Vec<String>, // ID=https://host:port

    /// This node's Raft endpoint as its peers reach it
    /// (https://HOST:HTTP-PORT), its entry in the cluster configuration.
    /// A node started with --join gets its entry from `cluster add-server`.
    #[arg(long, required_unless_present = "join", conflicts_with = "join")]
    raft_url: Option<String>,

    /// Start to be added to a running cluster (with `cluster add-server`),
    /// instead of as an initial member: the node is not a voter, and does not
    /// campaign, until a configuration in its log or snapshot names it.
    #[arg(long, conflicts_with = "peers")]
    join: bool,

    #[arg(long, default_value = "8080")]
    http_port: u16,

    /// The gRPC address clients reach this node at (HOST:PORT), sent to
    /// them as the leader hint; `--addr` if not given.
    #[arg(long)]
    advertise_addr: Option<String>,

    #[arg(long, default_value = "/tmp/raft-logs")]
    storage_dir: String,

    #[arg(long, default_value = "shard-0")]
    shard_id: String,

    #[arg(long, value_delimiter = ',')]
    config_servers: Vec<String>,

    #[arg(long, default_value = "100.0")]
    split_threshold_rps: f64,

    #[arg(long, default_value = "30")]
    split_cooldown_secs: u64,

    /// Split a hot range to a standby shard automatically; the threshold and
    /// cooldown above apply only with this flag.
    #[arg(long)]
    auto_split: bool,

    /// The fewest ChunkServers that must have acknowledged each replicated
    /// block for a write to succeed; the healer adds the copies up to 3. With
    /// 1, losing one disk can lose an acknowledged write.
    #[arg(long, default_value = "2", value_parser = clap::value_parser!(u8).range(1..=3))]
    min_write_replicas: u8,

    /// Keep the metadata in ranges, each a Raft group, on all Masters
    /// (docs/multi_raft.md), instead of in shards. All Masters have the same
    /// --shard-id then, and the Config Servers give it every path.
    #[arg(long)]
    ranges: bool,

    /// With --ranges: come to a cluster that is running, as an additional node
    /// or for one that is lost. --peers then names some of its nodes. A node
    /// that lost its disk needs a new --id.
    #[arg(long, requires = "ranges")]
    new_node: bool,

    /// With --ranges: a write needs copies in two racks, or, if it is erasure
    /// coded, enough shards outside of each. With racks for machines, and one
    /// Master on each of two, nothing that was acknowledged is lost with one of
    /// them; writes fail while one is down (docs/two_machines.md).
    #[arg(long, requires = "ranges")]
    survive_rack_loss: bool,

    /// With --ranges, once: the other Masters are lost for good. Makes this one
    /// the only member of all ranges, and ends; it is then started as usual.
    /// Refused if they could have committed anything without this one. None of
    /// them may ever run again with its old disk.
    #[arg(long, requires = "ranges")]
    recover_alone: bool,

    /// With --ranges: the rack, or whatever else this Master can be lost
    /// together with. A range has its replicas in different ones if it can.
    #[arg(long, env = "RACK_ID", default_value = "", requires = "ranges")]
    rack_id: String,

    #[command(flatten)]
    tls: TlsArgs,

    #[command(flatten)]
    shutdown: dfs_common::shutdown::ShutdownArgs,
}

// Axum state for sharing the Raft channel
#[derive(Clone)]
struct AppState {
    raft_tx: tokio::sync::mpsc::Sender<Event>,
    shard_map: Arc<Mutex<dfs_common::sharding::ShardMap>>,
    raft_state: Arc<Mutex<dfs_metaserver::simple_raft::AppState>>,
}

// Custom error type for Axum
struct InternalError;

impl IntoResponse for InternalError {
    fn into_response(self) -> Response {
        (StatusCode::INTERNAL_SERVER_ERROR, "Internal server error").into_response()
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _ = rustls::crypto::ring::default_provider().install_default();

    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "master=debug,dfs_metaserver=debug,raftstore=debug".into()),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();

    let args = Args::parse();
    // ChunkServers accept only shard ids of this format.
    dfs_common::ids::check_shard_id(&args.shard_id).map_err(anyhow::Error::msg)?;
    let tls = ClusterTls::load(&args.tls)?;
    tls.require_server_role(PeerRole::Master)?;
    let addr = args.addr.parse()?;
    let advertise_addr = args
        .advertise_addr
        .clone()
        .unwrap_or_else(|| args.addr.clone());

    tracing::info!("Master node {} starting...", args.id);
    tracing::info!("Peers: {:?}", args.peers);
    tracing::info!("HTTP Port: {}", args.http_port);
    tracing::info!("Advertise Addr: {}", advertise_addr);
    tracing::info!("Storage Dir: {}", args.storage_dir);

    if args.ranges {
        return run_ranges(args, tls, advertise_addr).await;
    }

    let state = {
        let mut master_state = MasterState::default();
        master_state.enter_safe_mode();
        Arc::new(Mutex::new(dfs_metaserver::simple_raft::AppState::Master(
            master_state,
        )))
    };
    let (raft_tx, raft_rx) = tokio::sync::mpsc::channel(100);

    let raft_tx_for_node = raft_tx.clone();
    let raft_tx_for_server = raft_tx.clone();
    let raft_tx_for_master = raft_tx.clone();

    // Filter out empty peer strings (e.g., when --peers "" is passed)
    let peers: Vec<String> = args
        .peers
        .iter()
        .filter(|p| !p.is_empty())
        .cloned()
        .collect();

    let start = match &args.raft_url {
        None => Start::Join,
        Some(raft_url) => {
            RaftNode::member_start(args.id, raft_url, &peers).map_err(anyhow::Error::msg)?
        }
    };
    let mut raft_node = RaftNode::new(dfs_metaserver::simple_raft::RaftNodeConfig {
        id: args.id,
        start,
        client_address: advertise_addr.clone(),
        storage_dir: args.storage_dir.clone(),
        app_state: state.clone(),
        inbox: raft_rx,
        self_tx: raft_tx_for_node,
        http_client: tls.http_client(PeerRole::Master, std::time::Duration::from_millis(1500))?,
    });

    // Start Raft Node
    tokio::spawn(async move {
        raft_node.run().await;
    });

    // The shard map comes from the Config Servers; without them this shard
    // owns every path.
    let shard_map = if !args.config_servers.is_empty() {
        dfs_common::sharding::ShardMap::new()
    } else {
        let mut map = dfs_common::sharding::ShardMap::new();
        map.add_shard(args.shard_id.clone(), vec![advertise_addr.clone()]);
        map.set_layout([(String::new(), args.shard_id.clone())].into())
            .expect("a one-shard layout is valid");
        map
    };
    let shard_map = Arc::new(Mutex::new(shard_map));

    // Build Axum router for Raft RPC
    let app_state = AppState {
        raft_tx: raft_tx_for_server,
        shard_map: shard_map.clone(),
        raft_state: state.clone(),
    };

    let app = Router::new()
        .route("/health", get(handle_health))
        .route("/metrics", get(handle_metrics))
        .route("/raft/state", get(handle_raft_state))
        .route("/shards", get(handle_shards))
        .route("/raft/vote", post(handle_vote))
        .route("/raft/append", post(handle_append))
        .route("/raft/snapshot", post(handle_snapshot))
        .route("/raft/timeout_now", post(handle_timeout_now))
        .layer(axum::extract::DefaultBodyLimit::max(
            dfs_metaserver::simple_raft::RAFT_RPC_BODY_LIMIT,
        ))
        .with_state(app_state);

    // Start HTTP Server for Raft RPC
    let http_addr: std::net::SocketAddr = ([0, 0, 0, 0], args.http_port).into();
    let http_tls = tls.clone();

    tokio::spawn(async move {
        tracing::info!("HTTPS server listening on {}", http_addr);
        http_tls
            .bind_https(http_addr, app, HttpAccess::MASTER)
            .await
            .unwrap();
    });

    let master = MyMaster::new(
        state,
        raft_tx_for_master,
        shard_map,
        dfs_metaserver::master::MasterConfig {
            shard_id: args.shard_id.clone(),
            config_server_addrs: args.config_servers.clone(),
            master_address: advertise_addr,
            split_threshold_rps: args.split_threshold_rps,
            split_cooldown_secs: args.split_cooldown_secs,
            auto_split: args.auto_split,
            tls: tls.clone(),
            cold_threshold_secs: std::env::var("COLD_THRESHOLD_SECS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(604800),
            ec_threshold_secs: std::env::var("EC_THRESHOLD_SECS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(2592000),
            staged_write_ttl_secs: std::env::var("STAGED_WRITE_TTL_SECS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(86400),
            min_write_replicas: args.min_write_replicas.into(),
            gc_grace_secs: std::env::var("GC_GRACE_SECS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(3600),
            ec_conversion: (
                std::env::var("EC_DATA_SHARDS")
                    .ok()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(6),
                std::env::var("EC_PARITY_SHARDS")
                    .ok()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(3),
            ),
        },
    );

    tracing::info!("Master gRPC server listening on {}", addr);

    // Storage tiering background scanner
    let tiering_interval_secs = std::env::var("TIERING_SCAN_INTERVAL_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(60);
    let master_for_tiering = master.clone();
    tokio::spawn(async move {
        let mut interval =
            tokio::time::interval(std::time::Duration::from_secs(tiering_interval_secs));
        loop {
            interval.tick().await;
            master_for_tiering.scan_tiering().await;
            master_for_tiering.scan_ec_conversion().await;
        }
    });

    // Garbage collection of discarded blocks
    let gc_interval_secs = std::env::var("GC_INTERVAL_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(60);
    let master_for_gc = master.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(gc_interval_secs));
        loop {
            interval.tick().await;
            master_for_gc.collect_garbage().await;
        }
    });

    tls.spawn_reloader();
    let incoming = tls.bind_grpc(addr).await?;
    let drain = args.shutdown.drain();
    dfs_common::shutdown::run_until_shutdown(drain, |stop| {
        tls.grpc_server()
            .add_service(
                MasterServiceServer::new(master).max_decoding_message_size(MAX_GRPC_MESSAGE_SIZE),
            )
            .serve_with_incoming_shutdown(incoming, stop)
    })
    .await?;

    Ok(())
}

/// The variable `name` as a number of seconds.
fn seconds(name: &str, default: u64) -> std::time::Duration {
    let set = std::env::var(name).ok().and_then(|v| v.parse().ok());
    std::time::Duration::from_secs(set.unwrap_or(default))
}

async fn run_ranges(args: Args, tls: ClusterTls, advertise: String) -> anyhow::Result<()> {
    use dfs_metaserver::meta::{keeper, server, sweep};
    let mut nodes = std::collections::HashMap::new();
    for peer in args.peers.iter().filter(|p| !p.is_empty()) {
        let (id, url) = peer
            .split_once('=')
            .ok_or_else(|| anyhow::anyhow!("--peers: {peer} is not ID=URL"))?;
        nodes.insert(id.parse()?, url.to_string());
    }
    let url = args
        .raft_url
        .ok_or_else(|| anyhow::anyhow!("--ranges needs --raft-url"))?;
    nodes.insert(args.id, url);
    let ms = |d: std::time::Duration| d.as_millis() as u64;
    let shards = |name: &str, default: i32| {
        let set = std::env::var(name).ok().and_then(|v| v.parse().ok());
        set.unwrap_or(default)
    };
    let recover_alone = args.recover_alone;
    let args = server::Args {
        id: args.id,
        nodes,
        joins: args.new_node,
        rack: args.rack_id,
        dead_ms: ms(seconds("NODE_DEAD_SECS", 300)),
        grpc: args.addr.parse()?,
        http: ([0, 0, 0, 0], args.http_port).into(),
        advertise,
        storage: args.storage_dir.into(),
        cluster: args.shard_id,
        config_servers: args.config_servers,
        min_write_replicas: args.min_write_replicas.into(),
        survive_rack_loss: args.survive_rack_loss,
        tls,
        keeper: keeper::Config {
            settle: seconds("HEAL_SETTLE_SECS", 20),
            heal_every: seconds("HEAL_INTERVAL_SECS", 30),
            audit_every: seconds("BLOCK_AUDIT_INTERVAL_SECS", 3600),
            balance_every: seconds("BALANCE_INTERVAL_SECS", 30),
            tier_every: seconds("TIERING_SCAN_INTERVAL_SECS", 60),
            collect_every: seconds("GC_INTERVAL_SECS", 60),
            limits: sweep::Limits {
                keep_ms: ms(seconds("VERSION_KEEP_SECS", 7 * 86400)),
                staged_ms: ms(seconds("STAGED_WRITE_TTL_SECS", 86400)),
                garbage_ms: ms(seconds("GC_GRACE_SECS", 3600)),
                keys: 1_000,
            },
            cold_ms: ms(seconds("COLD_THRESHOLD_SECS", 604800)),
            encode_ms: ms(seconds("EC_THRESHOLD_SECS", 2592000)),
            encoding: (shards("EC_DATA_SHARDS", 6), shards("EC_PARITY_SHARDS", 3)),
            split_bytes: std::env::var("RANGE_SPLIT_BYTES")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(64 << 20),
            split_steps: std::env::var("RANGE_SPLIT_STEPS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(2_000),
            survive_rack_loss: args.survive_rack_loss,
            floor_ms: ms(seconds("REQUEST_RECORD_SECS", 86400)),
        },
        drain: args.shutdown.drain(),
    };
    if recover_alone {
        return server::recover_alone(&args);
    }
    server::run(args).await
}

async fn handle_health() -> impl IntoResponse {
    (StatusCode::OK, "OK")
}

/// This Master's view of the ShardMap (shards and range starts, used for
/// redirects), and the ranges it serves (`owned`, null until loaded) and is
/// moving away (`outgoing`) or receiving (`incoming`), and how many files it
/// holds, from its Raft state.
async fn handle_shards(State(app_state): State<AppState>) -> impl IntoResponse {
    let (shards, ranges) = {
        let map = app_state.shard_map.lock().expect("Mutex poisoned");
        (map.get_all_shards(), map.range_starts().clone())
    };
    let own = match &*app_state.raft_state.lock().expect("Mutex poisoned") {
        dfs_metaserver::simple_raft::AppState::Master(s) => serde_json::json!({
            "owned": s.ranges.owned,
            "file_count": s.files.len(),
            "outgoing": s.ranges.outgoing.as_ref().map(|o| &o.split_id),
            "incoming": s.ranges.incoming.as_ref().map(|i| &i.split_id),
        }),
        _ => serde_json::Value::Null,
    };
    Json(serde_json::json!({ "shards": shards, "ranges": ranges, "self": own }))
}

async fn handle_raft_state(
    State(app_state): State<AppState>,
) -> Result<Json<ClusterInfo>, InternalError> {
    let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
    if app_state
        .raft_tx
        .send(Event::GetClusterInfo { reply_tx })
        .await
        .is_err()
    {
        return Err(InternalError);
    }

    match reply_rx.await {
        Ok(info) => Ok(Json(info)),
        _ => Err(InternalError),
    }
}

async fn handle_metrics(State(app_state): State<AppState>) -> Result<String, InternalError> {
    let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
    if app_state
        .raft_tx
        .send(Event::GetClusterInfo { reply_tx })
        .await
        .is_err()
    {
        return Err(InternalError);
    }

    let info = match reply_rx.await {
        Ok(info) => info,
        _ => return Err(InternalError),
    };

    let registry = Registry::new();

    let role_gauge = Gauge::new(
        "raft_role",
        "Current Raft role (0=Follower, 1=Candidate, 2=Leader)",
    )
    .unwrap();
    let term_gauge = Gauge::new("raft_current_term", "Current Raft term").unwrap();
    let commit_index_gauge = Gauge::new("raft_commit_index", "Current commit index").unwrap();
    let last_applied_gauge = Gauge::new("raft_last_applied", "Last applied index").unwrap();
    let log_len_gauge = Gauge::new("raft_log_len", "Current log length").unwrap();
    let votes_gauge = Gauge::new(
        "raft_votes_received",
        "Number of votes received in current term",
    )
    .unwrap();
    let safe_mode_gauge = Gauge::new(
        "dfs_master_safe_mode_status",
        "Whether the Master is in Safe Mode (1=Yes, 0=No)",
    )
    .unwrap();

    registry.register(Box::new(role_gauge.clone())).unwrap();
    registry.register(Box::new(term_gauge.clone())).unwrap();
    registry
        .register(Box::new(commit_index_gauge.clone()))
        .unwrap();
    registry
        .register(Box::new(last_applied_gauge.clone()))
        .unwrap();
    registry.register(Box::new(log_len_gauge.clone())).unwrap();
    registry.register(Box::new(votes_gauge.clone())).unwrap();
    registry
        .register(Box::new(safe_mode_gauge.clone()))
        .unwrap();

    let role_val = match info.role {
        dfs_metaserver::simple_raft::Role::Follower => 0.0,
        dfs_metaserver::simple_raft::Role::Candidate => 1.0,
        dfs_metaserver::simple_raft::Role::Leader => 2.0,
    };
    role_gauge.set(role_val);
    term_gauge.set(info.current_term as f64);
    commit_index_gauge.set(info.commit_index as f64);
    last_applied_gauge.set(info.last_applied as f64);
    log_len_gauge.set(info.log_len as f64);
    votes_gauge.set(info.votes_received as f64);
    safe_mode_gauge.set(if app_state.raft_state.lock().unwrap().is_safe_mode() {
        1.0
    } else {
        0.0
    });

    let mut buffer = vec![];
    let encoder = TextEncoder::new();
    encoder.encode(&registry.gather(), &mut buffer).unwrap();

    Ok(String::from_utf8(buffer).unwrap())
}

async fn handle_vote(
    State(app_state): State<AppState>,
    Json(args): Json<RequestVoteArgs>,
) -> Result<Json<serde_json::Value>, InternalError> {
    let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
    if app_state
        .raft_tx
        .send(Event::Rpc {
            msg: RpcMessage::RequestVote(args),
            reply_tx: Some(reply_tx),
        })
        .await
        .is_err()
    {
        return Err(InternalError);
    }

    match reply_rx.await {
        Ok(RpcMessage::RequestVoteResponse(reply)) => {
            Ok(Json(serde_json::to_value(&reply).unwrap()))
        }
        _ => Err(InternalError),
    }
}

async fn handle_append(
    State(app_state): State<AppState>,
    Json(args): Json<AppendEntriesArgs>,
) -> Result<Json<serde_json::Value>, InternalError> {
    let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
    if app_state
        .raft_tx
        .send(Event::Rpc {
            msg: RpcMessage::AppendEntries(args),
            reply_tx: Some(reply_tx),
        })
        .await
        .is_err()
    {
        return Err(InternalError);
    }

    match reply_rx.await {
        Ok(RpcMessage::AppendEntriesResponse(reply)) => {
            Ok(Json(serde_json::to_value(&reply).unwrap()))
        }
        _ => Err(InternalError),
    }
}

async fn handle_snapshot(
    State(app_state): State<AppState>,
    Json(args): Json<InstallSnapshotArgs>,
) -> Result<Json<serde_json::Value>, InternalError> {
    let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
    if app_state
        .raft_tx
        .send(Event::Rpc {
            msg: RpcMessage::InstallSnapshot(args),
            reply_tx: Some(reply_tx),
        })
        .await
        .is_err()
    {
        return Err(InternalError);
    }

    match reply_rx.await {
        Ok(RpcMessage::InstallSnapshotResponse(reply)) => {
            Ok(Json(serde_json::to_value(&reply).unwrap()))
        }
        _ => Err(InternalError),
    }
}

async fn handle_timeout_now(
    State(app_state): State<AppState>,
    Json(args): Json<TimeoutNowArgs>,
) -> Result<Json<serde_json::Value>, InternalError> {
    let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
    if app_state
        .raft_tx
        .send(Event::Rpc {
            msg: RpcMessage::TimeoutNow(args),
            reply_tx: Some(reply_tx),
        })
        .await
        .is_err()
    {
        return Err(InternalError);
    }

    match reply_rx.await {
        Ok(RpcMessage::TimeoutNowResponse(reply)) => {
            Ok(Json(serde_json::to_value(&reply).unwrap()))
        }
        _ => Err(InternalError),
    }
}
