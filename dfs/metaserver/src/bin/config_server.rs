use axum::{
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::post,
    Json, Router,
};
use clap::Parser;
use dfs_common::security::{ClusterTls, HttpAccess, Role as PeerRole, TlsArgs};
use dfs_common::sharding::ShardMap;
use dfs_metaserver::config_server::MyConfigServer;
use dfs_metaserver::dfs::config_service_server::ConfigServiceServer;
use dfs_metaserver::simple_raft::{
    AppState, AppendEntriesArgs, Event, InstallSnapshotArgs, RaftNode, RequestVoteArgs, RpcMessage,
};
use std::sync::{Arc, Mutex};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {
    #[arg(short, long, default_value = "127.0.0.1:50052")] // Default port different from Master
    addr: String,

    #[arg(long, default_value = "1")]
    id: usize,

    /// The other members, ID=URL, each URL the member's Raft endpoint
    /// (https://HOST:HTTP-PORT). Config Servers have no membership RPC.
    #[arg(long, value_delimiter = ',')]
    peers: Vec<String>, // ID=https://host:port

    /// This node's Raft endpoint as its peers reach it
    /// (https://HOST:HTTP-PORT), its entry in the cluster configuration.
    #[arg(long)]
    raft_url: String,

    #[arg(long, default_value = "8081")] // Default HTTP port different from Master
    http_port: u16,

    /// The gRPC address clients reach this node at (HOST:PORT), sent to
    /// them as the leader hint; `--addr` if not given.
    #[arg(long)]
    advertise_addr: Option<String>,

    #[arg(long, default_value = "/tmp/config-raft-logs")]
    storage_dir: String,

    #[command(flatten)]
    tls: TlsArgs,

    #[command(flatten)]
    shutdown: dfs_common::shutdown::ShutdownArgs,

    /// Initial ranges, set once all their shards registered: range starts
    /// and owners, the first start empty, e.g. "=shard-1,/m=shard-2".
    /// Shards not listed are standbys that a split can move a range to.
    #[arg(long)]
    initial_layout: Option<String>,
}

// Axum state for sharing the Raft channel
#[derive(Clone)]
struct AxumState {
    raft_tx: tokio::sync::mpsc::Sender<Event>,
    state: Arc<Mutex<AppState>>,
}

// Custom error type for Axum
struct InternalError;

impl IntoResponse for InternalError {
    fn into_response(self) -> Response {
        (StatusCode::INTERNAL_SERVER_ERROR, "Internal server error").into_response()
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let _ = rustls::crypto::ring::default_provider().install_default();

    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| {
                "config_server=debug,dfs_metaserver=debug,raftstore=debug".into()
            }),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();

    let args = Args::parse();
    let tls = ClusterTls::load(&args.tls)?;
    tls.require_server_role(PeerRole::ConfigServer)?;
    let addr = args.addr.parse()?;
    let advertise_addr = args.advertise_addr.unwrap_or_else(|| args.addr.clone());

    let peers: Vec<String> = args.peers.into_iter().filter(|p| !p.is_empty()).collect();

    println!("Config Server node {} starting...", args.id);
    println!("Peers: {:?}", peers);
    println!("HTTP Port: {}", args.http_port);
    println!("Advertise Addr: {}", advertise_addr);
    println!("Storage Dir: {}", args.storage_dir);

    // Initialize with empty ShardMap (Range-based)
    let state = Arc::new(Mutex::new(AppState::Config(
        dfs_metaserver::simple_raft::ConfigStateInner {
            shard_map: ShardMap::new(),
            masters: std::collections::HashMap::new(),
            splits: Default::default(),
        },
    )));
    let (raft_tx, raft_rx) = tokio::sync::mpsc::channel(100);

    let raft_tx_for_node = raft_tx.clone();
    let raft_tx_for_server = raft_tx.clone();
    let raft_tx_for_service = raft_tx.clone();

    let mut raft_node = RaftNode::new(dfs_metaserver::simple_raft::RaftNodeConfig {
        id: args.id,
        start: RaftNode::member_start(args.id, &args.raft_url, &peers)?,
        client_address: advertise_addr,
        storage_dir: args.storage_dir.clone(),
        app_state: state.clone(),
        inbox: raft_rx,
        self_tx: raft_tx_for_node,
        http_client: tls.http_client(
            PeerRole::ConfigServer,
            std::time::Duration::from_millis(1500),
        )?,
    });

    // Start Raft Node
    tokio::spawn(async move {
        raft_node.run().await;
    });

    // Build Axum router for Raft RPC
    let app_state = AxumState {
        raft_tx: raft_tx_for_server,
        state: state.clone(),
    };

    let app = Router::new()
        .route("/raft/vote", post(handle_vote))
        .route("/raft/append", post(handle_append))
        .route("/raft/snapshot", post(handle_snapshot))
        .route("/raft/state", axum::routing::get(handle_raft_state))
        .route("/shards", axum::routing::get(handle_get_shards))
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
            .bind_https(http_addr, app, HttpAccess::CONFIG_SERVER)
            .await
            .unwrap();
    });

    let config_server = MyConfigServer::new(state, raft_tx_for_service);
    if let Some(spec) = &args.initial_layout {
        let layout = dfs_metaserver::config_server::parse_layout(spec)
            .unwrap_or_else(|e| panic!("Invalid --initial-layout: {}", e));
        config_server.spawn_layout_bootstrap(layout);
    }

    println!("Config Server listening on {}", addr);

    tls.spawn_reloader();
    let incoming = tls.bind_grpc(addr).await?;
    let drain = args.shutdown.drain();
    dfs_common::shutdown::run_until_shutdown(drain, |stop| {
        tls.grpc_server()
            .add_service(ConfigServiceServer::new(config_server))
            .serve_with_incoming_shutdown(incoming, stop)
    })
    .await?;

    Ok(())
}

/// The node's Raft state, as the Master's `/raft/state`.
async fn handle_raft_state(
    State(app_state): State<AxumState>,
) -> Result<Json<dfs_metaserver::simple_raft::ClusterInfo>, InternalError> {
    let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
    if app_state
        .raft_tx
        .send(Event::GetClusterInfo { reply_tx })
        .await
        .is_err()
    {
        return Err(InternalError);
    }
    reply_rx.await.map(Json).map_err(|_| InternalError)
}

async fn handle_vote(
    State(app_state): State<AxumState>,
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
    State(app_state): State<AxumState>,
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
    State(app_state): State<AxumState>,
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

async fn handle_get_shards(
    State(app_state): State<AxumState>,
) -> Result<Json<serde_json::Value>, InternalError> {
    let state_lock = app_state.state.lock().unwrap();
    if let AppState::Config(ref config_state) = *state_lock {
        let shards = config_state.shard_map.get_all_shards();
        let ranges = config_state.shard_map.range_starts();
        let splits: Vec<_> = config_state
            .splits
            .values()
            .map(|r| {
                serde_json::json!({
                    "split_id": r.split_id, "source": r.source, "target": r.target,
                    "start": r.range.start, "end": r.range.end,
                    "decision": format!("{:?}", r.decision),
                })
            })
            .collect();
        Ok(Json(
            serde_json::json!({ "shards": shards, "ranges": ranges, "splits": splits }),
        ))
    } else {
        Err(InternalError)
    }
}
