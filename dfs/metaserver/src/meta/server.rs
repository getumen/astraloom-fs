//! Runs a Master whose metadata is in ranges: the Raft groups, the keeper of
//! the blocks, the gRPC service, and the HTTP port that the Masters use among
//! themselves.

use super::contacts::Contacts;
use super::keeper::{Config, Keeper};
use super::placement::{Known, Node, Placement, REPLICAS};
use super::service::Service;
use super::step::{http, Done, Local, Router, Step};
use super::*;
use crate::dfs::master_service_server::MasterServiceServer;
use axum::{body::Bytes, extract::State, http::StatusCode, routing, Json};
use dfs_common::security::{ClusterTls, HttpAccess, Role};
use dfs_common::shutdown::spawn_vital;
use raftstore::multi::node::{decode_messages, HttpTransport, MultiNode};
use raftstore::multi::{MultiRaft, NodeId};
use raftstore::range_disk::Bounds;
use std::path::PathBuf;
use std::time::Duration;

const MAX_MESSAGE: usize = 100 * 1024 * 1024;

pub struct Args {
    pub id: NodeId,
    /// This node and others that it knows. Of a new cluster, all of them.
    pub nodes: HashMap<NodeId, String>,
    /// Whether this node comes to a cluster that is there, instead of being one
    /// of the first.
    pub joins: bool,
    /// What this node can be lost together with; empty if unknown.
    pub rack: String,
    /// Nodes that say nothing for this long lose their ranges.
    pub dead_ms: u64,
    pub grpc: std::net::SocketAddr,
    pub http: std::net::SocketAddr,
    /// The gRPC address that ChunkServers and clients reach this node at.
    pub advertise: String,
    pub storage: PathBuf,
    pub min_write_replicas: usize,
    /// See `Service::survive_rack_loss`.
    pub survive_rack_loss: bool,
    pub tls: ClusterTls,
    pub keeper: Config,
    pub drain: Duration,
}

type Steps = Router<MultiNode, http::HttpPeers>;

#[derive(Clone)]
struct Web {
    db: Arc<rocksdb::DB>,
    contacts: Arc<Contacts>,
    /// Once this node takes part.
    running: Arc<std::sync::OnceLock<Running>>,
}

struct Running {
    node: MultiNode,
    steps: Arc<Steps>,
    keeper: Arc<Keeper>,
}

impl Web {
    fn running(&self) -> std::result::Result<&Running, StatusCode> {
        self.running.get().ok_or(StatusCode::SERVICE_UNAVAILABLE)
    }
}

/// The replicas on this node's disk. The first range is not only there: its
/// first members are `args.nodes`, unless this node came later.
fn hosted(args: &Args, db: Arc<rocksdb::DB>) -> Result<MultiRaft> {
    let mut raft = MultiRaft::new(args.id, db, rand::random());
    let mut members: Vec<NodeId> = args.nodes.keys().copied().collect();
    members.sort();
    let all = Bounds {
        start: vec![],
        end: None,
    };
    if !args.joins {
        raft.open(1, all, &members)?;
    }
    raft.open_others()?;
    Ok(raft)
}

/// See `MultiRaft::recover_alone`. The node must not run: the database is
/// locked while it does.
pub fn recover_alone(args: &Args) -> Result<()> {
    let db = Arc::new(raftstore::open_db(args.storage.join("ranges"))?);
    anyhow::ensure!(
        !MultiRaft::is_empty(&db)?,
        "there is no metadata in {:?}",
        args.storage
    );
    let ranges = hosted(args, db)?.recover_alone()?;
    println!(
        "Node {} is now the only member of {} ranges. The disks of the others must never be used again.",
        args.id,
        ranges.len()
    );
    Ok(())
}

/// Where the others were when this node ran last, and `--peers`, which come
/// from the operator and count more.
fn contacts(
    args: &Args,
    db: &Arc<rocksdb::DB>,
    transport: &HttpTransport,
) -> Result<Arc<Contacts>> {
    let mut known = MultiRaft::contacts(db)?;
    known.extend(args.nodes.clone());
    known.remove(&args.id);
    // All at once: a power failure now must not leave less than there was.
    MultiRaft::set_contacts(db, &known)?;
    for (node, url) in &known {
        transport.set_url(*node, url.clone());
    }
    let (on_disk, transport) = (db.clone(), transport.clone());
    let contacts = Contacts::new(args.id, known, move |node, urls| {
        // Without it on disk this node may not find the others when it starts
        // again, but until then it can go on.
        if let Err(e) = MultiRaft::set_contacts(&on_disk, urls) {
            tracing::error!("The URLs of the other nodes are not on disk: {e:#}");
        }
        transport.set_url(node, urls[&node].clone());
    });
    Ok(Arc::new(contacts))
}

pub async fn run(args: Args) -> Result<()> {
    std::fs::create_dir_all(&args.storage)?;
    let db = Arc::new(raftstore::open_db(args.storage.join("ranges"))?);
    let disk = MultiRaft::disk_id(&db)?;
    let masters = {
        let on_disk = db.clone();
        let keep = move |cluster| MultiRaft::set_cluster(&on_disk, cluster);
        Arc::new(Known::new(MultiRaft::cluster(&db)?, keep))
    };
    let timeout = Duration::from_secs(10);
    let client = args.tls.http_client(Role::Master, timeout)?;
    let transport = HttpTransport::new(client.clone(), args.nodes[&args.id].clone());
    let contacts = contacts(&args, &db, &transport)?;
    let peers = http::HttpPeers::new(client.clone(), contacts.clone());
    let web = Web {
        db: db.clone(),
        contacts: contacts.clone(),
        running: Default::default(),
    };
    let app = axum::Router::new()
        .route("/health", routing::get(|| async { "OK" }))
        .route("/metrics", routing::get(metrics))
        .route("/raft/state", routing::get(state))
        .route("/raft/ranges", routing::post(messages))
        .route("/raft/step", routing::post(step))
        .route("/raft/ask", routing::post(ask))
        .route("/raft/meet", routing::post(meet))
        .layer(axum::extract::DefaultBodyLimit::max(MAX_MESSAGE))
        .with_state(web.clone());
    let (tls, addr) = (args.tls.clone(), args.http);
    // Without it this node is cut off from the others.
    spawn_vital("The HTTPS server", async move {
        tls.bind_https(addr, app, HttpAccess::MASTER).await
    });

    // With replicas on it, it is no new one, and this node may be needed for a
    // majority: it asks nobody.
    if MultiRaft::is_empty(&db)? {
        if args.joins {
            enter(&args, disk, &peers, &contacts).await?;
        } else {
            meet_all(&args, disk, &client).await?;
        }
    }
    let raft = hosted(&args, db)?;
    let node = MultiNode::start(raft, transport)?;
    {
        let node = node.clone();
        spawn_vital("The Raft node", async move { node.ended().await });
    }
    let local = Local::new(Arc::new(node.clone()));

    let steps = Arc::new(Steps {
        local,
        me: args.id,
        contacts: contacts.clone(),
        peers,
        patience: Duration::from_secs(5),
    });
    let keeper = Arc::new(Keeper::new(args.keeper));
    let running = Running {
        node: node.clone(),
        steps: steps.clone(),
        keeper: keeper.clone(),
    };
    let _ = web.running.set(running);
    {
        let (keeper, node, steps) = (keeper.clone(), node.clone(), steps.clone());
        spawn_vital("The keeper of blocks", async move {
            keeper.run(&node, &*steps, &steps.local.load).await
        });
    }
    let placement = Placement {
        id: args.id,
        url: args.nodes[&args.id].clone(),
        address: args.advertise.clone(),
        rack: args.rack.clone(),
        disk,
        every: Duration::from_secs(5),
        dead_ms: args.dead_ms,
        masters: masters.clone(),
    };
    {
        let (node, steps) = (node.clone(), steps.clone());
        spawn_vital("The placement of ranges", async move {
            placement.run(&node, &*steps, &contacts).await
        });
    }

    let service = Service {
        steps,
        node,
        keeper,
        node_id: args.id,
        address: args.advertise,
        masters,
        dead_ms: args.dead_ms,
        min_write_replicas: args.min_write_replicas,
        survive_rack_loss: args.survive_rack_loss,
    };
    args.tls.spawn_reloader();
    let incoming = args.tls.bind_grpc(args.grpc).await?;
    tracing::info!("Master {} serves ranges on {}", args.id, args.grpc);
    dfs_common::shutdown::run_until_shutdown(args.drain, |stop| {
        args.tls
            .grpc_server()
            .add_service(MasterServiceServer::new(service).max_decoding_message_size(MAX_MESSAGE))
            .serve_with_incoming_shutdown(incoming, stop)
    })
    .await?;
    Ok(())
}

/// A node with an empty disk may have lost another one, and have forgotten what
/// it voted and acknowledged. As one of the first members it takes part only
/// once all others have written down the number of its disk, and none has
/// another one for it (formal/tla/DiskId.tla). So all of them have to run when
/// a cluster begins.
async fn meet_all(args: &Args, disk: u64, client: &reqwest::Client) -> Result<()> {
    let mut left: Vec<NodeId> = args.nodes.keys().copied().collect();
    left.retain(|n| *n != args.id);
    while !left.is_empty() {
        let mut silent = Vec::new();
        for other in left {
            let url = format!("{}/raft/meet", args.nodes[&other]);
            let request = client.post(url).json(&(args.id, disk));
            let answer = match request.send().await.and_then(|r| r.error_for_status()) {
                Ok(response) => response.json::<bool>().await,
                Err(e) => Err(e),
            };
            match answer {
                Ok(true) => {}
                Ok(false) => anyhow::bail!(
                    "node {} had another disk, says node {other}; a node that lost its disk needs a new id",
                    args.id
                ),
                Err(e) => {
                    tracing::info!("Waiting for node {other}, to begin: {e}");
                    silent.push(other);
                }
            }
        }
        left = silent;
        if !left.is_empty() {
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }
    Ok(())
}

/// A node that comes to a cluster enters its list of nodes before it takes any
/// replica, and is refused if the list has its id with another disk. It then
/// reads the list, so that it knows all who came before it.
async fn enter(args: &Args, disk: u64, peers: &http::HttpPeers, contacts: &Contacts) -> Result<()> {
    let myself = Node {
        id: args.id,
        url: args.nodes[&args.id].clone(),
        address: args.advertise.clone(),
        listed: true,
        rack: args.rack.clone(),
        disk,
        at_ms: 0,
        draining: false,
        replicas: 0,
        leads: 0,
    };
    loop {
        for other in args.nodes.keys().filter(|n| **n != args.id) {
            let mut answer = peers.ask(*other, &Step::Alive(myself.clone())).await;
            if matches!(answer, Ok(Ok(Done::Yes(true)))) {
                answer = peers.ask(*other, &Step::Nodes).await;
            }
            match answer {
                Ok(Ok(Done::Nodes(Some(all)))) => {
                    contacts.read(&all.nodes);
                    return Ok(());
                }
                Ok(Ok(Done::Yes(false))) => anyhow::bail!(
                    "node {} had another disk; a node that lost its disk needs a new id",
                    args.id
                ),
                answer => tracing::info!("Waiting for the cluster, to join: {answer:?}"),
            }
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

async fn meet(
    State(web): State<Web>,
    Json((other, disk)): Json<(NodeId, u64)>,
) -> std::result::Result<Json<bool>, StatusCode> {
    MultiRaft::meet(&web.db, other, disk)
        .map(Json)
        .map_err(|e| {
            tracing::error!("Meeting node {other}: {e:#}");
            StatusCode::INTERNAL_SERVER_ERROR
        })
}

async fn messages(State(web): State<Web>, body: Bytes) -> StatusCode {
    let contacts = web.contacts.clone();
    let Ok(web) = web.running() else {
        return StatusCode::SERVICE_UNAVAILABLE;
    };
    match decode_messages(&body) {
        Ok((url, messages)) => {
            if let Some(first) = messages.first() {
                contacts.learn(first.from, &url);
            }
            web.node.receive(messages);
            StatusCode::OK
        }
        Err(e) => {
            tracing::warn!("{e:#}");
            StatusCode::BAD_REQUEST
        }
    }
}

async fn step(State(web): State<Web>, body: Bytes) -> std::result::Result<Vec<u8>, StatusCode> {
    http::serve(&web.running()?.steps.local, &web.contacts, &body)
        .await
        .map_err(|e| {
            tracing::warn!("{e:#}");
            StatusCode::BAD_REQUEST
        })
}

async fn ask(State(web): State<Web>, body: Bytes) -> std::result::Result<Vec<u8>, StatusCode> {
    http::serve(&*web.running()?.steps, &web.contacts, &body)
        .await
        .map_err(|e| {
            tracing::warn!("{e:#}");
            StatusCode::BAD_REQUEST
        })
}

/// The ranges that this node has a replica of.
async fn state(State(web): State<Web>) -> std::result::Result<Json<serde_json::Value>, StatusCode> {
    let status = web.running()?.node.status().await;
    let status = status.map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let text = |key: &[u8]| String::from_utf8_lossy(key).into_owned();
    let ranges = status.into_iter().map(|r| {
        serde_json::json!({
            "range": r.descriptor.range,
            "start": text(&r.descriptor.bounds.start),
            "end": r.descriptor.bounds.end.as_deref().map(text),
            "version": r.descriptor.version,
            "leads": r.leads,
            "applied": r.applied,
            "members": r.members,
        })
    });
    let ranges: Vec<_> = ranges.collect();
    Ok(Json(serde_json::json!({ "ranges": ranges })))
}

async fn metrics(State(web): State<Web>) -> std::result::Result<String, StatusCode> {
    let web = web.running()?;
    let status = web.node.status().await;
    let status = status.map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let led = status.iter().filter(|r| r.leads);
    let short = led.clone().filter(|r| r.members.len() < REPLICAS);
    let servers = {
        let state = web.keeper.state.lock().expect("Mutex poisoned");
        state.chunk_servers.len()
    };
    let found = web.keeper.found();
    let gauges = [
        ("ranges", "Ranges with a replica here", status.len()),
        (
            "ranges_led",
            "Ranges that this node leads",
            led.clone().count(),
        ),
        (
            "ranges_short",
            "Of those, the ones with fewer than three members",
            short.count(),
        ),
        ("chunk_servers", "ChunkServers that are alive", servers),
        ("blocks", "Blocks of the ranges led here", found.blocks),
        (
            "blocks_short",
            "Of those, the ones that lack copies or shards",
            found.short,
        ),
        (
            "blocks_lost",
            "Of those, the ones that cannot be read",
            found.lost,
        ),
    ];
    let gauge = |(name, help, value): (&str, &str, usize)| {
        let name = format!("dfs_master_{name}");
        format!("# HELP {name} {help}\n# TYPE {name} gauge\n{name} {value}\n")
    };
    Ok(gauges.into_iter().map(gauge).collect())
}
