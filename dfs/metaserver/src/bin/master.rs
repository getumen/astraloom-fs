use clap::Parser;
use dfs_common::security::{ClusterTls, Role, TlsArgs};
use dfs_metaserver::meta::{keeper, server, sweep};
use std::time::Duration;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

/// Keeps the metadata in ranges, each a Raft group (docs/multi_raft.md).
#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {
    #[arg(short, long, default_value = "127.0.0.1:50051")]
    addr: String,

    #[arg(long, default_value = "1")]
    id: usize,

    /// The other initial members of a new cluster, ID=URL, each URL the
    /// member's Raft endpoint (https://HOST:HTTP-PORT). With --new-node, some
    /// nodes of the running cluster.
    #[arg(long, value_delimiter = ',')]
    peers: Vec<String>,

    /// This node's Raft endpoint as its peers reach it
    /// (https://HOST:HTTP-PORT).
    #[arg(long)]
    raft_url: String,

    #[arg(long, default_value = "8080")]
    http_port: u16,

    /// The gRPC address (HOST:PORT) at which clients and ChunkServers reach
    /// this node, as the list of the Masters has it; `--addr` if not given.
    #[arg(long)]
    advertise_addr: Option<String>,

    #[arg(long, default_value = "/tmp/raft-logs")]
    storage_dir: String,

    /// The fewest ChunkServers that must have acknowledged each replicated
    /// block for a write to succeed; the healer adds the copies up to 3. With
    /// 1, losing one disk can lose an acknowledged write.
    #[arg(long, default_value = "2", value_parser = clap::value_parser!(u8).range(1..=3))]
    min_write_replicas: u8,

    /// Come to a cluster that is running, as an additional node or for one
    /// that is lost. A node that lost its disk needs a new --id.
    #[arg(long)]
    new_node: bool,

    /// A write needs copies in two racks, or, if it is erasure coded, enough
    /// shards outside of each. With racks for machines, and one Master on each
    /// of two, nothing that was acknowledged is lost with one of them; writes
    /// fail while one is down (docs/two_machines.md).
    #[arg(long)]
    survive_rack_loss: bool,

    /// Once: the other Masters are lost for good. Makes this one the only
    /// member of all ranges, and ends; it is then started as usual. Refused if
    /// they could have committed anything without this one. None of them may
    /// ever run again with its old disk.
    #[arg(long)]
    recover_alone: bool,

    /// The rack, or whatever else this Master can be lost together with. A
    /// range has its replicas in different ones if it can.
    #[arg(long, env = "RACK_ID", default_value = "")]
    rack_id: String,

    #[command(flatten)]
    tls: TlsArgs,

    #[command(flatten)]
    shutdown: dfs_common::shutdown::ShutdownArgs,
}

/// The variable `name`, or `default` if it is not set to a value of its kind.
fn set<T: std::str::FromStr>(name: &str, default: T) -> T {
    let value = std::env::var(name).ok().and_then(|v| v.parse().ok());
    value.unwrap_or(default)
}

fn seconds(name: &str, default: u64) -> Duration {
    Duration::from_secs(set(name, default))
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "master=debug,dfs_metaserver=debug,raftstore=debug".into()),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();

    let args = Args::parse();
    let tls = ClusterTls::load(&args.tls)?;
    tls.require_server_role(Role::Master)?;
    let advertise = args.advertise_addr.unwrap_or_else(|| args.addr.clone());
    tracing::info!("Master {} at {advertise}", args.id);

    let mut nodes = std::collections::HashMap::new();
    for peer in args.peers.iter().filter(|p| !p.is_empty()) {
        let (id, url) = peer
            .split_once('=')
            .ok_or_else(|| anyhow::anyhow!("--peers: {peer} is not ID=URL"))?;
        nodes.insert(id.parse()?, url.to_string());
    }
    nodes.insert(args.id, args.raft_url);
    let ms = |d: Duration| d.as_millis() as u64;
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
                upload_ms: ms(seconds("UPLOAD_TTL_SECS", 7 * 86400)),
                garbage_ms: ms(seconds("GC_GRACE_SECS", 3600)),
                keys: 1_000,
            },
            cold_ms: ms(seconds("COLD_THRESHOLD_SECS", 604800)),
            encode_ms: ms(seconds("EC_THRESHOLD_SECS", 2592000)),
            encoding: (set("EC_DATA_SHARDS", 6), set("EC_PARITY_SHARDS", 3)),
            split_bytes: set("RANGE_SPLIT_BYTES", 64 << 20),
            split_steps: set("RANGE_SPLIT_STEPS", 2_000),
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
