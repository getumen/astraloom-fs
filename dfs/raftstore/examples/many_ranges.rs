//! Three nodes in this process, connected in memory, with many ranges each:
//! how much CPU they take while nothing happens, and how many small writes
//! they take a second.
//!
//! cargo run --release -p raftstore --example many_ranges -- 1000

use raftstore::kv::{Kv, KvError, WriteBatch};
use raftstore::multi::node::{MultiNode, Transport};
use raftstore::multi::{MultiRaft, RangeMessage};
use raftstore::range_disk::Bounds;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

static NODES: OnceLock<Vec<MultiNode>> = OnceLock::new();
static SENT: AtomicU64 = AtomicU64::new(0);

struct Memory;

impl Transport for Memory {
    fn send(&self, message: RangeMessage) {
        SENT.fetch_add(1, Ordering::Relaxed);
        if let Some(nodes) = NODES.get() {
            nodes[message.to - 1].receive(vec![message]);
        }
    }
}

/// CPU time of this process.
fn cpu() -> Duration {
    let stat = std::fs::read_to_string("/proc/self/stat").expect("Linux /proc");
    let fields: Vec<&str> = stat.rsplit(") ").next().unwrap().split(' ').collect();
    let ticks: u64 = fields[11].parse::<u64>().unwrap() + fields[12].parse::<u64>().unwrap();
    Duration::from_millis(ticks * 10)
}

fn key(range: u64, rest: &str) -> Vec<u8> {
    format!("{range:08}/{rest}").into_bytes()
}

#[tokio::main]
async fn main() {
    let ranges: u64 = std::env::args().nth(1).map_or(1000, |a| a.parse().unwrap());
    let dir = tempfile::tempdir_in(".").unwrap();
    let nodes = (1..=3).map(|n| {
        let db = rocksdb::DB::open_default(dir.path().join(n.to_string())).unwrap();
        let mut raft = MultiRaft::new(n, Arc::new(db), n as u64);
        for r in 1..=ranges {
            let bounds = Bounds {
                start: if r == 1 { vec![] } else { key(r, "") },
                end: (r < ranges).then(|| key(r + 1, "")),
            };
            raft.open(r, bounds, &[1, 2, 3]).unwrap();
        }
        MultiNode::start(raft, Memory).unwrap()
    });
    NODES.set(nodes.collect()).ok().unwrap();
    let nodes = NODES.get().unwrap();

    let start = Instant::now();
    loop {
        let mut led = 0;
        for node in nodes {
            led += node
                .status()
                .await
                .unwrap()
                .iter()
                .filter(|s| s.leads)
                .count();
        }
        if led as u64 == ranges {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    println!("{ranges} ranges have leaders after {:?}", start.elapsed());
    tokio::time::sleep(Duration::from_secs(10)).await;

    let (cpu0, sent0) = (cpu(), SENT.load(Ordering::Relaxed));
    tokio::time::sleep(Duration::from_secs(20)).await;
    println!(
        "idle: {:.1}% of a core for the three nodes, {} messages/s",
        (cpu() - cpu0).as_secs_f64() / 20.0 * 100.0,
        (SENT.load(Ordering::Relaxed) - sent0) / 20
    );

    for writers in [1u64, 64, 1024] {
        let done = Arc::new(AtomicU64::new(0));
        let until = Instant::now() + Duration::from_secs(5);
        let tasks: Vec<_> = (0..writers)
            .map(|w| {
                let done = done.clone();
                tokio::spawn(async move {
                    let k = key(w % ranges + 1, &w.to_string());
                    let mut at = 0;
                    while Instant::now() < until {
                        let write = async {
                            let (_, basis) = nodes[at].view(std::slice::from_ref(&k)).await?;
                            let mut batch = WriteBatch::default();
                            batch.put(k.clone(), vec![0; 200]);
                            nodes[at].write(basis, batch).await
                        };
                        match write.await {
                            Ok(()) => {
                                done.fetch_add(1, Ordering::Relaxed);
                            }
                            Err(KvError::NotLeader(_)) => at = (at + 1) % 3,
                            Err(_) => tokio::time::sleep(Duration::from_millis(5)).await,
                        }
                    }
                })
            })
            .collect();
        for task in tasks {
            task.await.unwrap();
        }
        let n = done.load(Ordering::Relaxed);
        println!(
            "{writers} writers: {} writes/s, {:.1} ms each",
            n / 5,
            5_000.0 * writers as f64 / n.max(1) as f64
        );
    }
}
