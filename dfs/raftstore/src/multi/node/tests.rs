//! Three nodes on this machine, over HTTP and on a real clock. The
//! simulation (simulation.rs) covers the faults; this covers what it leaves
//! out: the thread, the transport, encoding and routing by key.

use super::*;
use crate::kv::{update, Latches, View};
use crate::range_disk::Bounds;
use axum::{body::Bytes, extract::State, routing::post, Router};
use rocksdb::DB;
use std::sync::Mutex;

type Slot = Arc<Mutex<Option<MultiNode>>>;

struct Cluster {
    dir: tempfile::TempDir,
    urls: HashMap<NodeId, String>,
    /// What each node's server hands messages to; None while it is down.
    slots: HashMap<NodeId, Slot>,
}

impl Cluster {
    async fn new() -> Self {
        let mut cluster = Cluster {
            dir: tempfile::tempdir().unwrap(),
            urls: HashMap::new(),
            slots: HashMap::new(),
        };
        for n in 1..=3 {
            let slot = Slot::default();
            let app = Router::new()
                .route(
                    "/raft/ranges",
                    post(|State(slot): State<Slot>, body: Bytes| async move {
                        if let Some(node) = &*slot.lock().unwrap() {
                            let (from, messages) = decode_messages(&body).unwrap();
                            assert!(from.starts_with("http://127.0.0.1:"));
                            node.receive(messages);
                        }
                    }),
                )
                .with_state(slot.clone());
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            cluster.urls.insert(n, url);
            cluster.slots.insert(n, slot);
        }
        for n in 1..=3 {
            cluster.start(n);
        }
        cluster
    }

    fn start(&self, n: NodeId) {
        let db = DB::open_default(self.dir.path().join(n.to_string())).unwrap();
        let mut raft = MultiRaft::new(n, Arc::new(db), n as u64);
        let all = Bounds {
            start: vec![],
            end: None,
        };
        raft.open(1, all, &[1, 2, 3]).unwrap();
        raft.open_others().unwrap();
        let transport = HttpTransport::new(reqwest::Client::new(), self.urls[&n].clone());
        for (other, url) in &self.urls {
            transport.set_url(*other, url.clone());
        }
        let node = MultiNode::start(raft, transport).unwrap();
        *self.slots[&n].lock().unwrap() = Some(node);
    }

    fn stop(&self, n: NodeId) {
        let node = self.slots[&n].lock().unwrap().take();
        drop(node);
    }

    fn nodes(&self) -> Vec<Arc<MultiNode>> {
        let node = |slot: &Slot| slot.lock().unwrap().clone().map(Arc::new);
        self.slots.values().filter_map(node).collect()
    }
}

/// Raises the counter `key` from `to - 1` to `to`, at whichever node leads its
/// range. A change of leader, which a busy machine can cause, may leave the
/// outcome unknown: only then may the counter be at `to` already.
async fn count(cluster: &Cluster, latches: &Latches, key: &str, to: u32) {
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut unknown = false;
    loop {
        for node in cluster.nodes() {
            let name = key.as_bytes().to_vec();
            let done = update(
                &node,
                latches,
                vec![name.clone()],
                move |view: &DiskView| {
                    let old = view
                        .get(&name)?
                        .map_or(0, |v| u32::from_be_bytes(v.try_into().unwrap()));
                    let mut batch = WriteBatch::default();
                    if old + 1 == to {
                        batch.put(name, to.to_be_bytes());
                    }
                    Ok((batch, old))
                },
            )
            .await;
            match done {
                Ok(old) => {
                    let right = old + 1 == to || (unknown && old == to);
                    assert!(right, "{key} was {old} before {to}");
                    return;
                }
                Err(KvError::Unknown) => unknown = true,
                Err(KvError::NotLeader(_) | KvError::RangeChanged) => {}
                Err(e) => panic!("{key} to {to}: {e:?}"),
            }
        }
        assert!(Instant::now() < deadline, "no leader for {key}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Splits the range that has `at`, until one of the nodes shows the new one.
async fn split(cluster: &Cluster, at: &[u8], right: RangeId) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        for node in cluster.nodes() {
            let _ = node.split(at.to_vec(), right).await;
            if let Ok((view, _)) = node.view(&[at.to_vec()]).await {
                if view.descriptor().range == right {
                    return;
                }
            }
        }
        assert!(Instant::now() < deadline, "no split");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn three_nodes_over_http_serve_split_and_restart() {
    let cluster = Arc::new(Cluster::new().await);
    let latches = Latches::default();
    for i in 1..=5 {
        count(&cluster, &latches, "a", i).await;
        count(&cluster, &latches, "z", i).await;
    }

    // A split while both sides are written.
    let writers: Vec<_> = ["a", "z"]
        .into_iter()
        .map(|key| {
            let (cluster, latches) = (cluster.clone(), latches.clone());
            tokio::spawn(async move {
                for i in 6..=60 {
                    count(&cluster, &latches, key, i).await;
                }
            })
        })
        .collect();
    split(&cluster, b"m", 2).await;
    for writer in writers {
        writer.await.unwrap();
    }
    // Keys of two ranges are not one request. (A node that has not split yet
    // does not lead.)
    for node in cluster.nodes() {
        let keys = [b"a".to_vec(), b"z".to_vec()];
        let refused = node.view(&keys).await.err();
        assert!(matches!(
            refused,
            Some(KvError::RangeChanged | KvError::NotLeader(_))
        ));
    }

    // One node down: the others go on. It catches up when it is back.
    cluster.stop(2);
    for i in 61..=70 {
        count(&cluster, &latches, "a", i).await;
        count(&cluster, &latches, "z", i).await;
    }
    cluster.start(2);
    cluster.stop(3);
    for i in 71..=80 {
        count(&cluster, &latches, "a", i).await;
        count(&cluster, &latches, "z", i).await;
    }
    cluster.start(3);
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let mut all = Vec::new();
        for node in cluster.nodes() {
            let status = node.status().await.unwrap();
            all.push(
                status
                    .into_iter()
                    .map(|s| (s.descriptor.range, s.descriptor.bounds, s.applied))
                    .collect::<Vec<_>>(),
            );
        }
        if all[0].len() == 2 && all.windows(2).all(|w| w[0] == w[1]) {
            break;
        }
        assert!(Instant::now() < deadline, "{all:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

struct Faulty;

impl Transport for Faulty {
    fn send(&self, _: RangeMessage) {
        panic!("as the test wants");
    }
}

#[tokio::test]
async fn a_node_that_a_fault_stops_is_seen_to_have_ended() {
    let start = |members: &[NodeId]| {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open_default(dir.path()).unwrap();
        let mut raft = MultiRaft::new(1, Arc::new(db), 1);
        let all = Bounds {
            start: vec![],
            end: None,
        };
        raft.open(1, all, members).unwrap();
        (MultiNode::start(raft, Faulty).unwrap(), dir)
    };
    // Alone it has nobody to send to, and goes on.
    let (alone, _dir) = start(&[1]);
    // It asks the others for votes, which fails.
    let (faulty, _dir2) = start(&[1, 2, 3]);
    let long = Duration::from_secs(30);
    tokio::time::timeout(long, faulty.ended()).await.unwrap();
    assert!(faulty.status().await.is_err());
    let soon = Duration::from_millis(100);
    assert!(tokio::time::timeout(soon, alone.ended()).await.is_err());
    alone.status().await.unwrap();
}
