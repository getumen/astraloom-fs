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
                            node.receive(decode_messages(&body).unwrap());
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
        let transport = HttpTransport::new(reqwest::Client::new(), self.urls.clone());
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

/// Adds 1 to the counter `key`, at whichever node leads its range. An outcome
/// that is not known is an error.
async fn add_one(cluster: &Cluster, latches: &Latches, key: &str) -> Result<u32, KvError> {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        for node in cluster.nodes() {
            let key = key.as_bytes().to_vec();
            let done = update(&node, latches, vec![key.clone()], move |view: &DiskView| {
                let old = view
                    .get(&key)?
                    .map(|v| u32::from_be_bytes(v.try_into().unwrap()));
                let new = old.unwrap_or(0) + 1;
                let mut batch = WriteBatch::default();
                batch.put(key, new.to_be_bytes());
                Ok((batch, new))
            })
            .await;
            match done {
                Err(KvError::NotLeader(_) | KvError::RangeChanged) => {}
                other => return other,
            }
        }
        assert!(Instant::now() < deadline, "no leader for {key}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn three_nodes_over_http_serve_split_and_restart() {
    let cluster = Arc::new(Cluster::new().await);
    let latches = Latches::default();
    for i in 1..=5 {
        assert_eq!(add_one(&cluster, &latches, "a").await, Ok(i));
        assert_eq!(add_one(&cluster, &latches, "z").await, Ok(i));
    }

    // A split while both sides are written.
    let writers: Vec<_> = ["a", "z"]
        .into_iter()
        .map(|key| {
            let (cluster, latches) = (cluster.clone(), latches.clone());
            tokio::spawn(async move {
                for i in 6..=60 {
                    assert_eq!(add_one(&cluster, &latches, key).await, Ok(i), "{key}");
                }
            })
        })
        .collect();
    let mut split = false;
    for node in cluster.nodes() {
        split |= node.split(b"m".to_vec(), 2).await.is_ok();
    }
    assert!(split);
    for writer in writers {
        writer.await.unwrap();
    }
    // Keys of two ranges are not one request.
    for node in cluster.nodes() {
        let keys = [b"a".to_vec(), b"z".to_vec()];
        assert!(matches!(node.view(&keys).await, Err(KvError::RangeChanged)));
    }

    // One node down: the others go on. It catches up when it is back.
    cluster.stop(2);
    for i in 61..=70 {
        assert_eq!(add_one(&cluster, &latches, "a").await, Ok(i));
        assert_eq!(add_one(&cluster, &latches, "z").await, Ok(i));
    }
    cluster.start(2);
    cluster.stop(3);
    for i in 71..=80 {
        assert_eq!(add_one(&cluster, &latches, "a").await, Ok(i));
        assert_eq!(add_one(&cluster, &latches, "z").await, Ok(i));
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
