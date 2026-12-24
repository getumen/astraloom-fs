//! Steps on three nodes with real Raft groups and real clocks, in one process,
//! which hand steps to each other over HTTP:
//! files are renamed to and fro between two ranges while nodes are cut off in
//! turn. The rules are checked by the models; this checks that steps get to
//! the right node, and may be repeated.

use super::*;
use raftstore::multi::node::{MultiNode, Transport};
use raftstore::multi::{MultiRaft, RangeMessage};
use raftstore::range_disk::Bounds;
use std::collections::{HashMap, HashSet};
use std::sync::Mutex;

type Net = Arc<Network>;

/// Who can be reached. A node that is cut off neither sends nor receives.
#[derive(Default)]
struct Network {
    nodes: Mutex<HashMap<NodeId, MultiNode>>,
    cut: Mutex<HashSet<NodeId>>,
    forwarded: Mutex<usize>,
}

impl Network {
    fn connects(&self, a: NodeId, b: NodeId) -> bool {
        let cut = self.cut.lock().unwrap();
        !cut.contains(&a) && !cut.contains(&b)
    }
}

struct Wire(Net);

impl Transport for Wire {
    fn send(&self, message: RangeMessage) {
        if self.0.connects(message.from, message.to) {
            let to = self.0.nodes.lock().unwrap().get(&message.to).cloned();
            if let Some(to) = to {
                to.receive(vec![message]);
            }
        }
    }
}

struct Calls {
    net: Net,
    me: NodeId,
    http: http::HttpPeers,
}

impl Peers for Calls {
    async fn send(&self, to: NodeId, step: &Step) -> std::result::Result<Done, KvError> {
        let lost = || KvError::Other("the network failed".to_string());
        if !self.net.connects(self.me, to) {
            return Err(lost());
        }
        let done = self.http.send(to, step).await?;
        *self.net.forwarded.lock().unwrap() += 1;
        // The step may be done, and the answer not arrive.
        if !self.net.connects(self.me, to) {
            return Err(lost());
        }
        Ok(done)
    }
}

type Node = Router<MultiNode, Calls>;

/// Serves the steps of a node over HTTP, from now on until the test ends.
async fn listen(
    local: Local<MultiNode>,
    contacts: Arc<Contacts>,
    listener: tokio::net::TcpListener,
) {
    use axum::{body::Bytes, extract::State, routing::post, Router as Routes};
    type Here = (Local<MultiNode>, Arc<Contacts>);
    let serve = |State((local, contacts)): State<Here>, body: Bytes| async move {
        http::serve(&local, &contacts, &body).await.unwrap()
    };
    let app = Routes::new().route("/raft/step", post(serve));
    let app = app.with_state((local, contacts));
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
}

async fn cluster(dir: &std::path::Path) -> (Net, Vec<Arc<Node>>) {
    let net = Net::default();
    let mut routers = Vec::new();
    let mut listeners = Vec::new();
    let mut urls = std::collections::BTreeMap::new();
    for me in 1..=3 {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        urls.insert(me, format!("http://{}", listener.local_addr().unwrap()));
        listeners.push(listener);
    }
    for (me, listener) in (1..=3).zip(listeners) {
        let db = Arc::new(rocksdb::DB::open_default(dir.join(me.to_string())).unwrap());
        let mut raft = MultiRaft::new(me, db, me as u64);
        let all = Bounds {
            start: vec![],
            end: None,
        };
        raft.open(1, all, &[1, 2, 3]).unwrap();
        let node = MultiNode::start(raft, Wire(net.clone())).unwrap();
        let local = Local::new(Arc::new(node.clone()));
        net.nodes.lock().unwrap().insert(me, node);
        let contacts = Arc::new(Contacts::new(me, urls.clone(), |_, _| {}));
        listen(local.clone(), contacts.clone(), listener).await;
        routers.push(Arc::new(Router {
            local,
            me,
            contacts: contacts.clone(),
            peers: Calls {
                net: net.clone(),
                me,
                http: http::HttpPeers::new(reqwest::Client::new(), contacts),
            },
            patience: Duration::from_secs(2),
        }));
    }
    (net, routers)
}

async fn leaders(net: &Net) -> HashMap<u64, NodeId> {
    let nodes = net.nodes.lock().unwrap().clone();
    let mut leaders = HashMap::new();
    for (n, node) in nodes {
        for range in node.status().await.unwrap() {
            if range.leads {
                leaders.insert(range.descriptor.range, n);
            }
        }
    }
    leaders
}

fn id(client: &str, stamp: u64) -> RequestId {
    RequestId {
        client: client.to_string(),
        stamp,
    }
}

/// Repeats `attempt` at one node after the other until it has an outcome.
async fn insist<T, F>(nodes: &[Arc<Node>], attempt: impl Fn(Arc<Node>) -> F) -> T
where
    F: Future<Output = std::result::Result<T, KvError>>,
{
    let deadline = Instant::now() + Duration::from_secs(60);
    for node in nodes.iter().cycle() {
        match attempt(node.clone()).await {
            Ok(done) => return done,
            Err(e) => assert!(Instant::now() < deadline, "{e:?}"),
        }
    }
    unreachable!("there are nodes")
}

async fn create(nodes: &[Arc<Node>], path: &str) {
    let writer_id = "w".to_string();
    let ops = [
        Op::Create {
            writer_id: writer_id.clone(),
            ec: (0, 0),
            precondition: None,
        },
        Op::Complete {
            writer_id,
            size: 0,
            etag_md5: path.to_string(),
            created_at_ms: 0,
            blocks: vec![],
            precondition: None,
            attributes: Default::default(),
        },
    ];
    for (i, op) in ops.into_iter().enumerate() {
        let (path, id) = (path.to_string(), id(path, i as u64 + 1));
        let step = Step::Request { path, id, op };
        let run = |node: Arc<Node>| {
            let step = step.clone();
            async move { answer(node.run(step).await?) }
        };
        insist(nodes, run).await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn files_are_renamed_between_ranges_from_any_node_while_nodes_fail() {
    const FILES: usize = 4;
    let dir = tempfile::tempdir().unwrap();
    let (net, nodes) = cluster(dir.path()).await;
    for i in 0..FILES {
        create(&nodes, &format!("/a/{i}")).await;
    }
    let split = |node: Arc<Node>| async move { node.local.kv.split(b"/m".to_vec(), 2).await };
    insist(&nodes, split).await;

    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let workers = (0..FILES).map(|i| {
        let (mut nodes, stop) = (nodes.clone(), stop.clone());
        nodes.rotate_left(i % 3);
        tokio::spawn(async move {
            let mut renames = 0;
            while !stop.load(std::sync::atomic::Ordering::SeqCst) {
                let sides = [format!("/a/{i}"), format!("/z/{i}")];
                let (from, to) = (&sides[renames % 2], &sides[1 - renames % 2]);
                let id = id(&format!("worker{i}"), renames as u64 + 1);
                let attempt = |node: Arc<Node>| {
                    let id = &id;
                    async move { rename::rename(&*node, from, to, id).await }
                };
                let answer = insist(&nodes, attempt).await;
                assert!(answer.is_ok(), "{from} to {to}: {answer:?}");
                renames += 1;
                nodes.rotate_left(1);
            }
            renames
        })
    });
    let workers: Vec<_> = workers.collect();
    // Cut nodes off, until two nodes have led the two ranges for a while, too.
    let mut apart = false;
    for round in 0..12 {
        let leaders_now = leaders(&net).await;
        apart |= leaders_now.len() == 2 && leaders_now[&1] != leaders_now[&2];
        if apart && round >= 5 {
            break;
        }
        let victim = leaders_now.get(&(1 + round % 2)).copied().unwrap_or(1);
        net.cut.lock().unwrap().insert(victim);
        tokio::time::sleep(Duration::from_millis(2500)).await;
        net.cut.lock().unwrap().clear();
        tokio::time::sleep(Duration::from_millis(1000)).await;
    }
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(apart, "one node led both ranges all the time");
    let mut expected = Vec::new();
    for (i, worker) in workers.into_iter().enumerate() {
        let renames = worker.await.unwrap();
        assert!(renames > 10, "worker {i} did only {renames}");
        expected.push((
            format!("/{}/{i}", ["a", "z"][renames % 2]),
            format!("/a/{i}"),
        ));
    }
    expected.sort();
    let forwarded = *net.forwarded.lock().unwrap();
    assert!(forwarded > 10, "{forwarded} steps went to another node");
    for node in &nodes {
        let files = insist(&nodes[..], |_| super::list(&**node, "/", "", 99)).await;
        let found: Vec<_> = files.into_iter().map(|f| (f.path, f.etag_md5)).collect();
        assert_eq!(found, expected, "from node {}", node.me);
    }
}
