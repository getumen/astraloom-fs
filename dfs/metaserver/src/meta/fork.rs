//! For the conformance tests: a store that can be copied, to go on from one
//! state in several ways.

use super::change::{Change, Changed};
use super::step::{Done, Step};
use super::*;
use raftstore::kv::{MemKv, MemView};

/// Requests to it are all different, and it has every path.
#[derive(Clone, Default)]
pub struct Fork {
    kv: Arc<MemKv>,
    requests: u64,
}

impl Fork {
    pub fn view(&self) -> MemView {
        self.kv.now()
    }

    pub fn write(&mut self, writes: WriteBatch) {
        let mut batch = WriteBatch::default();
        for (key, value) in self.view().scan(b"", None, usize::MAX).unwrap() {
            batch.put(key, value);
        }
        self.kv = Arc::default();
        self.kv.apply(batch);
        self.kv.apply(writes);
    }

    /// Puts a file there that nobody wrote.
    pub fn put(&mut self, file: &FileMetadata) {
        let mut batch = WriteBatch::default();
        batch.put(key(&file.path, kind::FILE, b""), file.encode_to_vec());
        self.write(batch);
    }

    /// Does a step, as the leader of its range.
    pub fn step(&mut self, step: Step, now_ms: u64) -> Done {
        let (batch, done) = step.evaluate(&self.view(), now_ms).unwrap();
        self.write(batch);
        done
    }

    pub fn change(&mut self, path: &str, change: Change, now_ms: u64) -> Changed {
        let path = path.to_string();
        match self.step(Step::Change { path, change }, now_ms) {
            Done::Changed(changed) => changed,
            other => panic!("{other:?}"),
        }
    }

    /// A new request of a client.
    pub fn request(&mut self, path: &str, op: Op, now_ms: u64) -> Answer {
        self.requests += 1;
        self.attempt(path, self.id(), op, now_ms)
    }

    /// Of the last request.
    pub fn id(&self) -> RequestId {
        RequestId {
            client: "c".into(),
            stamp: self.requests,
        }
    }

    pub fn attempt(&mut self, path: &str, id: RequestId, op: Op, now_ms: u64) -> Answer {
        let path = path.to_string();
        match self.step(Step::Request { path, id, op }, now_ms) {
            Done::Answer(answer) => answer,
            other => panic!("{other:?}"),
        }
    }

    /// Stages a replicated write of one block, both called `name`.
    pub fn stage(&mut self, path: &str, name: &str, servers: &[&str], now_ms: u64) {
        let create = Op::Create {
            writer_id: name.into(),
            ec: (0, 0),
            precondition: None,
        };
        self.request(path, create, now_ms).unwrap();
        let allocate = Op::Allocate {
            writer_id: name.into(),
            block_id: name.into(),
            locations: servers.iter().map(|s| s.to_string()).collect(),
        };
        self.request(path, allocate, now_ms).unwrap();
    }

    pub fn file(&self, path: &str) -> Option<FileMetadata> {
        Reader(&self.view()).file(path).unwrap()
    }
}

/// What a client says of the one block of a write (`Fork::stage`), which has
/// the copies on `servers`.
pub fn reports(name: &str, servers: &[&str]) -> Vec<BlockReport> {
    vec![BlockReport {
        block_id: name.into(),
        blake3: vec![1; 32],
        shard_blake3: vec![],
        actual_size: 1,
        locations: servers.iter().map(|s| s.to_string()).collect(),
    }]
}

pub fn complete(name: &str, servers: &[&str]) -> Op {
    Op::Complete {
        writer_id: name.into(),
        size: 1,
        etag_md5: name.into(),
        created_at_ms: 1,
        blocks: reports(name, servers),
        precondition: None,
        attributes: Default::default(),
    }
}

/// `items` in every order.
pub fn orders(items: &[String]) -> Vec<Vec<String>> {
    if items.is_empty() {
        return vec![vec![]];
    }
    (0..items.len())
        .flat_map(|i| {
            let mut rest = items.to_vec();
            let first = rest.remove(i);
            orders(&rest).into_iter().map(move |mut order| {
                order.insert(0, first.clone());
                order
            })
        })
        .collect()
}
