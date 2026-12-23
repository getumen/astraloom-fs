//! Checks the steps of deleting a bucket, and of writes to it, against
//! formal/tla/BucketClose.tla (BucketClose.cfg).
//!
//! Every step of the model is one of the real code on a store; what a writer
//! or a deleter remembers between its steps is the test's. The test explores
//! every reachable state, checks NoOrphans, and that a deletion can be ended
//! from any state, and must reach as many states as TLC.

use super::*;
use raftstore::kv::MemKv;
use std::collections::BTreeSet;

const MARKER: &str = "/b/.keep";
const OBJECTS: [&str; 2] = ["/b/1", "/b/2"];
const MAX_CLOSES: usize = 3;
/// Distinct states TLC finds for BucketClose.cfg.
const TLC_STATES: usize = 21_499;

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Writer {
    Idle,
    Staged,
    Ready,
    Done,
}

#[derive(Clone, PartialEq, Eq, Hash, Default)]
enum Deleter {
    #[default]
    Idle,
    /// The deletion, and the objects visited.
    Visit(usize, BTreeSet<usize>),
    /// The deletion, the objects visited, and that an object was found.
    Open(usize, BTreeSet<usize>),
}

fn whole() -> Closing {
    Closing {
        prefix: "/b/".into(),
        with: vec![],
    }
}

#[derive(Clone)]
struct World {
    store: Vec<(Key, Vec<u8>)>,
    /// The requests that closed the bucket, in order.
    closings: Vec<RequestId>,
    writers: [Writer; 2],
    deleters: [Deleter; 2],
    creates: usize,
    requests: u64,
}

type StateKey = (
    [bool; 2],
    usize,
    [(bool, bool); 2],
    [Writer; 2],
    [Deleter; 2],
    usize,
);

impl World {
    fn new() -> Self {
        let mut w = World {
            store: vec![],
            closings: vec![],
            writers: [Writer::Idle; 2],
            deleters: Default::default(),
            creates: 0,
            requests: 0,
        };
        w.create();
        w
    }

    fn kv(&self) -> MemKv {
        let kv = MemKv::default();
        let mut batch = WriteBatch::default();
        for (k, v) in &self.store {
            batch.put(k.clone(), v.clone());
        }
        kv.apply(batch);
        kv
    }

    fn write(&mut self, path: &str, batch: WriteBatch) {
        assert!(batch
            .ops
            .iter()
            .all(|(k, _)| k.starts_with(&path_key(path))));
        let kv = self.kv();
        kv.apply(batch);
        self.store = kv.now().scan(b"", None, usize::MAX).unwrap();
    }

    fn id(&mut self) -> RequestId {
        self.requests += 1;
        RequestId {
            client: "c".into(),
            stamp: self.requests,
        }
    }

    fn run(&mut self, path: &str, op: Op) -> Answer {
        let id = self.id();
        let (batch, answer) = evaluate(&self.kv().now(), path, &id, op, 0).unwrap();
        self.write(path, batch);
        answer
    }

    fn stage(&mut self, path: &str) {
        let op = Op::Create {
            writer_id: "w".into(),
            ec: (0, 0),
            precondition: None,
        };
        self.run(path, op).unwrap();
    }

    fn publish(&mut self, path: &str) -> Answer {
        let op = Op::Complete {
            writer_id: "w".into(),
            size: 0,
            etag_md5: String::new(),
            created_at_ms: 0,
            blocks: vec![],
            precondition: None,
            attributes: HashMap::new(),
        };
        self.run(path, op)
    }

    fn create(&mut self) {
        self.stage(MARKER);
        self.publish(MARKER).unwrap();
    }

    fn there(&self, path: &str) -> bool {
        Reader(&self.kv().now()).file(path).unwrap().is_some()
    }

    fn end(&mut self, closing: usize, object: Option<&str>) {
        let id = self.closings[closing - 1].clone();
        let (batch, _) = end(&self.kv().now(), MARKER, &id, object, 0).unwrap();
        self.write(MARKER, batch);
    }

    fn writer_steps(&self, w: usize, out: &mut Vec<World>) {
        let path = OBJECTS[w];
        let mut next = self.clone();
        next.writers[w] = match self.writers[w] {
            Writer::Idle => {
                next.stage(path);
                Writer::Staged
            }
            Writer::Staged if is_open(&self.kv().now(), MARKER).unwrap() => Writer::Ready,
            Writer::Staged => Writer::Done,
            Writer::Ready => {
                let _ = next.publish(path);
                Writer::Done
            }
            Writer::Done => return self.delete_object(path, out),
        };
        out.push(next);
        self.delete_object(path, out);
    }

    fn delete_object(&self, path: &str, out: &mut Vec<World>) {
        if self.there(path) {
            let mut next = self.clone();
            next.run(path, Op::Delete).unwrap();
            out.push(next);
        }
    }

    fn deleter_steps(&self, d: usize, out: &mut Vec<World>) {
        match &self.deleters[d] {
            Deleter::Idle => {
                let mut next = self.clone();
                let id = next.id();
                let (batch, closed) = close(&self.kv().now(), MARKER, &whole(), &id).unwrap();
                let Closed::Closing(id) = closed else {
                    assert!(!self.there(MARKER));
                    return;
                };
                if !batch.is_empty() {
                    if self.closings.len() == MAX_CLOSES {
                        return;
                    }
                    next.closings.push(id.clone());
                }
                next.write(MARKER, batch);
                assert_eq!(next.closings.last(), Some(&id), "joins the current one");
                next.deleters[d] = Deleter::Visit(next.closings.len(), BTreeSet::new());
                out.push(next);
            }
            Deleter::Visit(closing, visited) => {
                for w in (0..2).filter(|w| !visited.contains(w)) {
                    let mut next = self.clone();
                    let (batch, object) = visit(&self.kv().now(), OBJECTS[w], 0).unwrap();
                    next.write(OBJECTS[w], batch);
                    let mut visited = visited.clone();
                    next.deleters[d] = if object {
                        Deleter::Open(*closing, visited)
                    } else {
                        visited.insert(w);
                        Deleter::Visit(*closing, visited)
                    };
                    out.push(next);
                }
                if visited.len() == 2 {
                    let mut next = self.clone();
                    next.end(*closing, None);
                    next.deleters[d] = Deleter::Idle;
                    out.push(next);
                }
            }
            Deleter::Open(closing, _) => {
                let mut next = self.clone();
                next.end(*closing, Some("an object"));
                next.deleters[d] = Deleter::Idle;
                out.push(next);
            }
        }
    }

    fn steps(&self) -> Vec<World> {
        let mut out = Vec::new();
        for i in 0..2 {
            self.writer_steps(i, &mut out);
            self.deleter_steps(i, &mut out);
        }
        if !self.there(MARKER) && self.creates < 1 {
            let mut next = self.clone();
            next.create();
            next.creates += 1;
            out.push(next);
        }
        out
    }

    fn key(&self) -> StateKey {
        let view = self.kv().now();
        let staged = |p: &str| Reader(&view).staged(p, "w").unwrap().is_some();
        (
            [
                self.there(MARKER),
                closing(&view, MARKER).unwrap().is_some(),
            ],
            self.closings.len(),
            OBJECTS.map(|p| (self.there(p), staged(p))),
            self.writers,
            self.deleters.clone(),
            self.creates,
        )
    }

    fn check(&self) {
        let objects = OBJECTS.iter().any(|p| self.there(p));
        assert!(self.there(MARKER) || !objects, "NoOrphans");
        // A new deletion joins the one that is there, and can end it.
        if let Some((id, _)) = closing(&self.kv().now(), MARKER).unwrap() {
            let mut w = self.clone();
            let mut object = None;
            for path in OBJECTS {
                let (batch, found) = visit(&w.kv().now(), path, 0).unwrap();
                w.write(path, batch);
                object = object.or(found.then_some(path));
            }
            let (batch, answer) = end(&w.kv().now(), MARKER, &id, object, 0).unwrap();
            w.write(MARKER, batch);
            assert_eq!(answer.is_ok(), !objects, "Ends");
            assert_eq!(closing(&w.kv().now(), MARKER).unwrap(), None, "Ends");
        }
    }
}

#[test]
fn deleting_a_bucket_conforms_to_the_model() {
    let first = World::new();
    let mut seen = HashSet::from([first.key()]);
    let mut queue = vec![first];
    while let Some(world) = queue.pop() {
        for next in world.steps() {
            next.check();
            if seen.insert(next.key()) {
                queue.push(next);
            }
        }
    }
    assert_eq!(seen.len(), TLC_STATES);
}
