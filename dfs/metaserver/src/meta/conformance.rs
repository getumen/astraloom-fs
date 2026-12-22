//! Checks `evaluate` and `expire` against formal/tla/RequestRecord.tla
//! (RequestRecord.cfg): two puts and a delete of one path, whose attempts
//! arrive however late, while the floor rises and the path moves to another
//! range. Stamps, clocks and floors are arbitrary.
//!
//! An attempt of a put is a CompleteFile, whose staged write is made for each
//! evaluation: what is modelled is publishing. That an evaluated batch is
//! applied or lost, and the move, are the test's own steps; raftstore's
//! tests check those. `expire` deletes several records at once; the test
//! deletes them one by one, as the model does.
//!
//! The test explores every reachable state, checks AppliedOnce and
//! OwnGeneration, and must reach as many states as TLC.

use super::*;
use raftstore::kv::MemKv;
use std::collections::BTreeSet;

const REQUESTS: [&str; 3] = ["p1", "p2", "d1"];
const MAX_STAMP: u64 = 3;
const MAX_MOVES: usize = 1;
/// Distinct states TLC finds for RequestRecord.cfg.
const TLC_STATES: usize = 63_412;
const PATH: &str = "/f";

type Pairs = Vec<(Key, Vec<u8>)>;

/// Request, execution and generation of a version.
type Version = (usize, u32, u64);

#[derive(Clone)]
struct World {
    store: Pairs,
    floor: u64,
    stamp: [u64; 3],
    /// Evaluated, not yet applied: the request, a put's generation, the batch.
    pend: Option<(usize, u64, WriteBatch)>,
    done: [u32; 3],
    used: BTreeSet<Version>,
    moves: usize,
}

#[derive(PartialEq, Eq, Hash)]
struct StateKey {
    floor: u64,
    stamp: [u64; 3],
    file: u64,
    grave: u64,
    records: [bool; 3],
    pend: Option<(usize, u64)>,
    done: [u32; 3],
    used: BTreeSet<Version>,
    moves: usize,
}

impl World {
    fn new() -> Self {
        World {
            store: vec![],
            floor: 0,
            stamp: [0; 3],
            pend: None,
            done: [0; 3],
            used: BTreeSet::new(),
            moves: 0,
        }
    }

    fn id(&self, r: usize) -> RequestId {
        RequestId {
            client: REQUESTS[r].into(),
            stamp: self.stamp[r],
        }
    }

    fn kv(&self) -> MemKv {
        let kv = MemKv::default();
        let mut batch = WriteBatch::default();
        for (k, v) in &self.store {
            batch.put(k.clone(), v.clone());
        }
        kv.apply(batch);
        kv.raise_floor(self.floor);
        kv
    }

    fn write(&mut self, batch: WriteBatch) {
        let kv = self.kv();
        kv.apply(batch);
        self.store = kv.now().scan(b"", None, usize::MAX).unwrap();
    }

    /// An attempt of `r` by a leader whose clock shows `clock`. None if it
    /// is not to be executed.
    fn evaluate(&self, r: usize, clock: u64) -> Option<World> {
        let kv = self.kv();
        let writer_id = format!("w{r}");
        let op = if r < 2 {
            let staged = FileMetadata {
                path: PATH.into(),
                writer_id: writer_id.clone(),
                ..Default::default()
            };
            let mut batch = WriteBatch::default();
            let at = key(PATH, kind::STAGED, writer_id.as_bytes());
            batch.put(at, staged.encode_to_vec());
            kv.apply(batch);
            Op::Complete {
                writer_id,
                size: 0,
                etag_md5: REQUESTS[r].into(),
                created_at_ms: 0,
                blocks: vec![],
                precondition: None,
                attributes: HashMap::new(),
            }
        } else {
            Op::Delete
        };
        let (batch, answer) = evaluate(&kv.now(), PATH, &self.id(r), op, clock).unwrap();
        if batch.is_empty() {
            return None;
        }
        let generation = match answer {
            Ok(Reply::Version(version)) => version.generation,
            _ => 0,
        };
        let mut w = self.clone();
        w.pend = Some((r, generation, batch));
        Some(w)
    }

    fn apply(&self) -> World {
        let mut w = self.clone();
        let (r, generation, batch) = w.pend.take().unwrap();
        w.write(batch);
        w.done[r] += 1;
        if generation != 0 {
            w.used.insert((r, w.done[r], generation));
        }
        w
    }

    fn key(&self) -> StateKey {
        let view = self.kv().now();
        let reader = Reader(&view);
        let file = reader.file(PATH).unwrap();
        let grave = reader.record(&key(PATH, kind::GRAVE, b"")).unwrap();
        StateKey {
            floor: self.floor,
            stamp: self.stamp,
            file: file.map_or(0, |f| f.generation),
            grave: grave.unwrap_or(0),
            records: [0, 1, 2].map(|r| view.get(&self.id(r).key(PATH)).unwrap().is_some()),
            pend: self.pend.as_ref().map(|p| (p.0, p.1)),
            done: self.done,
            used: self.used.clone(),
            moves: self.moves,
        }
    }

    fn steps(&self) -> Vec<World> {
        let mut out = Vec::new();
        for r in (0..3).filter(|r| self.stamp[*r] == 0) {
            for stamp in 1..=MAX_STAMP {
                let mut w = self.clone();
                w.stamp[r] = stamp;
                out.push(w);
            }
        }
        for floor in self.floor + 1..=MAX_STAMP {
            let mut w = self.clone();
            w.floor = floor;
            out.push(w);
        }
        if self.moves < MAX_MOVES {
            let mut w = self.clone();
            w.moves += 1;
            w.pend = None;
            out.push(w);
        }
        if self.pend.is_some() {
            out.push(self.apply());
            let mut w = self.clone();
            w.pend = None;
            out.push(w);
            return out; // the rest needs the latch
        }
        for r in (0..3).filter(|r| self.stamp[*r] != 0) {
            out.extend((0..=MAX_STAMP).filter_map(|clock| self.evaluate(r, clock)));
        }
        for op in expire(&self.kv().now(), PATH).unwrap().ops {
            let mut w = self.clone();
            w.write(WriteBatch { ops: vec![op] });
            out.push(w);
        }
        out
    }

    fn check(&self) {
        let once = self.done.iter().all(|n| *n <= 1);
        assert!(once, "AppliedOnce: {:?}", self.done);
        let generations: BTreeSet<u64> = self.used.iter().map(|u| u.2).collect();
        let own = generations.len() == self.used.len();
        assert!(own, "OwnGeneration: {:?}", self.used);
    }
}

#[test]
fn requests_are_executed_once_and_generations_are_not_reused() {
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
