//! Checks the steps of a rename, and the writes and deletes of its paths,
//! against formal/tla/RenameLock.tla (RenameLock.cfg and
//! RenameLock-Opposite.cfg).
//!
//! The two paths are in stores of their own, each with a floor. Every step is
//! run by the real code on such a store; a step whose batch is empty is one
//! that the model does not have. What was handed from one step to the next is
//! kept, so that every step can come again and late. The ghosts of the model
//! (`final`, `placed`, `gone`) are filled in by the test.
//!
//! The test explores every reachable state, checks the model's invariants on
//! every step, and that a lock found in any state can be resolved, and must
//! reach as many states as TLC.

use super::*;
use raftstore::kv::MemKv;
use std::collections::{BTreeMap, BTreeSet};

const PATHS: [&str; 2] = ["a", "b"];
const TX: [&str; 2] = ["t1", "t2"];
const MAX_STAMP: u64 = 2;
/// Distinct states TLC finds for RenameLock.cfg and -Opposite.cfg.
const TLC_STATES: [usize; 2] = [11_252, 31_125];

#[derive(Clone, Default)]
struct World {
    opposite: bool,
    stores: [Vec<(Key, Vec<u8>)>; 2],
    floor: [u64; 2],
    stamp: [u64; 2],
    asked: [Option<Moving>; 2],
    /// By rename and whether it was accepted: the answer of the destination.
    told: BTreeMap<(usize, bool), Answer>,
    finals: BTreeSet<(usize, bool)>,
    placed: [u32; 2],
    gone: BTreeSet<String>,
    put: bool,
    del: bool,
    /// The holder that was found to be undecided, by rename that asked.
    undecided: [Option<RequestId>; 2],
    was: [bool; 2],
}

/// The model's variables.
#[derive(PartialEq, Eq, Hash)]
struct StateKey {
    file: [Option<String>; 2],
    lock: [Option<(usize, String)>; 2],
    floor: [u64; 2],
    stamp: [u64; 2],
    asked: [Option<String>; 2],
    decision: [Option<bool>; 2],
    told: Vec<(usize, bool)>,
    answer: [Option<bool>; 2],
    finals: BTreeSet<(usize, bool)>,
    placed: [u32; 2],
    gone: BTreeSet<String>,
    flags: (bool, bool),
    undecided: [bool; 2],
    was: [bool; 2],
}

impl World {
    fn new(opposite: bool) -> Self {
        let mut w = World {
            opposite,
            ..Default::default()
        };
        let file = version(0, "v1");
        let mut batch = WriteBatch::default();
        batch.put(key(PATHS[0], kind::FILE, b""), file.encode_to_vec());
        w.write(0, batch);
        w
    }

    fn src(&self, t: usize) -> usize {
        usize::from(self.opposite && t == 1)
    }

    fn dst(&self, t: usize) -> usize {
        1 - self.src(t)
    }

    fn id(&self, t: usize) -> RequestId {
        RequestId {
            client: TX[t].into(),
            stamp: self.stamp[t],
        }
    }

    fn kv(&self, p: usize) -> MemKv {
        let kv = MemKv::default();
        let mut batch = WriteBatch::default();
        for (k, v) in &self.stores[p] {
            batch.put(k.clone(), v.clone());
        }
        kv.apply(batch);
        kv.raise_floor(self.floor[p]);
        kv
    }

    fn write(&mut self, p: usize, batch: WriteBatch) {
        assert!(batch
            .ops
            .iter()
            .all(|(k, _)| k.starts_with(&path_key(PATHS[p]))));
        let kv = self.kv(p);
        kv.apply(batch);
        self.stores[p] = kv.now().scan(b"", None, usize::MAX).unwrap();
    }

    fn file(&self, p: usize) -> Option<String> {
        let file = Reader(&self.kv(p).now()).file(PATHS[p]).unwrap();
        file.map(|f| {
            assert_eq!(f.path, PATHS[p]);
            f.etag_md5
        })
    }

    fn lock(&self, p: usize) -> Option<(usize, String)> {
        let view = self.kv(p).now();
        let held = (0..2).filter(|t| self.stamp[*t] != 0).filter_map(|t| {
            let moving = moving(&view, PATHS[p], &self.id(t)).unwrap()?;
            Some((t, moving.file.etag_md5))
        });
        let held: Vec<_> = held.collect();
        assert!(held.len() <= 1, "two locks");
        assert_eq!(Reader(&view).locked(PATHS[p]).unwrap(), held.len() == 1);
        held.into_iter().next()
    }

    fn prepare(&self, t: usize) -> Option<World> {
        let (s, d) = (self.src(t), self.dst(t));
        let view = self.kv(s).now();
        let (batch, prepared) = prepare(&view, PATHS[s], PATHS[d], &self.id(t)).unwrap();
        if batch.is_empty() {
            return None;
        }
        let mut w = self.clone();
        w.write(s, batch);
        match prepared {
            Prepared::Locked(moving) => w.asked[t] = Some(*moving),
            Prepared::Answered(answer) => {
                assert!(answer.is_err());
                w.finals.insert((t, false));
            }
        }
        Some(w)
    }

    fn place(&self, t: usize) -> Option<World> {
        let moving = self.asked[t].as_ref()?;
        let (s, d) = (self.src(t), self.dst(t));
        let before = self.file(d);
        let view = self.kv(d).now();
        let undecided = self.undecided[t].as_ref();
        let id = self.id(t);
        let (batch, placed) = place(&view, PATHS[s], &id, moving, undecided, 0).unwrap();
        let answer = match placed {
            Placed::Decided(answer) => answer,
            Placed::Held(holder, theirs) => {
                assert!(batch.is_empty());
                assert_eq!((holder, theirs.to.as_str()), (self.id(1 - t), PATHS[s]));
                return None;
            }
        };
        if batch.ops.iter().any(|_| answer.is_err()) {
            assert!(self.was[t], "Refusals: there was no file");
        }
        let mut w = self.clone();
        w.write(d, batch);
        if w.file(d) != before {
            assert_eq!(before, None);
            w.placed[t] += 1;
        }
        w.told.insert((t, answer.is_ok()), answer);
        Some(w)
    }

    /// Asks whether the rename that holds the file at the destination of `t` is
    /// decided.
    fn ask(&self, t: usize) -> Option<World> {
        let (s, d) = (self.src(t), self.dst(t));
        self.asked[t].as_ref()?;
        let holder = Reader(&self.kv(d).now()).lock(PATHS[d]).unwrap()?;
        let answer = decided(&self.kv(s).now(), PATHS[s], &holder).unwrap();
        answer.is_none().then(|| {
            let mut w = self.clone();
            w.undecided[t] = Some(holder);
            w
        })
    }

    /// Whether the file at `p` is there, and not moved by a rename already.
    fn there(&self, p: usize) -> bool {
        let holder = Reader(&self.kv(p).now()).lock(PATHS[p]).unwrap();
        let moved = holder.is_some_and(|holder| {
            let answer = decided(&self.kv(1 - p).now(), PATHS[1 - p], &holder).unwrap();
            answer.is_some_and(|a| a.is_ok())
        });
        self.file(p).is_some() && !moved
    }

    fn finish(&self, t: usize, decided: &Answer) -> Option<World> {
        let s = self.src(t);
        let (batch, answer) = finish(&self.kv(s).now(), PATHS[s], &self.id(t), decided).unwrap();
        if batch.is_empty() {
            return None;
        }
        let mut w = self.clone();
        w.write(s, batch);
        w.finals.insert((t, answer.is_ok()));
        Some(w)
    }

    /// The put of v2 at b, or the delete of one of the files.
    fn change(&self, p: usize, op: Op) -> Option<World> {
        let kv = self.kv(p);
        let put = matches!(op, Op::Complete { .. });
        if put {
            let staged = key(PATHS[p], kind::STAGED, b"w");
            let mut batch = WriteBatch::default();
            batch.put(staged, version(p, "").encode_to_vec());
            kv.apply(batch);
        }
        let id = RequestId {
            client: if put { "put" } else { "del" }.into(),
            stamp: MAX_STAMP + 1,
        };
        let (batch, answer) = evaluate(&kv.now(), PATHS[p], &id, op, 0).unwrap();
        answer.ok()?;
        let mut w = self.clone();
        w.gone.extend(self.file(p));
        w.write(p, batch);
        if put {
            w.put = true;
        } else {
            w.del = true;
        }
        Some(w)
    }

    fn steps(&self) -> Vec<World> {
        let mut out = Vec::new();
        for p in 0..2 {
            for floor in self.floor[p] + 1..=MAX_STAMP {
                let mut w = self.clone();
                w.floor[p] = floor;
                out.push(w);
            }
            if !self.del {
                out.extend(self.change(p, Op::Delete));
            }
        }
        if !self.put {
            let put = Op::Complete {
                writer_id: "w".into(),
                size: 0,
                etag_md5: "v2".into(),
                created_at_ms: 0,
                blocks: vec![],
                precondition: None,
                attributes: HashMap::new(),
            };
            out.extend(self.change(1, put));
        }
        for t in 0..2 {
            if self.stamp[t] == 0 {
                for stamp in 1..=MAX_STAMP {
                    let mut w = self.clone();
                    w.stamp[t] = stamp;
                    out.push(w);
                }
                continue;
            }
            out.extend(self.prepare(t));
            out.extend(self.place(t));
            out.extend(self.ask(t));
            for ((_, _), answer) in self.told.iter().filter(|((of, _), _)| *of == t) {
                out.extend(self.finish(t, answer));
            }
            // The records that the floor has reached.
            let (s, d) = (self.src(t), self.dst(t));
            let answer = self.id(t).key(PATHS[s]);
            let old = expire(&self.kv(s).now(), PATHS[s]).unwrap().ops;
            if let Some(op) = old.into_iter().find(|(k, _)| *k == answer) {
                let mut w = self.clone();
                w.write(s, WriteBatch { ops: vec![op] });
                out.push(w);
            }
            for (id, decision) in old_decisions(&self.kv(d).now(), PATHS[d]).unwrap() {
                assert_eq!(decision.from, PATHS[s]);
                let source = self.kv(s).now();
                if id == self.id(t) && moving(&source, &decision.from, &id).unwrap().is_none() {
                    let mut w = self.clone();
                    w.write(d, drop_decision(PATHS[d], &id));
                    out.push(w);
                }
            }
        }
        out
    }

    fn key(&self) -> StateKey {
        let ok = |a: Answer| a.is_ok();
        let decision = |t: usize| {
            let at = self.id(t).key_as(PATHS[self.dst(t)], kind::DECISION);
            let decision = Reader(&self.kv(self.dst(t)).now()).record::<Decision>(&at);
            decision.unwrap().map(|d| ok(d.answer))
        };
        let answer = |t: usize| {
            let at = self.id(t).key(PATHS[self.src(t)]);
            let answer = Reader(&self.kv(self.src(t)).now()).record::<Answer>(&at);
            answer.unwrap().map(ok)
        };
        let etag = |m: &Option<Moving>| m.as_ref().map(|m| m.file.etag_md5.clone());
        StateKey {
            file: [self.file(0), self.file(1)],
            lock: [self.lock(0), self.lock(1)],
            floor: self.floor,
            stamp: self.stamp,
            asked: [etag(&self.asked[0]), etag(&self.asked[1])],
            decision: [decision(0), decision(1)],
            told: self.told.keys().copied().collect(),
            answer: [answer(0), answer(1)],
            finals: self.finals.clone(),
            placed: self.placed,
            gone: self.gone.clone(),
            flags: (self.put, self.del),
            undecided: [self.undecided[0].is_some(), self.undecided[1].is_some()],
            was: self.was,
        }
    }

    fn check(&self) {
        let files = [self.file(0), self.file(1)];
        let locks = [self.lock(0), self.lock(1)];
        for (v, there) in [("v1", true), ("v2", self.put)] {
            let found = files.iter().any(|f| f.as_deref() == Some(v));
            assert!(!there || self.gone.contains(v) || found, "NothingLost: {v}");
        }
        let shown = (0..2).filter(|p| locks[*p].is_none());
        let shown: Vec<&String> = shown.filter_map(|p| files[p].as_ref()).collect();
        let back = shown.iter().any(|v| self.gone.contains(*v));
        assert!(!back, "NothingBack: {files:?}");
        assert!(
            shown.len() < 2 || shown[0] != shown[1],
            "OnePlace: {files:?}"
        );
        for t in 0..2 {
            assert!(self.placed[t] <= 1, "PlacedOnce");
            let (ok, no) = (
                self.finals.contains(&(t, true)),
                self.finals.contains(&(t, false)),
            );
            assert!(!(ok && no), "TrueAnswer: two");
            assert!(!ok || self.placed[t] == 1, "TrueAnswer: ok");
            assert!(!no || self.placed[t] == 0, "TrueAnswer: no");
        }
        for (p, lock) in locks.iter().enumerate() {
            if let Some((t, _)) = lock {
                // Whatever has happened, 2 and 3 end it.
                let mut now = self.clone();
                let placed = now.place(*t).unwrap_or_else(|| {
                    // The other one holds the destination: it is ended if it
                    // is decided.
                    match now.ask(*t) {
                        Some(asked) => now = asked,
                        None => {
                            let there = now.place(1 - *t).expect("it is decided");
                            let told = there.told.iter().filter(|((of, _), _)| of != t);
                            let mut ends = told.filter_map(|(_, a)| there.finish(1 - *t, a));
                            now = ends.next().expect("it holds the lock");
                        }
                    }
                    now.was[*t] |= now.there(now.dst(*t));
                    now.place(*t).expect("nothing is in the way")
                });
                let decided = placed.told.iter().filter(|((of, _), _)| of == t);
                for (_, answer) in decided {
                    let ended = placed.finish(*t, answer).expect("it was locked");
                    assert_eq!(ended.lock(p), None, "Unlocks");
                }
            }
        }
    }
}

fn version(p: usize, etag: &str) -> FileMetadata {
    FileMetadata {
        path: PATHS[p].into(),
        etag_md5: etag.into(),
        writer_id: "w".into(),
        generation: 1,
        ..Default::default()
    }
}

#[test]
fn a_rename_conforms_to_the_model() {
    for opposite in [false, true] {
        let first = World::new(opposite);
        let mut seen = HashSet::from([first.key()]);
        let mut queue = vec![first];
        while let Some(world) = queue.pop() {
            for mut next in world.steps() {
                for t in 0..2 {
                    let asked = next.asked[t].is_some();
                    next.was[t] = asked && (next.was[t] || next.there(next.dst(t)));
                }
                next.check();
                if seen.insert(next.key()) {
                    queue.push(next);
                }
            }
        }
        assert_eq!(
            seen.len(),
            TLC_STATES[usize::from(opposite)],
            "opposite: {opposite}"
        );
    }
}
