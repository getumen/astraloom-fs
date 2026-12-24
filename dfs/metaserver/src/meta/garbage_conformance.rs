//! Checks block garbage collection against formal/tla/BlockGc.tla
//! (BlockGc.cfg, but with a grace period of 1 tick and 2 ticks of time; with
//! CONFORMANCE_FULL unset, also two blocks instead of three).
//!
//! Every action of the model on the metadata is the code, evaluated as the
//! leader of the path's range does: Stage is Create and Allocate; Publish is
//! Complete; Compose seals two writes and composes them; Abort, Delete and
//! Restore are the operations; Forget is `Step::Forget`. RenameCommit is
//! `prepare` and `place`, RenameFinish is `finish`. A read may start only if
//! `Step::Get` gives the file. What may be collected is what `sweep::look`
//! gives at the model's time; its blocks are then deleted, and
//! `Change::Collected` is recorded.
//!
//! The test explores every reachable state, checks `Listed` and
//! `ReadsComplete` on the real states, and must reach as many as TLC.

use super::change::Change;
use super::fork::{complete, reports, Fork};
use super::step::{Done, Step};
use super::*;
use crate::dfs::ComposePart;
use std::collections::{BTreeSet, VecDeque};

const ALL_BLOCKS: [&str; 3] = ["b1", "b2", "b3"];
const G: u64 = 1;
const MAX_TIME: u64 = 2;

/// The blocks, and the distinct states TLC finds for them.
fn bounds() -> (&'static [&'static str], usize) {
    if crate::conformance_full() {
        (&ALL_BLOCKS, 336_182)
    } else {
        (&ALL_BLOCKS[..2], 7_753)
    }
}
const TICK_MS: u64 = 1000;
const PATHS: [&str; 2] = ["/a/obj", "/z/obj"];

type Blocks = BTreeSet<String>;

#[derive(Clone, Copy, PartialEq, Eq, Debug, Hash)]
enum Rename {
    Idle,
    Moving,
    Done,
}

#[derive(Clone)]
struct World {
    store: Fork,
    now: u64,
    used: BTreeSet<&'static str>,
    disk: Blocks,
    rename: Rename,
    readers: BTreeSet<(String, u64)>,
}

/// The state, as the model has it.
#[derive(PartialEq, Eq, Hash)]
struct Key {
    file: [Blocks; 2],
    old: [BTreeSet<(Blocks, u64)>; 2],
    writes: [Blocks; 2],
    garbage: [BTreeSet<(String, u64)>; 2],
    now: u64,
    used: BTreeSet<&'static str>,
    disk: Blocks,
    rename: Rename,
    readers: BTreeSet<(String, u64)>,
}

fn blocks(file: &FileMetadata) -> Blocks {
    file.blocks.iter().map(|b| b.block_id.clone()).collect()
}

/// The one rename there is.
fn id() -> RequestId {
    RequestId {
        client: "mover".into(),
        stamp: 1,
    }
}

impl World {
    fn new() -> Self {
        World {
            store: Fork::default(),
            now: 0,
            used: BTreeSet::new(),
            disk: BTreeSet::new(),
            rename: Rename::Idle,
            readers: BTreeSet::new(),
        }
    }

    fn file(&self, p: usize) -> Blocks {
        self.store
            .file(PATHS[p])
            .as_ref()
            .map(blocks)
            .unwrap_or_default()
    }

    fn old(&self, p: usize) -> Vec<Old> {
        Reader(&self.store.view()).old(PATHS[p]).unwrap()
    }

    fn staged(&self, p: usize) -> Vec<FileMetadata> {
        Reader(&self.store.view()).all_staged(PATHS[p], "").unwrap()
    }

    fn garbage(&self) -> [BTreeSet<(String, u64)>; 2] {
        let (found, _) = Reader(&self.store.view()).garbage(b"", usize::MAX).unwrap();
        PATHS.map(|path| {
            let at = key(path, kind::GARBAGE, b"");
            let here = found.iter().filter_map(|(key, garbage)| {
                let block = String::from_utf8(key.strip_prefix(&at[..])?.to_vec()).unwrap();
                Some((block, garbage.since_ms / TICK_MS))
            });
            here.collect()
        })
    }

    fn key(&self) -> Key {
        let old = |p| {
            let old = self.old(p).into_iter();
            old.map(|o| (blocks(&o.version), o.since_ms / TICK_MS))
                .collect()
        };
        let writes = |p| self.staged(p).iter().flat_map(blocks).collect();
        Key {
            file: [0, 1].map(|p| self.file(p)),
            old: [0, 1].map(old),
            writes: [0, 1].map(writes),
            garbage: self.garbage(),
            now: self.now,
            used: self.used.clone(),
            disk: self.disk.clone(),
            rename: self.rename,
            readers: self.readers.clone(),
        }
    }

    fn now_ms(&self) -> u64 {
        self.now * TICK_MS
    }

    fn request(&mut self, p: usize, op: Op) -> bool {
        let now = self.now_ms();
        self.store.request(PATHS[p], op, now).is_ok()
    }

    fn stage(&mut self, p: usize, b: &'static str) -> bool {
        // Create is refused for a path that a rename holds.
        if self.rename == Rename::Moving && p == 0 || !self.used.insert(b) {
            return false;
        }
        let now = self.now_ms();
        self.store.stage(PATHS[p], b, &["s1"], now);
        self.disk.insert(b.into());
        true
    }

    fn publish(&mut self, p: usize, b: &str) -> bool {
        self.request(p, complete(b, &["s1"]))
    }

    fn compose(&mut self, p: usize, b1: &str, b2: &str) -> bool {
        if b1 >= b2 {
            return false;
        }
        for b in [b1, b2] {
            let seal = Op::Seal {
                writer_id: b.into(),
                size: 1,
                etag_md5: b.into(),
                created_at_ms: 1,
                blocks: reports(b, &["s1"]),
                attributes: Default::default(),
                part_of: String::new(),
            };
            if !self.request(p, seal) {
                return false;
            }
        }
        let part = |b: &str| ComposePart {
            writer_id_prefix: b.into(),
            etag_md5: b.into(),
        };
        let compose = ComposeFileRequest {
            path: PATHS[p].into(),
            writer_id: format!("{b1}+{b2}"),
            parts: [b1, b2].map(part).to_vec(),
            etag_md5: "composed".into(),
            created_at_ms: 1,
            ..Default::default()
        };
        self.request(p, Op::Compose(Box::new(compose)))
    }

    fn abort(&mut self, p: usize, b: &str) -> bool {
        let abort = Op::Abort {
            writer_id: b.into(),
            prefix: false,
        };
        self.staged(p).iter().any(|w| w.writer_id == b) && self.request(p, abort)
    }

    fn forget(&mut self, p: usize, generation: u64) -> bool {
        let path = PATHS[p].into();
        let now = self.now_ms();
        self.store.step(Step::Forget { path, generation }, now);
        true
    }

    fn rename_commit(&mut self) -> bool {
        if self.rename != Rename::Idle || !self.file(1).is_empty() {
            return false;
        }
        let (batch, prepared) =
            rename::prepare(&self.store.view(), PATHS[0], PATHS[1], &id()).unwrap();
        let rename::Prepared::Locked(moving) = prepared else {
            return false;
        };
        self.store.write(batch);
        let now = self.now_ms();
        let place = rename::place(&self.store.view(), PATHS[0], &id(), &moving, None, now);
        let (batch, placed) = place.unwrap();
        assert!(
            matches!(placed, rename::Placed::Decided(Ok(_))),
            "{placed:?}"
        );
        self.store.write(batch);
        self.rename = Rename::Moving;
        true
    }

    fn rename_finish(&mut self) -> bool {
        if self.rename != Rename::Moving {
            return false;
        }
        let view = self.store.view();
        let decided = rename::decided(&view, PATHS[1], &id()).unwrap().unwrap();
        let (batch, _) = rename::finish(&view, PATHS[0], &id(), &decided).unwrap();
        self.store.write(batch);
        self.rename = Rename::Done;
        true
    }

    fn read_start(&mut self, p: usize) -> bool {
        let (path, now) = (PATHS[p].into(), self.now_ms());
        match self.store.step(Step::Get { path }, now) {
            Done::File(Some(file)) => {
                let now = self.now;
                self.readers
                    .extend(blocks(&file).into_iter().map(|b| (b, now)));
                true
            }
            _ => false,
        }
    }

    fn tick(&mut self) -> bool {
        if self.now >= MAX_TIME || self.readers.iter().any(|(_, t)| self.now + 1 - t > G) {
            return false;
        }
        self.now += 1;
        true
    }

    /// What the sweep of a path gives back.
    fn due(&self, p: usize) -> Vec<String> {
        let limits = sweep::Limits {
            staged_ms: u64::MAX,
            keep_ms: u64::MAX,
            garbage_ms: G * TICK_MS,
            keys: 1,
        };
        let mut due = vec![];
        sweep::look(
            &self.store.view(),
            PATHS[p],
            self.now_ms(),
            limits,
            &mut due,
        )
        .unwrap();
        due.into_iter().map(|d| d.block_id).collect()
    }

    fn collect(&mut self, p: usize, block: &str) -> bool {
        self.disk.remove(block);
        let block_ids = vec![block.into()];
        let now = self.now_ms();
        self.store
            .change(PATHS[p], Change::Collected { block_ids }, now);
        true
    }

    fn invariants(&self) -> std::result::Result<(), String> {
        for (p, path) in PATHS.iter().enumerate() {
            let current = if p == 0 && self.rename == Rename::Moving {
                Blocks::new()
            } else {
                self.file(p)
            };
            let old = self.old(p).into_iter().flat_map(|o| blocks(&o.version));
            let staged = self.staged(p);
            let mut listed = current
                .into_iter()
                .chain(old)
                .chain(staged.iter().flat_map(blocks));
            if let Some(b) = listed.find(|b| !self.disk.contains(b)) {
                return Err(format!("Listed: {path} lists deleted {b}"));
            }
        }
        for (b, start) in &self.readers {
            if !self.disk.contains(b) {
                return Err(format!("ReadsComplete: a read from {start} lost {b}"));
            }
        }
        Ok(())
    }
}

#[derive(Default, Debug)]
struct Stats {
    states: usize,
    deleted: usize,
    renamed: usize,
    composed: usize,
    reads_outlived_discard: usize,
}

fn explore() -> std::result::Result<Stats, String> {
    let mut stats = Stats::default();
    let start = World::new();
    let mut seen = HashSet::from([start.key()]);
    let mut queue = VecDeque::from([(start, Vec::<String>::new())]);
    while let Some((world, trace)) = queue.pop_front() {
        stats.states += 1;
        let mut moves: Vec<(String, World)> = Vec::new();
        let mut try_move = |label: String, f: &dyn Fn(&mut World) -> bool| {
            let mut w = world.clone();
            if f(&mut w) {
                moves.push((label, w));
            }
        };
        for s in 0..2 {
            try_move(format!("Delete({})", s), &|w| w.request(s, Op::Delete));
            try_move(format!("ReadStart({})", s), &|w| w.read_start(s));
            for b in world.due(s) {
                try_move(format!("Collect({s},{b})"), &|w| w.collect(s, &b));
            }
            for old in world.old(s) {
                let generation = old.version.generation;
                try_move(format!("Restore({s},{generation})"), &|w| {
                    w.request(s, Op::Restore { generation })
                });
                try_move(format!("Forget({s},{generation})"), &|w| {
                    w.forget(s, generation)
                });
            }
            for &b in bounds().0 {
                try_move(format!("Stage({},{})", s, b), &|w| w.stage(s, b));
                try_move(format!("Publish({},{})", s, b), &|w| w.publish(s, b));
                try_move(format!("Abort({},{})", s, b), &|w| w.abort(s, b));
                for &b2 in bounds().0 {
                    try_move(format!("Compose({},{},{})", s, b, b2), &|w| {
                        w.compose(s, b, b2)
                    });
                }
            }
        }
        try_move("RenameCommit".into(), &|w| w.rename_commit());
        try_move("RenameFinish".into(), &|w| w.rename_finish());
        try_move("Tick".into(), &|w| w.tick());
        for r in &world.readers {
            let r = r.clone();
            try_move(format!("ReadEnd({:?})", r), &|w| w.readers.remove(&r));
        }
        for (label, next) in moves {
            if next.disk.len() < world.disk.len() {
                stats.deleted += 1;
            }
            if label == "RenameFinish" {
                stats.renamed += 1;
            }
            if label.starts_with("Compose") {
                stats.composed += 1;
            }
            let garbage = next.garbage();
            let discarded = |(b, _): &(String, u64)| garbage.iter().flatten().any(|g| g.0 == *b);
            stats.reads_outlived_discard += usize::from(next.readers.iter().any(discarded));
            let mut trace = trace.clone();
            trace.push(label);
            next.invariants()
                .map_err(|e| format!("{} after {:?}", e, trace))?;
            if seen.insert(next.key()) {
                queue.push_back((next, trace));
            }
        }
    }
    Ok(stats)
}

#[test]
fn garbage_is_collected_like_the_model_says() {
    let stats = explore().unwrap_or_else(|e| panic!("{}", e));
    println!("{:?}", stats);
    assert_eq!(stats.states, bounds().1);
    assert!(stats.deleted > 0, "{:?}", stats);
    assert!(stats.renamed > 0, "{:?}", stats);
    assert!(stats.composed > 0, "{:?}", stats);
    assert!(stats.reads_outlived_discard > 0, "{:?}", stats);
}
