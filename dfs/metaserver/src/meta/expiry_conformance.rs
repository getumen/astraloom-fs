//! Checks how a sweep aborts uploads in parts against
//! formal/tla/UploadExpiry.tla (UploadExpiry.cfg).
//!
//! The clients' actions are requests: Begin and Stage are Create, Allocate
//! and Seal, and End is Compose with every part that the client was told of,
//! or Abort if there is none. Look is `sweep::look`, and Abort(x) the
//! `Step::AbortOld` that it planned, in any order and at any time later.
//!
//! The test explores every reachable state and compares their number with
//! TLC's. It checks Whole and Spared at each step, that a completion finds all
//! parts, and that no block is lost from the metadata. From each state it lets
//! the time pass and sweeps, after which nothing is left (Reclaimed).

use super::fork::{reports, Fork};
use super::step::Step;
use super::*;
use crate::dfs::ComposePart;
use std::collections::BTreeSet;

const PATH: &str = "/b/k";
const UPLOAD: &str = "mpu:u:";
const RECORD: &str = "mpu:u:init";
const PARTS: [&str; 2] = ["mpu:u:00001:a", "mpu:u:00002:b"];
const S: u64 = 1;
const U: u64 = 2;
const LAST_USE: u64 = 3;
/// Distinct states TLC finds for UploadExpiry.cfg.
const TLC_STATES: usize = 4334;

/// The model's time 0 is the tick 10 here.
fn ms(tick: u64) -> u64 {
    (10 + tick) * 1000
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Upload {
    New,
    Open,
    Ended,
    Expired,
}

#[derive(Clone)]
struct World {
    store: Fork,
    now: u64,
    upload: Upload,
    told: BTreeSet<&'static str>,
    last: u64,
    plan: Vec<Step>,
    /// Blocks that were ever allocated.
    used: BTreeSet<&'static str>,
}

impl World {
    fn new() -> Self {
        World {
            store: Fork::default(),
            now: 0,
            upload: Upload::New,
            told: BTreeSet::new(),
            last: 0,
            plan: vec![],
            used: BTreeSet::new(),
        }
    }

    fn staged(&self) -> Vec<FileMetadata> {
        Reader(&self.store.view()).all_staged(PATH, "").unwrap()
    }

    fn write(&self, id: &str) -> Option<FileMetadata> {
        Reader(&self.store.view()).staged(PATH, id).unwrap()
    }

    /// What the model has of a state.
    fn key(&self) -> String {
        let writes = self.staged().into_iter();
        let writes: Vec<_> = writes
            .map(|w| (w.writer_id, w.sealed, w.created_at_ms))
            .collect();
        let mut plan: Vec<_> = self.plan.iter().map(|s| format!("{s:?}")).collect();
        plan.sort();
        let (now, upload, told, last) = (self.now, self.upload, &self.told, self.last);
        format!("{now} {upload:?} {writes:?} {told:?} {last} {plan:?}")
    }

    fn request(&mut self, op: Op) -> Answer {
        self.store.request(PATH, op, ms(self.now))
    }

    fn put(&mut self, id: &'static str) {
        self.store.stage(PATH, id, &["cs1"], ms(self.now));
        self.used.insert(id);
    }

    fn finish(&mut self, id: &str, part_of: &str) -> Answer {
        self.request(Op::Seal {
            writer_id: id.into(),
            size: 1,
            etag_md5: id.into(),
            blocks: reports(id, &["cs1"]),
            attributes: HashMap::new(),
            part_of: part_of.into(),
        })
    }

    fn begin(&mut self) -> bool {
        if self.now > LAST_USE || self.upload != Upload::New {
            return false;
        }
        self.put(RECORD);
        self.finish(RECORD, "").unwrap();
        self.upload = Upload::Open;
        self.last = self.now;
        true
    }

    fn stage(&mut self, part: &'static str) -> bool {
        let there = self.write(part).is_some() || self.told.contains(part);
        if self.now > LAST_USE || self.upload == Upload::New || there {
            return false;
        }
        self.put(part);
        true
    }

    fn seal(&mut self, part: &'static str) -> bool {
        let staged = self.write(part).is_some_and(|w| !w.sealed);
        if self.now > LAST_USE || !staged {
            return false;
        }
        let answer = self.finish(part, RECORD);
        assert_eq!(answer.is_ok(), self.upload == Upload::Open, "{answer:?}");
        if answer.is_ok() {
            self.told.insert(part);
            self.last = self.now;
        }
        answer.is_ok()
    }

    fn end(&mut self) -> bool {
        if self.now > LAST_USE || self.upload != Upload::Open {
            return false;
        }
        let op = if self.told.is_empty() {
            Op::Abort {
                writer_id: UPLOAD.into(),
                prefix: true,
            }
        } else {
            let part = |id: &&str| ComposePart {
                writer_id_prefix: id.to_string(),
                etag_md5: id.to_string(),
            };
            Op::Compose(Box::new(ComposeFileRequest {
                path: PATH.into(),
                writer_id: format!("{UPLOAD}complete"),
                parts: self.told.iter().map(part).collect(),
                discard_prefix: UPLOAD.into(),
                attributes_from: RECORD.into(),
                ..Default::default()
            }))
        };
        self.request(op).expect("every part is there");
        self.upload = Upload::Ended;
        true
    }

    fn tick(&mut self) -> bool {
        let ticks = self.now < LAST_USE + U + 1;
        self.now += u64::from(ticks);
        ticks
    }

    fn look(&mut self) -> bool {
        if !self.plan.is_empty() {
            return false;
        }
        let limits = sweep::Limits {
            staged_ms: S * 1000,
            upload_ms: U * 1000,
            keep_ms: u64::MAX,
            garbage_ms: u64::MAX,
            keys: 1,
        };
        let (view, now) = (self.store.view(), ms(self.now));
        let todo = sweep::look(&view, PATH, now, limits, &mut vec![]).unwrap();
        self.plan = todo.aborts;
        !self.plan.is_empty()
    }

    fn abort(&mut self, planned: usize) -> bool {
        let step = self.plan.remove(planned);
        self.store.step(step, ms(self.now));
        if self.upload == Upload::Open && self.write(RECORD).is_none() {
            self.upload = Upload::Expired;
            assert!(self.now > self.last + U, "Spared: {}", self.key());
        }
        true
    }

    fn check(&self) {
        let staged = self.staged();
        let sealed = |id: &str| staged.iter().any(|w| w.sealed && w.writer_id == id);
        if self.upload == Upload::Open {
            let whole = sealed(RECORD) && self.told.iter().all(|p| sealed(p));
            assert!(whole, "Whole: {}", self.key());
        }
        let garbage = Reader(&self.store.view()).garbage(b"", usize::MAX).unwrap();
        let file = self.store.file(PATH);
        for block in &self.used {
            let listed = staged.iter().chain(&file).flat_map(|w| &w.blocks);
            let known = listed.into_iter().any(|b| b.block_id == *block)
                || garbage
                    .0
                    .iter()
                    .any(|(at, _)| at.ends_with(block.as_bytes()));
            assert!(known, "nobody will delete {block}: {}", self.key());
        }
    }

    fn check_reclaimed(&self) {
        let mut w = self.clone();
        while w.tick() {}
        for _ in 0..2 {
            while !w.plan.is_empty() {
                w.abort(0);
            }
            w.look();
        }
        assert!(w.staged().is_empty(), "Reclaimed: {}", self.key());
    }
}

#[test]
fn abandoned_uploads_expire_like_the_model_says() {
    let start = World::new();
    let mut seen = HashSet::from([start.key()]);
    let mut queue = vec![start];
    let (mut expired, mut composed) = (0, 0);
    while let Some(world) = queue.pop() {
        world.check();
        world.check_reclaimed();
        let mut next = Vec::new();
        let mut try_move = |f: &dyn Fn(&mut World) -> bool| {
            let mut w = world.clone();
            if f(&mut w) {
                next.push(w);
            }
        };
        try_move(&World::begin);
        try_move(&World::end);
        try_move(&World::tick);
        try_move(&World::look);
        for part in PARTS {
            try_move(&|w| w.stage(part));
            try_move(&|w| w.seal(part));
        }
        for planned in 0..world.plan.len() {
            try_move(&|w| w.abort(planned));
        }
        for w in next {
            if seen.insert(w.key()) {
                expired += usize::from(w.upload == Upload::Expired);
                composed += usize::from(w.store.file(PATH).is_some());
                queue.push(w);
            }
        }
    }
    assert_eq!(seen.len(), TLC_STATES);
    assert!(expired > 0 && composed > 0, "{expired} {composed}");
}
