//! Runs the same requests through this module and through the `MasterCommand`s
//! it is to replace, whose code conforms to formal/tla/ObjectPut.tla and
//! BlockGc.tla, and compares every answer and the state after it: published
//! versions, staged writes and garbage.
//!
//! The requests are random, from few names, so that they meet: writes that
//! are and are not there, preconditions that do and do not hold, and paths
//! that a rename has locked. Not compared: generations, which are chosen in
//! another way (conformance.rs), and `created_at_ms` of a staged write, which
//! only this module sets. A part whose attribute to be joined is not an array
//! is refused only here (tests.rs); the command drops the attribute. The copies
//! of a block that was encoded are garbage only here; the Master remembers
//! them in memory. A file that a rename holds takes no reads and tiers only
//! here, so none are sent. Both answer a repeated request differently, so every
//! request is new.

use super::change::{change, Change, Changed};
use super::*;
use crate::dfs::{write_precondition::Condition, ComposePart};
use crate::master::{MasterState, TransactionRecord, TxState};
use crate::simple_raft::{apply_master_command, complete_outcome_key, MasterCommand};
use raftstore::kv::MemKv;
use rand::{rngs::StdRng, seq::SliceRandom, Rng, SeedableRng};
use std::collections::{BTreeMap, BTreeSet};

const PATHS: [&str; 2] = ["/f", "/f/g"];
const WRITERS: [&str; 6] = ["u:init", "u:1:a", "u:1:b", "u:2:a", "w1", "w2"];

struct Both {
    old: MasterState,
    new: MemKv,
    rng: StdRng,
    n: u64,
    /// Requests by kind and whether they succeeded.
    seen: BTreeMap<(&'static str, bool), usize>,
}

type Files = BTreeMap<String, FileMetadata>;
type Discarded = BTreeMap<String, BTreeSet<String>>;

impl Both {
    fn new(seed: u64) -> Self {
        let mut old = MasterState::default();
        let all = dfs_common::sharding::KeyRange {
            start: String::new(),
            end: None,
        };
        old.ranges.set_owned(vec![all]).unwrap();
        Both {
            old,
            new: MemKv::default(),
            rng: StdRng::seed_from_u64(seed),
            n: 0,
            seen: BTreeMap::new(),
        }
    }

    fn pick<'a>(&mut self, of: &[&'a str]) -> &'a str {
        of.choose(&mut self.rng).unwrap()
    }

    fn new_id(&mut self) -> String {
        self.n += 1;
        format!("n{}", self.n)
    }

    /// The attributes of a write. `keys` is an array.
    fn attributes(&mut self) -> HashMap<String, String> {
        let keys = self.pick(&["[1]", "[2, 3]", "[]", " [4] "]);
        let mut all = vec![("keys", keys), ("tag:a", "1"), ("tag:b", "2"), ("x", "3")];
        all.retain(|_| self.rng.gen_bool(0.6));
        all.iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    /// The same precondition for each side, by its own generation.
    fn precondition(&mut self, path: &str) -> [Option<WritePrecondition>; 2] {
        let current = [
            self.old.files.get(path).cloned(),
            Reader(&self.new.now()).file(path).unwrap(),
        ];
        let kind = self.rng.gen_range(0..8);
        current.map(|file| {
            let file = file.unwrap_or_default();
            let condition = match kind {
                0 => Condition::MustNotExist(true),
                1 => Condition::EtagMatch("e1".into()),
                2 => Condition::GenerationMatch(file.generation),
                3 => Condition::GenerationMatch(1 << 40),
                _ => return None,
            };
            Some(WritePrecondition {
                condition: Some(condition),
            })
        })
    }

    fn reports(&mut self, writer_id: &str) -> Vec<BlockReport> {
        let blocks = self.old.writes.get(writer_id).map(|w| w.blocks.clone());
        let mut blocks = blocks.unwrap_or_default();
        if self.rng.gen_bool(0.1) {
            blocks.pop();
        }
        let report = |b: BlockInfo| BlockReport {
            block_id: b.block_id,
            blake3: vec![7; 32],
            actual_size: 5,
            locations: b.locations[..1].to_vec(),
            ..Default::default()
        };
        blocks.into_iter().map(report).collect()
    }

    /// One request, as a command and as an operation, and the key of the
    /// command's outcome, if it has one.
    fn request(&mut self) -> (&'static str, String, MasterCommand, Option<String>, Op) {
        let mut path = self.pick(&PATHS).to_string();
        let mut writer_id = self.pick(&WRITERS).to_string();
        if self.rng.gen_bool(0.5) {
            // One that is there.
            let staged: Vec<_> = self.old.writes.iter().collect();
            if let Some((id, write)) = staged.choose(&mut self.rng) {
                (path, writer_id) = (write.path.clone(), id.to_string());
            }
        }
        let op_id = self.new_id();
        // Of this path, or none: an id is used for one path at a time.
        let writer_id = match self.old.writes.get(&writer_id) {
            Some(w) if w.path != path => format!("{writer_id}:{}", path.len()),
            _ => writer_id,
        };
        let [old_condition, precondition] = self.precondition(&path);
        let etag_md5 = self.pick(&["e1", "e2"]).to_string();
        let size = self.rng.gen_range(1..9);
        match self.rng.gen_range(0..13) {
            0..=2 => (
                "create",
                path.clone(),
                MasterCommand::CreateFile {
                    path,
                    ec_data_shards: 0,
                    ec_parity_shards: 0,
                    writer_id: writer_id.clone(),
                    precondition: old_condition,
                },
                Some(writer_id.clone()),
                Op::Create {
                    writer_id,
                    ec: (0, 0),
                    precondition,
                },
            ),
            3..=4 => {
                let locations = vec!["s1".to_string(), "s2".to_string()];
                (
                    "allocate",
                    path.clone(),
                    MasterCommand::AllocateBlock {
                        path,
                        block_id: op_id.clone(),
                        locations: locations.clone(),
                        writer_id: writer_id.clone(),
                    },
                    None,
                    Op::Allocate {
                        writer_id,
                        block_id: op_id,
                        locations,
                    },
                )
            }
            kind @ 5..=7 => {
                let seal = kind < 7;
                let part_of = self.pick(&["", "u:init"]).to_string();
                let (blocks, attributes) = (self.reports(&writer_id), self.attributes());
                let command = MasterCommand::CompleteFile {
                    path: path.clone(),
                    size,
                    etag_md5: Some(etag_md5.clone()),
                    created_at_ms: Some(self.n),
                    blocks: blocks.clone(),
                    writer_id: writer_id.clone(),
                    precondition: old_condition,
                    attributes: attributes.clone(),
                    stage_only: seal,
                    part_of: if seal { part_of.clone() } else { String::new() },
                    container: String::new(),
                };
                let key = Some(complete_outcome_key(&writer_id));
                let created_at_ms = self.n;
                let op = if seal {
                    Op::Seal {
                        writer_id,
                        size,
                        etag_md5,
                        created_at_ms,
                        blocks,
                        attributes,
                        part_of,
                    }
                } else {
                    Op::Complete {
                        writer_id,
                        size,
                        etag_md5,
                        created_at_ms,
                        blocks,
                        precondition,
                        attributes,
                    }
                };
                (
                    if seal { "seal" } else { "complete" },
                    path,
                    command,
                    key,
                    op,
                )
            }
            8 | 12 => {
                let mut parts = Vec::new();
                for prefix in ["u:1:", "u:2:"] {
                    // Mostly parts that are there. A write that is not sealed has
                    // no etag.
                    let mut writes = self.old.writes.iter();
                    let part = writes
                        .find(|(id, w)| w.path == path && w.sealed && id.starts_with(prefix))
                        .map(|(_, w)| w.etag_md5.clone());
                    let chance = if part.is_some() { 0.8 } else { 0.2 };
                    if self.rng.gen_bool(chance) {
                        let part = part.filter(|_| self.rng.gen_bool(0.8));
                        let etag_md5 =
                            part.unwrap_or_else(|| self.pick(&["e1", "e2", ""]).to_string());
                        let writer_id_prefix = prefix.to_string();
                        parts.push(ComposePart {
                            writer_id_prefix,
                            etag_md5,
                        });
                    }
                }
                let joined = self.rng.gen_bool(0.5).then(|| "keys".to_string());
                let mut request = ComposeFileRequest {
                    path: path.clone(),
                    writer_id: op_id.clone(),
                    parts,
                    precondition: old_condition,
                    attributes: self.attributes(),
                    etag_md5,
                    created_at_ms: self.n,
                    discard_prefix: self.pick(&["", "u:"]).to_string(),
                    concat_attributes: joined.into_iter().collect(),
                    attributes_from: self.pick(&["", "u:init"]).to_string(),
                    ..Default::default()
                };
                let command = MasterCommand::ComposeFile(Box::new(request.clone()));
                request.precondition = precondition;
                let key = Some(complete_outcome_key(&op_id));
                (
                    "compose",
                    path,
                    command,
                    key,
                    Op::Compose(Box::new(request)),
                )
            }
            9 => {
                let prefix = self.rng.gen_bool(0.3);
                let writer_id = if prefix { "u:1:".into() } else { writer_id };
                let command = MasterCommand::AbortWrite {
                    path: path.clone(),
                    writer_id: writer_id.clone(),
                    prefix,
                };
                (
                    "abort",
                    path,
                    command,
                    None,
                    Op::Abort { writer_id, prefix },
                )
            }
            10 => {
                let prefix = self.pick(&["tag:", "tag:", "tag:", ""]).to_string();
                let mut attributes = self.attributes();
                if self.rng.gen_bool(0.8) {
                    attributes.retain(|k, _| k.starts_with("tag:"));
                }
                let generation = |p: &Option<WritePrecondition>| match p.as_ref()?.condition {
                    Some(Condition::GenerationMatch(g)) => Some(g),
                    _ => None,
                };
                let command = MasterCommand::UpdateAttributes {
                    path: path.clone(),
                    op_id: op_id.clone(),
                    prefix: prefix.clone(),
                    attributes: attributes.clone(),
                    if_generation: generation(&old_condition).unwrap_or(0),
                };
                let op = Op::SetAttributes {
                    prefix,
                    attributes,
                    if_generation: generation(&precondition).unwrap_or(0),
                };
                ("attributes", path, command, Some(op_id), op)
            }
            _ => {
                let command = MasterCommand::DeleteFile {
                    path: path.clone(),
                    op_id: op_id.clone(),
                    empty_prefix: String::new(),
                    also_delete: vec![],
                };
                ("delete", path, command, Some(op_id), Op::Delete)
            }
        }
    }

    /// One change by the leader itself, as a command and as a change.
    fn own_change(&mut self) {
        // Mostly a file with a block.
        let blocks = |p: &&str| self.old.files.get(*p).is_some_and(|f| !f.blocks.is_empty());
        let with_blocks: Vec<&str> = PATHS.into_iter().filter(blocks).collect();
        let path = match with_blocks.choose(&mut self.rng) {
            Some(path) if self.rng.gen_bool(0.9) => path.to_string(),
            _ => self.pick(&PATHS).to_string(),
        };
        let locked = self.old.is_path_locked(&path, None);
        let new = Reader(&self.new.now()).file(&path).unwrap();
        let old = self.old.files.get(&path).cloned();
        let block_id = match &new {
            Some(f) if !f.blocks.is_empty() && self.rng.gen_bool(0.9) => {
                f.blocks.choose(&mut self.rng).unwrap().block_id.clone()
            }
            _ => "none".to_string(),
        };
        let right = self.rng.gen_bool(0.8);
        let generation = |f: &Option<FileMetadata>| match f {
            Some(f) if right => f.generation,
            _ => 1 << 40,
        };
        self.n += 1;
        let op_id = format!("own{}", self.n);
        let (name, command, own) = match self.rng.gen_range(0..5) {
            0..=1 => {
                let location = self.pick(&["s1", "s2", "s3", "s4"]).to_string();
                let replaces = self.pick(&["s1", "s2", "s3", ""]).to_string();
                let blocks = new.iter().flat_map(|f| &f.blocks);
                let block = blocks.clone().find(|b| b.block_id == block_id);
                let block = block.cloned().unwrap_or_default();
                if block.locations.contains(&location)
                    || !(replaces.is_empty() || block.locations.contains(&replaces))
                {
                    return; // the Master records these reports, too
                }
                let command = MasterCommand::UpdateBlockLocation {
                    block_id: block_id.clone(),
                    location: location.clone(),
                    replaces_location: replaces.clone(),
                    op_id: op_id.clone(),
                };
                let own = Change::Copied {
                    block_id,
                    version: block.locations_version,
                    location,
                    replaces,
                };
                ("copied", command, own)
            }
            2 => {
                let ec_block = BlockInfo {
                    block_id: format!("ec{}", self.n),
                    locations: ["s1", "s2", "s3"].map(String::from).to_vec(),
                    ec_data_shards: 2,
                    ec_parity_shards: 1,
                    ..Default::default()
                };
                let command = MasterCommand::ConvertBlockToEc {
                    path: path.clone(),
                    generation: generation(&old),
                    block_id: block_id.clone(),
                    ec_block: ec_block.clone(),
                    op_id: op_id.clone(),
                };
                let own = Change::Encoded {
                    generation: generation(&new),
                    block_id,
                    ec_block: Box::new(ec_block),
                };
                ("encoded", command, own)
            }
            3 if !locked => {
                let at_ms = self.n;
                let (path, accessed_at_ms) = (path.clone(), at_ms);
                let command = MasterCommand::UpdateAccessStats {
                    path,
                    accessed_at_ms,
                };
                ("read", command, Change::Read { times: 1, at_ms })
            }
            3 => return,
            _ => {
                let Some(block_id) = self.old.garbage.keys().next().cloned() else {
                    return;
                };
                let command = MasterCommand::ForgetGarbage {
                    block_ids: vec![block_id.clone()],
                };
                apply_master_command(&mut self.old, &command);
                // Garbage is under the path that had the block.
                for path in PATHS {
                    let block_ids = vec![block_id.clone()];
                    self.apply(path, Change::Collected { block_ids });
                }
                assert_eq!(self.old_state(), self.new_state(), "collected {block_id}");
                return;
            }
        };
        let replicated = old.iter().flat_map(|f| &f.blocks).find(|b| match &own {
            Change::Encoded { block_id, .. } => b.block_id == *block_id,
            _ => false,
        });
        let replicated = replicated.cloned();
        let context = format!("{own:?} of {path}");
        apply_master_command(&mut self.old, &command);
        let outcome = self.old.op_outcomes.take(&op_id);
        let ok = match name {
            "read" => old.is_some(),
            _ => outcome.expect("an outcome").is_ok(),
        };
        // One more copy is recorded by both, but the Master's outcome says that
        // none was replaced.
        let changed = self.apply(&path, own);
        let done = match name {
            "copied" => matches!(changed, Changed::Replaced { .. }),
            _ => changed == Changed::Yes,
        };
        assert_eq!(done, ok, "{context}: {changed:?}");
        if let (true, Some(block)) = (ok, replicated) {
            // What the Master does in memory (`ec_converted`).
            self.old.garbage.insert(block.block_id, block.locations);
        }
        *self.seen.entry((name, ok)).or_default() += 1;
        assert_eq!(self.old_state(), self.new_state(), "{context}");
    }

    fn apply(&mut self, path: &str, own: Change) -> Changed {
        let (batch, done) = change(&self.new.now(), path, own, self.n).unwrap();
        self.new.apply(batch);
        done
    }

    /// A rename to another range takes the lock of a file, or gives it back.
    fn lock_or_unlock(&mut self) {
        let path = PATHS[0];
        let lock = key(path, kind::LOCK, b"lock");
        let mut batch = WriteBatch::default();
        if self.old.transaction_records.remove("t").is_some() {
            batch.delete(lock);
        } else if self.old.files.contains_key(path) {
            let mut record = TransactionRecord::new_rename(
                "t".into(),
                path.into(),
                "/z".into(),
                "S".into(),
                "T".into(),
                FileMetadata::default(),
            );
            record.state = TxState::Prepared;
            self.old.transaction_records.insert("t".into(), record);
            batch.put(lock, "");
        }
        self.new.apply(batch);
    }

    fn step(&mut self) {
        if self.rng.gen_bool(0.05) {
            self.lock_or_unlock();
        }
        if self.rng.gen_bool(0.2) {
            return self.own_change();
        }
        let (name, path, command, outcome, op) = self.request();
        // The old code takes a publish of a write that is gone, but was
        // published, for a repeated request.
        if let MasterCommand::CompleteFile { writer_id, .. } = &command {
            let staged = self.old.writes.contains_key(writer_id);
            if !staged
                && self
                    .old
                    .recent_commits
                    .iter()
                    .any(|(id, _)| id == writer_id)
            {
                return;
            }
        }
        let was_there = match &op {
            Op::Allocate { writer_id, .. } => self.old.writes.contains_key(writer_id),
            _ => true,
        };
        apply_master_command(&mut self.old, &command);
        let old = match outcome {
            Some(key) => self.old.op_outcomes.take(&key).expect("an outcome"),
            None if was_there => Ok(()),
            None => Err("No write".to_string()),
        };
        let id = RequestId {
            client: "c".into(),
            stamp: self.n,
        };
        let context = format!("{op:?} of {path}");
        let (batch, new) = evaluate(&self.new.now(), &path, &id, op, self.n).unwrap();
        self.new.apply(batch);
        // The names of errors are what the gateway looks at.
        let class = |e: &str| e.split(':').next().unwrap().to_string();
        let new = new.map(|_| ());
        let same = match (&old, &new) {
            (Ok(()), Ok(())) => true,
            (Err(old), Err(new)) => class(old) == class(new) || old.starts_with("No write"),
            _ => false,
        };
        assert!(same, "{context}: {old:?}, now {new:?}");
        *self.seen.entry((name, new.is_ok())).or_default() += 1;
        assert_eq!(self.old_state(), self.new_state(), "{context}");
    }

    fn old_state(&self) -> (Files, Files, Discarded) {
        let plain = |f: &FileMetadata| FileMetadata {
            generation: 0,
            ..f.clone()
        };
        let files = self.old.files.iter().map(|(p, f)| (p.clone(), plain(f)));
        let writes = self.old.writes.iter().map(|(id, w)| {
            let created_at_ms = if w.sealed { w.created_at_ms } else { 0 };
            (
                id.clone(),
                FileMetadata {
                    created_at_ms,
                    ..plain(w)
                },
            )
        });
        let garbage = self.old.garbage.iter();
        let garbage = garbage.map(|(b, at)| (b.clone(), at.iter().cloned().collect()));
        (files.collect(), writes.collect(), garbage.collect())
    }

    fn new_state(&self) -> (Files, Files, Discarded) {
        let view = self.new.now();
        let reader = Reader(&view);
        let (mut files, mut writes) = (Files::new(), Files::new());
        for mut file in reader.list("", "", 99).unwrap() {
            file.generation = 0;
            for block in &mut file.blocks {
                // Only here.
                block.locations_version = 0;
                block.copy_names.clear();
            }
            files.insert(file.path.clone(), file);
        }
        for path in PATHS {
            for mut write in reader.all_staged(path, "").unwrap() {
                if !write.sealed {
                    write.created_at_ms = 0;
                }
                writes.insert(write.writer_id.clone(), write);
            }
        }
        let (garbage, next) = reader.garbage(b"", 100_000).unwrap();
        assert_eq!(next, None);
        let block = |k: &Key| {
            let zero = k.iter().position(|b| *b == 0).unwrap();
            String::from_utf8(k[zero + 2..].to_vec()).unwrap()
        };
        let garbage = garbage.iter();
        let garbage = garbage.map(|(k, g)| (block(k), g.locations.iter().cloned().collect()));
        (files, writes, garbage.collect())
    }
}

#[test]
fn requests_do_what_the_master_commands_do() {
    let mut seen = BTreeMap::new();
    for seed in 0..300 {
        let mut both = Both::new(seed);
        for _ in 0..150 {
            both.step();
        }
        for (what, n) in both.seen {
            *seen.entry(what).or_insert(0) += n;
        }
    }
    println!("{seen:?}");
    for name in [
        "create",
        "allocate",
        "seal",
        "complete",
        "compose",
        "attributes",
        "delete",
        "copied",
        "encoded",
        "read",
    ] {
        for ok in [true, false] {
            assert!(seen.get(&(name, ok)) > Some(&100), "{name} {ok}: {seen:?}");
        }
    }
}
