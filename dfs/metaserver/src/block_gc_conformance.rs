//! Checks block garbage collection against formal/tla/BlockGc.tla
//! (BlockGc.cfg: two shards, three blocks, a grace period of 2 ticks, 4
//! ticks of time; with CONFORMANCE_FULL unset, two blocks and 3 ticks).
//!
//! Shards A and B are MasterStates driven by `apply_master_command`. Stage
//! is CreateFile and AllocateBlock; Publish is CompleteFile; Compose seals
//! two writes (CompleteFile with stage_only) and composes them
//! (ComposeFile); Abort is AbortWrite; Delete is DeleteFile. The rename is
//! the 2PC's entries: the participant's record and its Create commit on B
//! (RenameCommit), then the coordinator's Delete on A, which commits
//! (RenameFinish). A read may start only if `is_moving_away` allows it, as
//! GetFileInfo does. Collect is `collect_garbage` at the model's time, after
//! which the test runs the DELETE commands it queued and applies
//! ForgetGarbage; NewLeader clears the leader-local first-seen times. The
//! test explores every reachable state and checks `Listed` and
//! `ReadsComplete` on the real states.

use crate::dfs::{BlockReport, ComposeFileRequest, ComposePart, FileMetadata};
use crate::master::{ChunkServerStatus, MasterState, TransactionRecord, TxOpType, TxState};
use crate::simple_raft::{apply_master_command, MasterCommand};
use std::collections::{BTreeSet, HashSet, VecDeque};

const ALL_BLOCKS: [&str; 3] = ["b1", "b2", "b3"];
const G: u64 = 2;

/// The blocks and the last tick: the model's bounds, or smaller ones.
fn bounds() -> (&'static [&'static str], u64) {
    if crate::conformance_full() {
        (&ALL_BLOCKS, 4)
    } else {
        (&ALL_BLOCKS[..2], 3)
    }
}
const TICK_MS: u64 = 1000;
const SERVER: &str = "s1";
const TX: &str = "tx";

#[derive(Clone, Copy, PartialEq, Eq, Debug, Hash)]
enum Rename {
    Idle,
    Moving,
    Done,
}

#[derive(Clone)]
struct World {
    shards: [MasterState; 2],
    now: u64,
    used: BTreeSet<&'static str>,
    disk: BTreeSet<String>,
    rename: Rename,
    readers: BTreeSet<(String, u64)>,
}

fn path(s: usize) -> &'static str {
    ["/a/obj", "/z/obj"][s]
}

fn shard(id: &str) -> MasterState {
    let mut m = MasterState {
        shard_id: id.into(),
        ..Default::default()
    };
    m.ranges
        .set_owned(vec![dfs_common::sharding::KeyRange {
            start: String::new(),
            end: None,
        }])
        .unwrap();
    m.chunk_servers
        .insert(SERVER.into(), ChunkServerStatus::default());
    m
}

fn blocks(f: Option<&FileMetadata>) -> BTreeSet<String> {
    f.map(|f| f.blocks.iter().map(|b| b.block_id.clone()).collect())
        .unwrap_or_default()
}

impl World {
    fn new() -> Self {
        World {
            shards: [shard("A"), shard("B")],
            now: 0,
            used: BTreeSet::new(),
            disk: BTreeSet::new(),
            rename: Rename::Idle,
            readers: BTreeSet::new(),
        }
    }

    fn fingerprint(&self) -> String {
        let per_shard: Vec<_> = self
            .shards
            .iter()
            .enumerate()
            .map(|(i, m)| {
                let writes: BTreeSet<_> = m
                    .writes
                    .iter()
                    .map(|(id, w)| (id.clone(), w.sealed))
                    .collect();
                let mut seen: Vec<_> = m.copy_tracker.garbage_seen.iter().collect();
                seen.sort();
                let records: Vec<_> = m
                    .transaction_records
                    .values()
                    .map(|r| format!("{:?}", r.state))
                    .collect();
                format!(
                    "{:?}|{:?}|{:?}|{:?}|{:?}",
                    blocks(m.files.get(path(i))),
                    writes,
                    m.garbage.keys().collect::<Vec<_>>(),
                    seen,
                    records
                )
            })
            .collect();
        format!(
            "{:?}|{}|{:?}|{:?}|{:?}|{:?}",
            per_shard, self.now, self.used, self.disk, self.rename, self.readers
        )
    }

    fn apply(&mut self, s: usize, cmd: MasterCommand) {
        apply_master_command(&mut self.shards[s], &cmd);
    }

    fn complete(&mut self, s: usize, b: &str, stage_only: bool) -> bool {
        self.apply(
            s,
            MasterCommand::CompleteFile {
                path: path(s).into(),
                size: 1,
                etag_md5: Some(b.into()),
                created_at_ms: Some(1),
                blocks: vec![BlockReport {
                    block_id: b.into(),
                    blake3: vec![1; 32],
                    shard_blake3: vec![],
                    actual_size: 1,
                    locations: vec![SERVER.into()],
                }],
                writer_id: b.into(),
                precondition: None,
                attributes: Default::default(),
                stage_only,
                part_of: String::new(),
                container: String::new(),
            },
        );
        self.shards[s]
            .op_outcomes
            .take(&crate::simple_raft::complete_outcome_key(b))
            == Some(Ok(()))
    }

    fn stage(&mut self, s: usize, b: &'static str) -> bool {
        if self.used.contains(b) {
            return false;
        }
        self.apply(
            s,
            MasterCommand::CreateFile {
                path: path(s).into(),
                ec_data_shards: 0,
                ec_parity_shards: 0,
                writer_id: b.into(),
                precondition: None,
            },
        );
        self.apply(
            s,
            MasterCommand::AllocateBlock {
                path: path(s).into(),
                block_id: b.into(),
                locations: vec![SERVER.into()],
                writer_id: b.into(),
            },
        );
        self.used.insert(b);
        self.disk.insert(b.into());
        true
    }

    fn publish(&mut self, s: usize, b: &str) -> bool {
        if !self.shards[s].writes.contains_key(b) {
            return false;
        }
        self.complete(s, b, false)
    }

    fn compose(&mut self, s: usize, b1: &str, b2: &str) -> bool {
        if b1 >= b2
            || !self.shards[s].writes.contains_key(b1)
            || !self.shards[s].writes.contains_key(b2)
        {
            return false;
        }
        if !self.complete(s, b1, true) || !self.complete(s, b2, true) {
            return false;
        }
        self.apply(
            s,
            MasterCommand::ComposeFile(Box::new(ComposeFileRequest {
                path: path(s).into(),
                writer_id: format!("{}+{}", b1, b2),
                parts: [b1, b2]
                    .map(|b| ComposePart {
                        writer_id_prefix: b.into(),
                        etag_md5: b.into(),
                    })
                    .to_vec(),
                etag_md5: "composed".into(),
                created_at_ms: 1,
                ..Default::default()
            })),
        );
        let key = crate::simple_raft::complete_outcome_key(&format!("{}+{}", b1, b2));
        self.shards[s].op_outcomes.take(&key) == Some(Ok(()))
    }

    fn abort(&mut self, s: usize, b: &str) -> bool {
        if !self.shards[s].writes.contains_key(b) {
            return false;
        }
        self.apply(
            s,
            MasterCommand::AbortWrite {
                path: path(s).into(),
                writer_id: b.into(),
                prefix: false,
            },
        );
        true
    }

    fn delete(&mut self, s: usize) -> bool {
        if !self.shards[s].files.contains_key(path(s)) {
            return false;
        }
        self.apply(
            s,
            MasterCommand::DeleteFile {
                path: path(s).into(),
                op_id: "delete".into(),
                empty_prefix: String::new(),
                also_delete: vec![],
            },
        );
        self.shards[s].op_outcomes.take("delete") == Some(Ok(()))
    }

    fn rename_commit(&mut self) -> bool {
        let Some(source) = self.shards[0].files.get(path(0)).cloned() else {
            return false;
        };
        if self.rename != Rename::Idle || self.shards[1].files.contains_key(path(1)) {
            return false;
        }
        let mut dest = source;
        dest.path = path(1).into();
        self.apply(
            0,
            MasterCommand::CreateTransactionRecord {
                record: TransactionRecord::new_rename(
                    TX.into(),
                    path(0).into(),
                    path(1).into(),
                    "A".into(),
                    "B".into(),
                    dest.clone(),
                ),
            },
        );
        if self.shards[0].op_outcomes.take(TX) != Some(Ok(())) {
            return false;
        }
        self.apply(
            0,
            MasterCommand::UpdateTransactionState {
                tx_id: TX.into(),
                new_state: TxState::Prepared,
                only_from: None,
            },
        );
        self.apply(
            1,
            MasterCommand::CreateTransactionRecord {
                record: TransactionRecord::new_participant(
                    TX.into(),
                    "A".into(),
                    "B".into(),
                    path(1).into(),
                    dest,
                ),
            },
        );
        assert_eq!(self.shards[1].op_outcomes.take(TX), Some(Ok(())));
        self.apply(
            0,
            MasterCommand::UpdateTransactionState {
                tx_id: TX.into(),
                new_state: TxState::CommitDecided,
                only_from: Some(TxState::Prepared),
            },
        );
        let op = self.shards[1].transaction_records[TX].operations[0].clone();
        self.apply(
            1,
            MasterCommand::ApplyTransactionOperation {
                tx_id: TX.into(),
                operation: op,
            },
        );
        self.apply(
            1,
            MasterCommand::UpdateTransactionState {
                tx_id: TX.into(),
                new_state: TxState::Committed,
                only_from: None,
            },
        );
        self.rename = Rename::Moving;
        true
    }

    fn rename_finish(&mut self) -> bool {
        if self.rename != Rename::Moving {
            return false;
        }
        let op = self.shards[0].transaction_records[TX]
            .operations
            .iter()
            .find(|op| matches!(op.op_type, TxOpType::Delete { .. }))
            .cloned()
            .unwrap();
        self.apply(
            0,
            MasterCommand::ApplyTransactionOperation {
                tx_id: TX.into(),
                operation: op,
            },
        );
        self.rename = Rename::Done;
        true
    }

    fn read_start(&mut self, s: usize) -> bool {
        let m = &self.shards[s];
        if m.is_moving_away(path(s)) {
            return false;
        }
        let Some(f) = m.files.get(path(s)) else {
            return false;
        };
        for b in &f.blocks {
            self.readers.insert((b.block_id.clone(), self.now));
        }
        true
    }

    fn tick(&mut self) -> bool {
        if self.now >= bounds().1 || self.readers.iter().any(|(_, t)| self.now + 1 - t > G) {
            return false;
        }
        self.now += 1;
        true
    }

    fn collect(&mut self, s: usize) -> bool {
        let m = &mut self.shards[s];
        if m.garbage.is_empty() {
            return false;
        }
        let due = m.collect_garbage(self.now * TICK_MS, G * TICK_MS);
        for cmd in m.pending_commands.remove(SERVER).unwrap_or_default() {
            assert_eq!(cmd.r#type, 2, "only DELETEs are queued");
            self.disk.remove(&cmd.block_id);
            m.confirm_deletes(SERVER, std::slice::from_ref(&cmd.block_id));
        }
        if !due.is_empty() {
            apply_master_command(m, &MasterCommand::ForgetGarbage { block_ids: due });
        }
        true
    }

    fn new_leader(&mut self, s: usize) -> bool {
        let seen = &mut self.shards[s].copy_tracker.garbage_seen;
        if seen.is_empty() {
            return false;
        }
        seen.clear();
        true
    }

    fn invariants(&self) -> Result<(), String> {
        for (i, m) in self.shards.iter().enumerate() {
            if !m.is_moving_away(path(i)) {
                for b in blocks(m.files.get(path(i))) {
                    if !self.disk.contains(&b) {
                        return Err(format!("Listed: shard {} lists deleted {}", i, b));
                    }
                }
            }
            for w in m.writes.values() {
                for b in &w.blocks {
                    if !self.disk.contains(&b.block_id) {
                        return Err(format!(
                            "Listed: a staged write of shard {} has deleted {}",
                            i, b.block_id
                        ));
                    }
                }
            }
        }
        for (b, start) in &self.readers {
            if !self.disk.contains(b) {
                return Err(format!("ReadsComplete: a read from {} lost {}", start, b));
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

fn explore() -> Result<Stats, String> {
    let mut stats = Stats::default();
    let start = World::new();
    let mut seen = HashSet::from([start.fingerprint()]);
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
            try_move(format!("Delete({})", s), &|w| w.delete(s));
            try_move(format!("ReadStart({})", s), &|w| w.read_start(s));
            try_move(format!("Collect({})", s), &|w| w.collect(s));
            try_move(format!("NewLeader({})", s), &|w| w.new_leader(s));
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
            if next
                .readers
                .iter()
                .any(|(b, _)| next.shards.iter().any(|m| m.garbage.contains_key(b)))
            {
                stats.reads_outlived_discard += 1;
            }
            let mut trace = trace.clone();
            trace.push(label);
            next.invariants()
                .map_err(|e| format!("{} after {:?}", e, trace))?;
            if seen.insert(next.fingerprint()) {
                queue.push_back((next, trace));
            }
        }
    }
    Ok(stats)
}

#[test]
fn test_block_gc_code_conforms_to_model() {
    let stats = explore().unwrap_or_else(|e| panic!("{}", e));
    println!("{:?}", stats);
    assert!(stats.deleted > 0, "{:?}", stats);
    assert!(stats.renamed > 0, "{:?}", stats);
    assert!(stats.composed > 0, "{:?}", stats);
    assert!(stats.reads_outlived_discard > 0, "{:?}", stats);
}
