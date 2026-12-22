//! Checks bucket deletion against formal/tla/BucketDelete.tla
//! (BucketDelete.cfg: two writers).
//!
//! The bucket `/b/` is a MasterState driven by `apply_master_command`. Its
//! marker `/b/.s3keep` and its policy `/b/.s3_bucket_policy` are files.
//! CheckBucket is the gateway's lookup of the marker; Stage is CreateFile
//! and AllocateBlock of `/b/<writer>`; Commit is CompleteFile with the
//! marker as container; DeleteObject is DeleteFile; DeleteBucket is
//! DeleteFile of the marker with empty_prefix `/b/` and the policy in
//! also_delete, as the gateway sends it; CreateBucket publishes the marker
//! (and a policy) again. The test explores every reachable state and
//! checks NoOrphans on the real state: without the marker, no file is
//! under `/b/`.

use crate::dfs::BlockReport;
use crate::master::MasterState;
use crate::simple_raft::{apply_master_command, complete_outcome_key, MasterCommand};
use std::collections::{HashSet, VecDeque};

const WRITERS: [&str; 2] = ["w1", "w2"];
const PREFIX: &str = "/b/";
const MARKER: &str = "/b/.s3keep";
const POLICY: &str = "/b/.s3_bucket_policy";

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Pc {
    Idle,
    Checked,
    Staged,
    Done,
}

#[derive(Clone)]
struct World {
    state: MasterState,
    pc: [Pc; 2],
}

#[derive(Default, Debug)]
struct Stats {
    states: usize,
    commits: usize,
    commits_refused_without_bucket: usize,
    deletes_refused_not_empty: usize,
    buckets_deleted: usize,
    buckets_created: usize,
}

fn object(w: usize) -> String {
    format!("{}{}", PREFIX, WRITERS[w])
}

fn complete(path: &str, writer_id: &str, block: &str, container: &str) -> MasterCommand {
    MasterCommand::CompleteFile {
        path: path.into(),
        size: 1,
        etag_md5: Some(writer_id.into()),
        created_at_ms: Some(1),
        blocks: vec![BlockReport {
            block_id: block.into(),
            blake3: vec![1; 32],
            shard_blake3: vec![],
            actual_size: 1,
            locations: vec!["cs1".into()],
        }],
        writer_id: writer_id.into(),
        precondition: None,
        attributes: Default::default(),
        stage_only: false,
        part_of: String::new(),
        container: container.into(),
    }
}

/// Stages a one-block write of `path`.
fn stage(state: &mut MasterState, path: &str, writer_id: &str, block: &str) {
    apply_master_command(
        state,
        &MasterCommand::CreateFile {
            path: path.into(),
            ec_data_shards: 0,
            ec_parity_shards: 0,
            writer_id: writer_id.into(),
            precondition: None,
        },
    );
    assert_eq!(state.op_outcomes.take(writer_id), Some(Ok(())));
    apply_master_command(
        state,
        &MasterCommand::AllocateBlock {
            path: path.into(),
            block_id: block.into(),
            locations: vec!["cs1".into()],
            writer_id: writer_id.into(),
        },
    );
}

/// Publishes a file with no container.
fn publish(state: &mut MasterState, path: &str, writer_id: &str) {
    let block = format!("{}-block", writer_id);
    stage(state, path, writer_id, &block);
    apply_master_command(state, &complete(path, writer_id, &block, ""));
    assert_eq!(
        state.op_outcomes.take(&complete_outcome_key(writer_id)),
        Some(Ok(()))
    );
}

impl World {
    fn new() -> Self {
        let mut state = MasterState::default();
        state
            .ranges
            .set_owned(vec![dfs_common::sharding::KeyRange {
                start: String::new(),
                end: None,
            }])
            .unwrap();
        let mut world = World {
            state,
            pc: [Pc::Idle; 2],
        };
        world.create_bucket();
        world
    }

    fn bucket(&self) -> bool {
        self.state.files.contains_key(MARKER)
    }

    fn fingerprint(&self) -> String {
        let mut files: Vec<&String> = self.state.files.keys().collect();
        files.sort();
        let writes: Vec<&String> = self.state.writes.keys().collect();
        format!("{:?}|{:?}|{:?}", files, writes, self.pc)
    }

    fn create_bucket(&mut self) -> bool {
        if self.bucket() {
            return false;
        }
        publish(&mut self.state, MARKER, "marker");
        publish(&mut self.state, POLICY, "policy");
        true
    }

    fn check_bucket(&mut self, w: usize) -> bool {
        if self.pc[w] != Pc::Idle || !self.bucket() {
            return false;
        }
        self.pc[w] = Pc::Checked;
        true
    }

    fn stage(&mut self, w: usize) -> bool {
        if self.pc[w] != Pc::Checked {
            return false;
        }
        stage(&mut self.state, &object(w), WRITERS[w], WRITERS[w]);
        self.pc[w] = Pc::Staged;
        true
    }

    fn commit(&mut self, w: usize, stats: &mut Stats) -> bool {
        if self.pc[w] != Pc::Staged {
            return false;
        }
        let cmd = complete(&object(w), WRITERS[w], WRITERS[w], MARKER);
        apply_master_command(&mut self.state, &cmd);
        match self
            .state
            .op_outcomes
            .take(&complete_outcome_key(WRITERS[w]))
        {
            Some(Ok(())) => stats.commits += 1,
            Some(Err(e)) if e.starts_with(crate::master::NO_SUCH_CONTAINER) => {
                stats.commits_refused_without_bucket += 1
            }
            _ => {}
        }
        self.pc[w] = Pc::Done;
        true
    }

    fn delete(&mut self, path: &str, empty_prefix: &str, also_delete: Vec<String>) -> bool {
        if !self.state.files.contains_key(path) {
            return false;
        }
        apply_master_command(
            &mut self.state,
            &MasterCommand::DeleteFile {
                path: path.into(),
                op_id: "delete".into(),
                empty_prefix: empty_prefix.into(),
                also_delete,
            },
        );
        true
    }

    fn delete_bucket(&mut self, stats: &mut Stats) -> bool {
        if !self.delete(MARKER, PREFIX, vec![POLICY.into()]) {
            return false;
        }
        match self.state.op_outcomes.take("delete") {
            Some(Ok(())) => stats.buckets_deleted += 1,
            Some(Err(e)) if e.starts_with(crate::master::NOT_EMPTY) => {
                stats.deletes_refused_not_empty += 1
            }
            other => panic!("DeleteBucket: {:?}", other),
        }
        true
    }

    fn invariants(&self) -> Result<(), String> {
        if !self.bucket() {
            let orphans: Vec<&String> = self
                .state
                .files
                .keys()
                .filter(|f| f.starts_with(PREFIX))
                .collect();
            if !orphans.is_empty() {
                return Err(format!("NoOrphans: a deleted bucket holds {:?}", orphans));
            }
        }
        Ok(())
    }
}

fn explore() -> Result<Stats, String> {
    let mut stats = Stats::default();
    let start = World::new();
    let mut seen = HashSet::from([start.fingerprint()]);
    let mut queue = VecDeque::from([(start, Vec::<String>::new())]);
    while let Some((world, trace)) = queue.pop_front() {
        stats.states += 1;
        let mut moves: Vec<(String, World)> = Vec::new();
        let mut try_move = |label: String, f: &mut dyn FnMut(&mut World) -> bool| {
            let mut w = world.clone();
            if f(&mut w) {
                moves.push((label, w));
            }
        };
        for w in 0..WRITERS.len() {
            try_move(format!("CheckBucket({})", w), &mut |x| x.check_bucket(w));
            try_move(format!("Stage({})", w), &mut |x| x.stage(w));
            try_move(format!("Commit({})", w), &mut |x| x.commit(w, &mut stats));
            try_move(format!("DeleteObject({})", w), &mut |x| {
                x.delete(&object(w), "", vec![])
            });
        }
        try_move("DeleteBucket".into(), &mut |x| x.delete_bucket(&mut stats));
        try_move("CreateBucket".into(), &mut |x| {
            let created = x.create_bucket();
            stats.buckets_created += usize::from(created);
            created
        });
        for (label, next) in moves {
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
fn test_bucket_delete_code_conforms_to_model() {
    let stats = explore().unwrap_or_else(|e| panic!("{}", e));
    println!("{:?}", stats);
    assert!(stats.commits > 0, "{:?}", stats);
    assert!(stats.commits_refused_without_bucket > 0, "{:?}", stats);
    assert!(stats.deletes_refused_not_empty > 0, "{:?}", stats);
    assert!(stats.buckets_deleted > 0, "{:?}", stats);
    assert!(stats.buckets_created > 0, "{:?}", stats);
}

#[test]
fn test_deleting_a_bucket_aborts_its_staged_writes() {
    let mut world = World::new();
    assert!(world.check_bucket(0) && world.stage(0));
    let mut stats = Stats::default();
    assert!(world.delete_bucket(&mut stats));
    assert_eq!(stats.buckets_deleted, 1);
    assert!(world.state.writes.is_empty(), "the staged write is aborted");
    assert!(
        world.state.garbage.contains_key(WRITERS[0]),
        "its block is garbage"
    );
    assert!(
        !world.state.files.contains_key(POLICY),
        "the policy is gone"
    );
}
