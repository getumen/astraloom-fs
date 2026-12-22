//! Checks the Master's Raft apply against formal/tla/ObjectPut.tla.
//!
//! The test enumerates every interleaving of the model's actions for the
//! configuration of ObjectPut.cfg (writers w1 and w2, one PUT each, at most
//! one delete) and runs each one through `apply_master_command`, the code a
//! Master runs for a committed Raft entry. After every step it checks the
//! model's invariants on the real state:
//!
//! - Consistent: the published version's data (its block) and metadata
//!   (attributes, etag) come from the same write;
//! - NoSpuriousAbsence: after a successful PUT, the object is missing only
//!   after a successful delete;
//! - PreconditionsHold: a CompleteFile succeeds only if its precondition
//!   holds for the version current just before it.
//!
//! Model actions and commands:
//!
//! - Stage(w, p) is CreateFile with precondition p, then AllocateBlock. The
//!   code also refuses a CreateFile whose precondition fails at that point,
//!   an early refusal the model does not have; the write then ends, which
//!   only removes behaviours.
//! - Commit(w) is CompleteFile with the same precondition.
//! - Delete is DeleteFile.
//! - Retry(w) applies w's CompleteFile again after it succeeded, as a
//!   client does when the reply is lost; RetriesSucceed: it reports success
//!   and changes neither the object nor the staged writes.
//!
//! A Stage with precondition "match" is run twice: with etag_match (S3
//! If-Match) and with generation_match (GCS ifGenerationMatch, which the
//! gateway takes as x-goog-if-generation-match); one with
//! generation_match 0 is the model's "absent". Each write has its own etag
//! here, so etag_match identifies a version as the model's "match" does. With real ETags (content MD5) two versions of
//! the same content share one, and If-Match cannot tell them apart; S3 has
//! the same limit. generation_match identifies the version.

use crate::dfs::write_precondition::Condition;
use crate::dfs::{BlockReport, WritePrecondition};
use crate::master::MasterState;
use crate::simple_raft::{apply_master_command, complete_outcome_key, MasterCommand};

const PATH: &str = "/b/k";
const WRITERS: [&str; 2] = ["w1", "w2"];
const MAX_DELETES: usize = 1;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Pre {
    None,
    Absent,
    Match,
    /// generation_match with the generation the writer saw (0: absent).
    Generation,
}

#[derive(Clone, Debug)]
enum Action {
    Stage(usize, Pre),
    Commit(usize),
    Delete,
    Retry(usize),
}

#[derive(Clone, Copy, PartialEq)]
enum Pc {
    Idle,
    Staged,
    Done,
}

/// The model's control state, kept next to the real MasterState.
struct Run {
    state: MasterState,
    pc: [Pc; 2],
    pre: [Pre; 2],
    /// etag of the version the writer saw when it chose Match.
    seen: [String; 2],
    /// generation of the version the writer saw (0: none).
    seen_generation: [u64; 2],
    deletes: usize,
    /// A PUT succeeded and no delete followed (ghost).
    present: bool,
    /// The writer's commit succeeded.
    installed: [bool; 2],
    retried: [bool; 2],
    stats: Stats,
}

/// What the behaviours exercised, so the test cannot pass vacuously.
#[derive(Default, Clone, Copy, Debug)]
struct Stats {
    behaviours: usize,
    commits: usize,
    refused_commits: usize,
    refused_creates: usize,
    overwrites: usize,
    retries_after_overwrite: usize,
}

impl std::ops::AddAssign for Stats {
    fn add_assign(&mut self, o: Stats) {
        self.behaviours += o.behaviours;
        self.commits += o.commits;
        self.refused_commits += o.refused_commits;
        self.refused_creates += o.refused_creates;
        self.overwrites += o.overwrites;
        self.retries_after_overwrite += o.retries_after_overwrite;
    }
}

fn precondition(pre: Pre, seen: &str, seen_generation: u64) -> Option<WritePrecondition> {
    let condition = match pre {
        Pre::None => return None,
        Pre::Absent => Condition::MustNotExist(true),
        Pre::Match => Condition::EtagMatch(seen.to_string()),
        Pre::Generation => Condition::GenerationMatch(seen_generation),
    };
    Some(WritePrecondition {
        condition: Some(condition),
    })
}

fn block(w: usize) -> String {
    format!("block-{}", WRITERS[w])
}

impl Run {
    fn new() -> Self {
        let mut state = MasterState::default();
        state
            .ranges
            .set_owned(vec![dfs_common::sharding::KeyRange {
                start: String::new(),
                end: None,
            }])
            .unwrap();
        Run {
            state,
            pc: [Pc::Idle; 2],
            pre: [Pre::None; 2],
            seen: Default::default(),
            seen_generation: [0; 2],
            deletes: 0,
            present: false,
            installed: [false; 2],
            retried: [false; 2],
            stats: Stats::default(),
        }
    }

    fn current_generation(&self) -> u64 {
        self.state.files.get(PATH).map_or(0, |f| f.generation)
    }

    fn current_etag(&self) -> Option<String> {
        self.state.files.get(PATH).map(|f| f.etag_md5.clone())
    }

    fn enabled(&self) -> Vec<Action> {
        let mut actions = Vec::new();
        for w in 0..WRITERS.len() {
            match self.pc[w] {
                Pc::Idle => {
                    actions.push(Action::Stage(w, Pre::None));
                    actions.push(Action::Stage(w, Pre::Absent));
                    actions.push(Action::Stage(w, Pre::Generation));
                    if self.state.files.contains_key(PATH) {
                        actions.push(Action::Stage(w, Pre::Match));
                    }
                }
                Pc::Staged => actions.push(Action::Commit(w)),
                Pc::Done => {}
            }
            if self.installed[w] && !self.retried[w] {
                actions.push(Action::Retry(w));
            }
        }
        if self.deletes < MAX_DELETES {
            actions.push(Action::Delete);
        }
        actions
    }

    fn step(&mut self, action: &Action) -> Result<(), String> {
        match *action {
            Action::Stage(w, pre) => {
                let writer_id = WRITERS[w].to_string();
                self.pre[w] = pre;
                self.seen[w] = self.current_etag().unwrap_or_default();
                self.seen_generation[w] = self.current_generation();
                apply_master_command(
                    &mut self.state,
                    &MasterCommand::CreateFile {
                        path: PATH.into(),
                        ec_data_shards: 0,
                        ec_parity_shards: 0,
                        writer_id: writer_id.clone(),
                        precondition: precondition(pre, &self.seen[w], self.seen_generation[w]),
                    },
                );
                let created = self.state.op_outcomes.take(&writer_id);
                if created != Some(Ok(())) {
                    self.stats.refused_creates += 1;
                    self.pc[w] = Pc::Done;
                    return Ok(());
                }
                apply_master_command(
                    &mut self.state,
                    &MasterCommand::AllocateBlock {
                        path: PATH.into(),
                        block_id: block(w),
                        locations: vec!["cs1".into()],
                        writer_id,
                    },
                );
                self.pc[w] = Pc::Staged;
            }
            Action::Commit(w) => {
                let writer_id = WRITERS[w].to_string();
                let before = self.current_etag();
                let before_generation = self.current_generation();
                let cmd = self.complete(w);
                apply_master_command(&mut self.state, &cmd);
                let outcome = self
                    .state
                    .op_outcomes
                    .take(&complete_outcome_key(&writer_id))
                    .ok_or("CompleteFile recorded no outcome")?;
                if outcome.is_ok() {
                    let holds = match self.pre[w] {
                        Pre::None => true,
                        Pre::Absent => before.is_none(),
                        Pre::Match => before.as_deref() == Some(self.seen[w].as_str()),
                        Pre::Generation => before_generation == self.seen_generation[w],
                    };
                    if !holds {
                        return Err(format!(
                            "PreconditionsHold: {} committed with {:?}, current was {:?}",
                            writer_id, self.pre[w], before
                        ));
                    }
                    self.present = true;
                    self.installed[w] = true;
                    self.stats.commits += 1;
                    self.stats.overwrites += usize::from(before.is_some());
                } else {
                    self.stats.refused_commits += 1;
                }
                self.pc[w] = Pc::Done;
            }
            Action::Retry(w) => {
                self.retried[w] = true;
                let writer_id = WRITERS[w];
                let (file, writes) = (
                    self.state.files.get(PATH).cloned(),
                    self.state.writes.clone(),
                );
                if file.as_ref().is_some_and(|f| f.writer_id != writer_id) {
                    self.stats.retries_after_overwrite += 1;
                }
                let cmd = self.complete(w);
                apply_master_command(&mut self.state, &cmd);
                let outcome = self
                    .state
                    .op_outcomes
                    .take(&complete_outcome_key(writer_id));
                if outcome != Some(Ok(())) {
                    return Err(format!(
                        "RetriesSucceed: the retry of {}'s successful commit reported {:?}",
                        writer_id, outcome
                    ));
                }
                if self.state.files.get(PATH) != file.as_ref() || self.state.writes != writes {
                    return Err(format!(
                        "RetriesSucceed: the retry of {} changed the state",
                        writer_id
                    ));
                }
            }
            Action::Delete => {
                self.deletes += 1;
                apply_master_command(
                    &mut self.state,
                    &MasterCommand::DeleteFile {
                        path: PATH.into(),
                        op_id: "delete".into(),
                        empty_prefix: String::new(),
                        also_delete: vec![],
                    },
                );
                if self.state.op_outcomes.take("delete") == Some(Ok(())) {
                    self.present = false;
                }
            }
        }
        self.invariants()
    }

    /// w's CompleteFile.
    fn complete(&self, w: usize) -> MasterCommand {
        let writer_id = WRITERS[w].to_string();
        MasterCommand::CompleteFile {
            path: PATH.into(),
            size: 1,
            etag_md5: Some(format!("etag-{}", writer_id)),
            created_at_ms: Some(1),
            blocks: vec![BlockReport {
                block_id: block(w),
                blake3: vec![1; 32],
                shard_blake3: vec![],
                actual_size: 1,
                locations: vec!["cs1".into()],
            }],
            writer_id: writer_id.clone(),
            precondition: precondition(self.pre[w], &self.seen[w], self.seen_generation[w]),
            attributes: [("writer".to_string(), writer_id.clone())].into(),
            stage_only: false,
            part_of: String::new(),
            container: String::new(),
        }
    }

    fn invariants(&self) -> Result<(), String> {
        match self.state.files.get(PATH) {
            Some(f) => {
                let writer = f.attributes.get("writer").cloned().unwrap_or_default();
                let blocks: Vec<&str> = f.blocks.iter().map(|b| b.block_id.as_str()).collect();
                if blocks != [format!("block-{}", writer)]
                    || f.etag_md5 != format!("etag-{}", writer)
                    || f.writer_id != writer
                {
                    return Err(format!(
                        "Consistent: blocks {:?} with metadata of {:?}",
                        blocks, writer
                    ));
                }
            }
            None if self.present => {
                return Err("NoSpuriousAbsence: the object vanished without a delete".into())
            }
            None => {}
        }
        Ok(())
    }
}

/// Runs every interleaving that extends `prefix`, adding up what the
/// complete behaviours (leaves) exercised.
fn explore(prefix: &mut Vec<Action>) -> Result<Stats, String> {
    let mut run = Run::new();
    for (i, action) in prefix.iter().enumerate() {
        run.step(action)
            .map_err(|e| format!("{} after {:?}", e, &prefix[..=i]))?;
    }
    let enabled = run.enabled();
    if enabled.is_empty() {
        return Ok(Stats {
            behaviours: 1,
            ..run.stats
        });
    }
    let mut total = Stats::default();
    for action in enabled {
        prefix.push(action);
        total += explore(prefix)?;
        prefix.pop();
    }
    Ok(total)
}

#[test]
fn test_raft_apply_conforms_to_object_put_model() {
    let stats = explore(&mut Vec::new()).unwrap_or_else(|e| panic!("{}", e));
    println!("{:?}", stats);
    assert!(stats.behaviours >= 100, "{:?}", stats);
    assert!(
        stats.overwrites > 0,
        "no behaviour overwrote an object: {:?}",
        stats
    );
    assert!(
        stats.refused_commits > 0,
        "no commit was refused: {:?}",
        stats
    );
    assert!(
        stats.retries_after_overwrite > 0,
        "no retry came after another writer's commit: {:?}",
        stats
    );
    assert!(
        stats.refused_creates > 0,
        "no create was refused: {:?}",
        stats
    );
}
