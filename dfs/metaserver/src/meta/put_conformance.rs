//! Checks the publishing of versions against formal/tla/ObjectPut.tla.
//!
//! The test enumerates every interleaving of the model's actions for the
//! configuration of ObjectPut.cfg (writers w1 and w2, one PUT each, at most
//! one delete) and evaluates each one as the leader of the path's range does.
//! After every step it checks the model's invariants on the stored state:
//!
//! - Consistent: the published version's data (its block) and metadata
//!   (attributes, etag) come from the same write;
//! - NoSpuriousAbsence: after a successful PUT, the object is missing only
//!   after a successful delete;
//! - PreconditionsHold: a write is completed only if its precondition
//!   holds for the version current just before it.
//!
//! Model actions and operations:
//!
//! - Stage(w, p) is Create with precondition p, then Allocate. The code also
//!   refuses a Create whose precondition fails at that point, an early refusal
//!   the model does not have; the write then ends, which only removes
//!   behaviours.
//! - Commit(w) is Complete with the same precondition.
//! - Delete is Delete.
//! - Retry(w) is w's Complete again after it succeeded: the same request, as a
//!   client sends it when the reply is lost, and then another one for the same
//!   write, as S3 allows. RetriesSucceed: both report success and change
//!   neither the object nor the staged writes.
//!
//! A Stage with precondition "match" is run twice: with etag_match (S3
//! If-Match) and with generation_match (GCS ifGenerationMatch, which the
//! gateway takes as x-goog-if-generation-match); one with
//! generation_match 0 is the model's "absent". Each write has its own etag
//! here, so etag_match identifies a version as the model's "match" does. With real ETags (content MD5) two versions of
//! the same content share one, and If-Match cannot tell them apart; S3 has
//! the same limit. generation_match identifies the version.

use super::fork::{complete, Fork};
use super::*;
use crate::dfs::write_precondition::Condition;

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

/// The model's control state, kept next to the real metadata.
struct Run {
    store: Fork,
    /// Requests of the successful commits.
    ids: [Option<RequestId>; 2],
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

impl Run {
    fn new() -> Self {
        Run {
            store: Fork::default(),
            ids: [None, None],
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
        self.store.file(PATH).map_or(0, |f| f.generation)
    }

    fn current_etag(&self) -> Option<String> {
        self.store.file(PATH).map(|f| f.etag_md5)
    }

    fn enabled(&self) -> Vec<Action> {
        let mut actions = Vec::new();
        for w in 0..WRITERS.len() {
            match self.pc[w] {
                Pc::Idle => {
                    actions.push(Action::Stage(w, Pre::None));
                    actions.push(Action::Stage(w, Pre::Absent));
                    actions.push(Action::Stage(w, Pre::Generation));
                    if self.store.file(PATH).is_some() {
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
                self.pre[w] = pre;
                self.seen[w] = self.current_etag().unwrap_or_default();
                self.seen_generation[w] = self.current_generation();
                let create = Op::Create {
                    writer_id: WRITERS[w].into(),
                    ec: (0, 0),
                    precondition: precondition(pre, &self.seen[w], self.seen_generation[w]),
                };
                if self.store.request(PATH, create, 1).is_err() {
                    self.stats.refused_creates += 1;
                    self.pc[w] = Pc::Done;
                    return Ok(());
                }
                // The write is there: this adds its block.
                self.store.stage(PATH, WRITERS[w], &["cs1"], 1);
                self.pc[w] = Pc::Staged;
            }
            Action::Commit(w) => {
                let writer_id = WRITERS[w];
                let before = self.current_etag();
                let before_generation = self.current_generation();
                let outcome = self.store.request(PATH, self.complete(w), 1);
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
                    self.ids[w] = Some(self.store.id());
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
                let staged = |store: &Fork| Reader(&store.view()).all_staged(PATH, "").unwrap();
                let (file, writes) = (self.store.file(PATH), staged(&self.store));
                if file.as_ref().is_some_and(|f| f.writer_id != writer_id) {
                    self.stats.retries_after_overwrite += 1;
                }
                let same = self.ids[w].clone().unwrap();
                for another in [false, true] {
                    let op = self.complete(w);
                    let outcome = if another {
                        self.store.request(PATH, op, 1)
                    } else {
                        self.store.attempt(PATH, same.clone(), op, 1)
                    };
                    let version =
                        |r: &Reply| matches!(r, Reply::Version(v) if v.writer_id == writer_id);
                    if !outcome.as_ref().is_ok_and(version) {
                        return Err(format!(
                            "RetriesSucceed: the retry of {writer_id}'s successful commit reported {outcome:?}"
                        ));
                    }
                    if self.store.file(PATH) != file || staged(&self.store) != writes {
                        return Err(format!(
                            "RetriesSucceed: the retry of {writer_id} changed the state"
                        ));
                    }
                }
            }
            Action::Delete => {
                self.deletes += 1;
                if self.store.request(PATH, Op::Delete, 1).is_ok() {
                    self.present = false;
                }
            }
        }
        self.invariants()
    }

    fn complete(&self, w: usize) -> Op {
        let mut op = complete(WRITERS[w], &["cs1"]);
        if let Op::Complete {
            precondition: with,
            attributes,
            ..
        } = &mut op
        {
            *with = precondition(self.pre[w], &self.seen[w], self.seen_generation[w]);
            attributes.insert("writer".into(), WRITERS[w].into());
        }
        op
    }

    fn invariants(&self) -> Result<(), String> {
        match self.store.file(PATH) {
            Some(f) => {
                let writer = f.attributes.get("writer").cloned().unwrap_or_default();
                let blocks: Vec<&str> = f.blocks.iter().map(|b| b.block_id.as_str()).collect();
                if blocks != [&writer] || f.etag_md5 != writer || f.writer_id != writer {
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
