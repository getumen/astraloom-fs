//! Checks cross-shard rename against formal/tla/RenameConcurrent.tla
//! (RenameConcurrent.cfg: two renames of one file, a delete of the source
//! and a create of the destination; every message arrives).
//!
//! The source shard A and the destination shard B are MasterStates driven
//! by `apply_master_command`. The coordinator's steps are the Raft entries
//! the rename handler in master.rs proposes, in its order:
//!
//! - Begin: read the source (the handler fails if it is missing), then
//!   CreateTransactionRecord (`TransactionRecord::new_rename`) on A, which is
//!   created aborted if the source is gone or locked;
//! - MarkPrepared: UpdateTransactionState(Prepared) on A;
//! - Prepare: the participant's CreateTransactionRecord
//!   (`TransactionRecord::new_participant`) on B, created aborted if the
//!   destination exists or is locked; on failure the coordinator aborts the
//!   transaction on B and on A and replies failure; on success the
//!   coordinator records CommitDecided on A in the same step;
//! - CommitApply, CommitState: CommitTransaction at B, which applies the
//!   record's operation, then marks it Committed;
//! - FinishDelete, FinishCommit: ApplyTransactionOperation(Delete) on A,
//!   which commits the record, then SetParticipantAcked on A; the
//!   rename replies success.
//!
//! The client delete is DeleteFile on A; the client create is CreateFile and
//! CompleteFile on B. The test explores every reachable state breadth-first
//! and checks the model's invariants on the real states: AtMostOneWinner,
//! NoDataLoss, RenameMovesContent and NoDuplication.
//!
//! Not covered: lost messages, crashes and recovery (Rename.tla, checked by
//! rename_recovery_conformance.rs).

use crate::dfs::FileMetadata;
use crate::master::{MasterState, TransactionRecord, TxOpType, TxState};
use crate::simple_raft::{apply_master_command, complete_outcome_key, MasterCommand};
use std::collections::{HashSet, VecDeque};

const SRC: &str = "/a/file";
const DST: &str = "/z/file";
const TXS: [&str; 2] = ["t1", "t2"];

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Pc {
    Idle,
    Begun,
    Prepared,
    PartPrepared,
    Applied,
    PartCommitted,
    Deleted,
    Ok,
    Failed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Client {
    Idle,
    Ok,
    Fail,
}

#[derive(Clone)]
struct World {
    a: MasterState,
    b: MasterState,
    pc: [Pc; 2],
    del: Client,
    crt: Client,
}

fn shard(id: &str) -> MasterState {
    let mut s = MasterState {
        shard_id: id.into(),
        ..Default::default()
    };
    s.ranges
        .set_owned(vec![dfs_common::sharding::KeyRange {
            start: String::new(),
            end: None,
        }])
        .unwrap();
    s
}

fn etag(state: &MasterState, path: &str) -> Option<String> {
    state.files.get(path).map(|f| f.etag_md5.clone())
}

impl World {
    fn new() -> Self {
        let mut a = shard("A");
        a.files.insert(
            SRC.into(),
            FileMetadata {
                path: SRC.into(),
                etag_md5: "v1".into(),
                ..Default::default()
            },
        );
        World {
            a,
            b: shard("B"),
            pc: [Pc::Idle; 2],
            del: Client::Idle,
            crt: Client::Idle,
        }
    }

    fn fingerprint(&self) -> String {
        let records = |s: &MasterState| {
            TXS.map(|t| {
                s.transaction_records
                    .get(t)
                    .map(|r| format!("{:?}/{}/{}", r.state, r.applied, r.participant_acked))
            })
        };
        format!(
            "{:?}|{:?}|{:?}|{:?}|{:?}|{:?}|{:?}|{:?}|{}",
            etag(&self.a, SRC),
            etag(&self.b, DST),
            records(&self.a),
            records(&self.b),
            self.pc,
            self.del,
            self.crt,
            etag(&self.a, DST).or(etag(&self.b, SRC)),
            self.a.writes.len() + self.b.writes.len()
        )
    }

    fn update(state: &mut MasterState, tx: &str, new_state: TxState) {
        apply_master_command(
            state,
            &MasterCommand::UpdateTransactionState {
                tx_id: tx.into(),
                new_state,
                only_from: None,
            },
        );
    }

    /// The coordinator aborts on B and on A and replies failure.
    fn abort(&mut self, t: usize) {
        Self::update(&mut self.b, TXS[t], TxState::Aborted);
        Self::update(&mut self.a, TXS[t], TxState::Aborted);
        self.pc[t] = Pc::Failed;
    }

    /// Takes transaction `t`'s next step, if it has one.
    fn step_tx(&mut self, t: usize) -> bool {
        let tx = TXS[t];
        match self.pc[t] {
            Pc::Idle => {
                let Some(source) = self.a.files.get(SRC).cloned() else {
                    self.pc[t] = Pc::Failed;
                    return true;
                };
                let mut dest = source;
                dest.path = DST.into();
                apply_master_command(
                    &mut self.a,
                    &MasterCommand::CreateTransactionRecord {
                        record: TransactionRecord::new_rename(
                            tx.into(),
                            SRC.into(),
                            DST.into(),
                            "A".into(),
                            "B".into(),
                            dest,
                        ),
                    },
                );
                self.pc[t] = match self.a.op_outcomes.take(tx) {
                    Some(Ok(())) => Pc::Begun,
                    _ => Pc::Failed,
                };
            }
            Pc::Begun => {
                Self::update(&mut self.a, tx, TxState::Prepared);
                self.pc[t] = Pc::Prepared;
            }
            Pc::Prepared => {
                let metadata = self.a.transaction_records[tx]
                    .operations
                    .iter()
                    .find_map(|op| match &op.op_type {
                        TxOpType::Create { metadata, .. } => Some(metadata.clone()),
                        _ => None,
                    })
                    .expect("a rename record creates the destination");
                apply_master_command(
                    &mut self.b,
                    &MasterCommand::CreateTransactionRecord {
                        record: TransactionRecord::new_participant(
                            tx.into(),
                            "A".into(),
                            "B".into(),
                            DST.into(),
                            metadata,
                        ),
                    },
                );
                if self.b.op_outcomes.take(tx) == Some(Ok(())) {
                    // The prepare's success, and the coordinator's decision.
                    apply_master_command(
                        &mut self.a,
                        &MasterCommand::UpdateTransactionState {
                            tx_id: tx.into(),
                            new_state: TxState::CommitDecided,
                            only_from: Some(TxState::Prepared),
                        },
                    );
                    self.pc[t] = Pc::PartPrepared;
                } else {
                    self.abort(t);
                }
            }
            Pc::PartPrepared => {
                let op = self.b.transaction_records[tx].operations[0].clone();
                apply_master_command(
                    &mut self.b,
                    &MasterCommand::ApplyTransactionOperation {
                        tx_id: tx.into(),
                        operation: op,
                    },
                );
                self.pc[t] = Pc::Applied;
            }
            Pc::Applied => {
                Self::update(&mut self.b, tx, TxState::Committed);
                self.pc[t] = Pc::PartCommitted;
            }
            Pc::PartCommitted => {
                let op = self.a.transaction_records[tx]
                    .operations
                    .iter()
                    .find(|op| op.shard_id == "A")
                    .cloned()
                    .expect("a rename record deletes the source");
                apply_master_command(
                    &mut self.a,
                    &MasterCommand::ApplyTransactionOperation {
                        tx_id: tx.into(),
                        operation: op,
                    },
                );
                self.pc[t] = Pc::Deleted;
            }
            Pc::Deleted => {
                apply_master_command(
                    &mut self.a,
                    &MasterCommand::SetParticipantAcked { tx_id: tx.into() },
                );
                self.pc[t] = Pc::Ok;
            }
            Pc::Ok | Pc::Failed => return false,
        }
        true
    }

    fn delete(&mut self) -> bool {
        if self.del != Client::Idle {
            return false;
        }
        apply_master_command(
            &mut self.a,
            &MasterCommand::DeleteFile {
                path: SRC.into(),
                op_id: "delete".into(),
                empty_prefix: String::new(),
                also_delete: vec![],
            },
        );
        self.del = match self.a.op_outcomes.take("delete") {
            Some(Ok(())) => Client::Ok,
            _ => Client::Fail,
        };
        true
    }

    fn create(&mut self) -> bool {
        if self.crt != Client::Idle {
            return false;
        }
        self.crt = Client::Fail;
        apply_master_command(
            &mut self.b,
            &MasterCommand::CreateFile {
                path: DST.into(),
                ec_data_shards: 0,
                ec_parity_shards: 0,
                writer_id: "creator".into(),
                precondition: Some(crate::dfs::WritePrecondition {
                    condition: Some(crate::dfs::write_precondition::Condition::MustNotExist(
                        true,
                    )),
                }),
            },
        );
        if self.b.op_outcomes.take("creator") != Some(Ok(())) {
            return true;
        }
        apply_master_command(
            &mut self.b,
            &MasterCommand::CompleteFile {
                path: DST.into(),
                size: 0,
                etag_md5: Some("v2".into()),
                created_at_ms: Some(1),
                blocks: vec![],
                writer_id: "creator".into(),
                precondition: Some(crate::dfs::WritePrecondition {
                    condition: Some(crate::dfs::write_precondition::Condition::MustNotExist(
                        true,
                    )),
                }),
                attributes: Default::default(),
                stage_only: false,
                part_of: String::new(),
                container: String::new(),
            },
        );
        if self.b.op_outcomes.take(&complete_outcome_key("creator")) == Some(Ok(())) {
            self.crt = Client::Ok;
        }
        true
    }

    fn invariants(&self) -> Result<(), String> {
        let src = etag(&self.a, SRC);
        let dst = etag(&self.b, DST);
        let winners =
            self.pc.iter().filter(|p| **p == Pc::Ok).count() + usize::from(self.del == Client::Ok);
        if winners > 1 {
            return Err(format!("AtMostOneWinner: {} winners", winners));
        }
        let v1 = Some("v1".to_string());
        if !(self.del == Client::Ok || src == v1 || dst == v1) {
            return Err("NoDataLoss: the original content is gone".into());
        }
        if self.pc.contains(&Pc::Ok) && dst != v1 {
            return Err(format!(
                "RenameMovesContent: a rename succeeded, destination is {:?}",
                dst
            ));
        }
        let quiescent = self
            .pc
            .iter()
            .all(|p| matches!(p, Pc::Idle | Pc::Ok | Pc::Failed));
        if quiescent && src == v1 && dst == v1 {
            return Err("NoDuplication: the content is at both paths".into());
        }
        Ok(())
    }
}

#[derive(Default, Debug)]
struct Stats {
    states: usize,
    renamed: usize,
    deleted: usize,
    created: usize,
    aborted_by_lock: usize,
}

fn explore() -> Result<Stats, String> {
    let mut stats = Stats::default();
    let start = World::new();
    let mut seen = HashSet::from([start.fingerprint()]);
    let mut queue = VecDeque::from([(start, Vec::<String>::new())]);
    while let Some((world, trace)) = queue.pop_front() {
        stats.states += 1;
        stats.renamed += usize::from(world.pc.contains(&Pc::Ok));
        stats.deleted += usize::from(world.del == Client::Ok);
        stats.created += usize::from(world.crt == Client::Ok);
        let mut moves: Vec<(String, World)> = Vec::new();
        for (t, tx) in TXS.iter().enumerate() {
            let mut w = world.clone();
            let before = w.pc[t];
            if w.step_tx(t) {
                if before == Pc::Idle && w.pc[t] == Pc::Failed && world.a.files.contains_key(SRC) {
                    stats.aborted_by_lock += 1;
                }
                moves.push((format!("{}:{:?}", tx, before), w));
            }
        }
        let mut w = world.clone();
        if w.delete() {
            moves.push(("Delete".into(), w));
        }
        let mut w = world.clone();
        if w.create() {
            moves.push(("Create".into(), w));
        }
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
fn test_rename_code_conforms_to_rename_concurrent_model() {
    let stats = explore().unwrap_or_else(|e| panic!("{}", e));
    println!("{:?}", stats);
    assert!(
        stats.renamed > 0 && stats.deleted > 0 && stats.created > 0,
        "{:?}",
        stats
    );
    assert!(
        stats.aborted_by_lock > 0,
        "no rename was refused by a lock: {:?}",
        stats
    );
}
