//! Checks a cross-shard rename whose source is overwritten meanwhile against
//! formal/tla/RenameSource.tla (RenameSource.cfg).
//!
//! The source shard and the destination shard are MasterStates driven by
//! `apply_master_command`, with the entries the rename handler proposes. The
//! handler's read of the source is a step of its own: entries can be applied
//! between it and the CreateTransactionRecord made from it. An overwrite is
//! a CreateFile, AllocateBlock and CompleteFile.
//!
//! The test explores every reachable state, checks LatestKept, and compares
//! the number of states with TLC's.

use crate::dfs::{BlockReport, FileMetadata};
use crate::master::{MasterState, TransactionRecord, TxState};
use crate::simple_raft::{apply_master_command, complete_outcome_key, MasterCommand};
use std::collections::HashSet;

const SRC: &str = "/a/file";
const DST: &str = "/z/file";
const TX: &str = "t";
const MAX_VERSION: u64 = 3;
/// Distinct states TLC finds for RenameSource.cfg.
const TLC_STATES: usize = 31;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Pc {
    Idle,
    Read,
    Recorded,
    Created,
    Done,
}

#[derive(Clone)]
struct World {
    a: MasterState,
    b: MasterState,
    latest: u64,
    read: Option<FileMetadata>,
    pc: Pc,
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

/// The version of a file, which `write` puts in its etag; 0 for none.
fn version(file: Option<&FileMetadata>) -> u64 {
    file.map_or(0, |f| f.etag_md5.parse().unwrap())
}

/// Writes version `v` of the source; whether it was published.
fn write(a: &mut MasterState, v: u64) -> bool {
    let writer = format!("w{v}");
    let server = "cs1:1".to_string();
    for cmd in [
        MasterCommand::CreateFile {
            path: SRC.into(),
            ec_data_shards: 0,
            ec_parity_shards: 0,
            writer_id: writer.clone(),
            precondition: None,
        },
        MasterCommand::AllocateBlock {
            path: SRC.into(),
            block_id: format!("b{v}"),
            locations: vec![server],
            writer_id: writer.clone(),
        },
        MasterCommand::CompleteFile {
            path: SRC.into(),
            size: 1,
            etag_md5: Some(v.to_string()),
            created_at_ms: Some(1),
            blocks: vec![BlockReport {
                block_id: format!("b{v}"),
                blake3: vec![1; 32],
                shard_blake3: vec![],
                actual_size: 1,
                locations: vec!["cs1:1".into()],
            }],
            writer_id: writer.clone(),
            precondition: None,
            attributes: Default::default(),
            stage_only: false,
            part_of: String::new(),
            container: String::new(),
        },
    ] {
        apply_master_command(a, &cmd);
    }
    a.op_outcomes.take(&complete_outcome_key(&writer)) == Some(Ok(()))
}

impl World {
    fn new() -> Self {
        let mut a = shard("A");
        assert!(write(&mut a, 1));
        World {
            a,
            b: shard("B"),
            latest: 1,
            read: None,
            pc: Pc::Idle,
        }
    }

    /// What the record will create at the destination.
    fn content(&self) -> Option<FileMetadata> {
        self.a
            .transaction_records
            .get(TX)
            .and_then(|r| r.get_created_metadata(DST))
    }

    /// The model's variables.
    fn key(&self) -> (u64, u64, u64, u64, u64, Pc) {
        (
            version(self.a.files.get(SRC)),
            version(self.b.files.get(DST)),
            self.latest,
            version(self.read.as_ref()),
            version(self.content().as_ref()),
            self.pc,
        )
    }

    fn overwrite(&self) -> Option<World> {
        if self.latest == MAX_VERSION {
            return None;
        }
        let mut w = self.clone();
        let published = write(&mut w.a, self.latest + 1);
        let locked = matches!(self.pc, Pc::Recorded | Pc::Created);
        assert_eq!(published, !locked, "{:?}", self.key());
        w.latest += 1;
        published.then_some(w)
    }

    fn rename_step(&self) -> Option<World> {
        let mut w = self.clone();
        w.pc = match self.pc {
            Pc::Idle => {
                w.read = self.a.files.get(SRC).cloned();
                Pc::Read
            }
            Pc::Read => {
                let mut dest = self.read.clone().unwrap();
                dest.path = DST.into();
                let record = TransactionRecord::new_rename(
                    TX.into(),
                    SRC.into(),
                    DST.into(),
                    "A".into(),
                    "B".into(),
                    dest,
                );
                apply_master_command(&mut w.a, &MasterCommand::CreateTransactionRecord { record });
                assert_eq!(w.a.op_outcomes.take(TX), Some(Ok(())));
                Pc::Recorded
            }
            Pc::Recorded => {
                // Prepare and commit at the destination.
                let record = TransactionRecord::new_participant(
                    TX.into(),
                    "A".into(),
                    "B".into(),
                    DST.into(),
                    self.content().unwrap(),
                );
                let operation = record.operations[0].clone();
                apply_master_command(&mut w.b, &MasterCommand::CreateTransactionRecord { record });
                assert_eq!(w.b.op_outcomes.take(TX), Some(Ok(())));
                apply_master_command(
                    &mut w.b,
                    &MasterCommand::ApplyTransactionOperation {
                        tx_id: TX.into(),
                        operation,
                    },
                );
                Pc::Created
            }
            Pc::Created => {
                for new_state in [TxState::Prepared, TxState::CommitDecided] {
                    apply_master_command(
                        &mut w.a,
                        &MasterCommand::UpdateTransactionState {
                            tx_id: TX.into(),
                            new_state,
                            only_from: None,
                        },
                    );
                }
                let operation = w.a.transaction_records[TX].operations[0].clone();
                apply_master_command(
                    &mut w.a,
                    &MasterCommand::ApplyTransactionOperation {
                        tx_id: TX.into(),
                        operation,
                    },
                );
                Pc::Done
            }
            Pc::Done => return None,
        };
        Some(w)
    }
}

#[test]
fn a_rename_of_an_overwritten_source_conforms_to_the_model() {
    let first = World::new();
    let mut seen = HashSet::from([first.key()]);
    let mut queue = vec![first];
    while let Some(world) = queue.pop() {
        let (src, dst, latest, ..) = world.key();
        assert!(
            latest == src || latest == dst,
            "LatestKept: {:?}",
            world.key()
        );
        for next in [world.overwrite(), world.rename_step()]
            .into_iter()
            .flatten()
        {
            if seen.insert(next.key()) {
                queue.push(next);
            }
        }
    }
    assert_eq!(seen.len(), TLC_STATES);
}
