//! Checks the copies of a block whose file moves to another shard against
//! formal/tla/MovingBlocks.tla (MovingBlocks.cfg), once for a cross-shard
//! rename and once for a range split.
//!
//! The source shard A and the destination shard B are MasterStates. The code
//! is `copy_target_blocked` (which targets a scheduler may use),
//! `schedule_copy`, `take_pending_copy`, `replica_recorded` and
//! `confirm_deletes`, and the entries, applied by `apply_master_command`:
//! UpdateBlockLocation; for the rename CreateTransactionRecord,
//! UpdateTransactionState and ApplyTransactionOperation; for the split
//! FreezeRange, IngestRange (with `transfer_chunks`) and the two Finish
//! entries. The ChunkServers are the model's.
//!
//! The split's transfer is taken when the range freezes: the driver takes it
//! then or later, and what is recorded in between is what the test is about.
//!
//! The test explores every reachable state, checks Held, and compares the
//! number of states with TLC's.

use crate::dfs::{BlockInfo, ChunkServerCommand, FileMetadata, ReplicaReport};
use crate::master::{ChunkServerStatus, MasterState, TransactionRecord, TxState};
use crate::simple_raft::{apply_master_command, MasterCommand};
use crate::split::OutgoingSplit;
use crate::split_driver::{ingest_command, transfer_chunks};
use dfs_common::sharding::KeyRange;
use std::collections::{BTreeSet, HashSet};

const SERVERS: [&str; 4] = ["s1", "s2", "s3", "s4"];
const BLOCK: &str = "b";
const SRC: &str = "/m/file";
const MAX_COPIES: usize = 3;
/// Distinct states TLC finds for MovingBlocks.cfg.
const TLC_STATES: usize = 1176;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Move {
    Rename,
    Split,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Pc {
    Serving,
    Locked,
    Created,
    Done,
}

#[derive(Clone)]
struct World {
    how: Move,
    a: MasterState,
    b: MasterState,
    handed: Option<FileMetadata>,
    disk: BTreeSet<String>,
    copies: Vec<ReplicaReport>,
    /// Servers with a DELETE of A to run.
    deletes: BTreeSet<String>,
    pc: Pc,
    n: usize,
    /// Moves started, to name each one.
    moves: usize,
}

type Key = (
    BTreeSet<String>,
    BTreeSet<String>,
    BTreeSet<String>,
    BTreeSet<String>,
    BTreeSet<(String, String)>,
    BTreeSet<String>,
    Pc,
    usize,
);

fn locations(file: Option<&FileMetadata>) -> BTreeSet<String> {
    file.map(|f| f.blocks[0].locations.iter().cloned().collect())
        .unwrap_or_default()
}

/// Applies an entry and returns its outcome.
fn apply(state: &mut MasterState, op_id: &str, cmd: MasterCommand) -> Result<(), String> {
    apply_master_command(state, &cmd);
    state.op_outcomes.take(op_id).expect("an outcome")
}

impl World {
    fn new(how: Move) -> Self {
        let mut a = MasterState {
            shard_id: "A".into(),
            ..Default::default()
        };
        let all = KeyRange {
            start: String::new(),
            end: None,
        };
        a.ranges.set_owned(vec![all.clone()]).unwrap();
        for s in SERVERS {
            a.chunk_servers
                .insert(s.into(), ChunkServerStatus::default());
        }
        a.files.insert(
            SRC.into(),
            FileMetadata {
                path: SRC.into(),
                blocks: vec![BlockInfo {
                    block_id: BLOCK.into(),
                    locations: vec!["s1".into(), "s2".into()],
                    ..Default::default()
                }],
                ..Default::default()
            },
        );
        let mut b = MasterState {
            shard_id: "B".into(),
            ..Default::default()
        };
        let owned = if how == Move::Rename {
            vec![all]
        } else {
            vec![]
        };
        b.ranges.set_owned(owned).unwrap();
        World {
            how,
            a,
            b,
            handed: None,
            disk: ["s1", "s2"].map(String::from).into(),
            copies: vec![],
            deletes: BTreeSet::new(),
            pc: Pc::Serving,
            n: 0,
            moves: 0,
        }
    }

    fn dst(&self) -> &'static str {
        match self.how {
            Move::Rename => "/z/file",
            Move::Split => SRC,
        }
    }

    fn key(&self) -> Key {
        let served = matches!(self.pc, Pc::Created | Pc::Done);
        (
            locations(self.a.files.get(SRC)),
            locations(self.handed.as_ref()),
            locations(self.b.files.get(self.dst()).filter(|_| served)),
            self.disk.clone(),
            self.copies
                .iter()
                .map(|c| (c.location.clone(), c.replaces_location.clone()))
                .collect(),
            self.deletes.clone(),
            self.pc,
            self.n,
        )
    }

    /// Takes the DELETEs A has queued.
    fn deliver(&mut self) {
        for (server, commands) in self.a.pending_commands.drain() {
            assert!(commands.iter().all(|c| c.r#type == 2), "{commands:?}");
            self.deletes.insert(server);
        }
    }

    fn copy(&self, replaced: &str, target: &str) -> World {
        let mut w = self.clone();
        let before: HashSet<String> = w.a.copy_tracker.copies.keys().cloned().collect();
        w.a.schedule_copy(
            replaced,
            ChunkServerCommand {
                r#type: 1,
                block_id: BLOCK.into(),
                target_chunk_server_address: target.into(),
                replaces_location: replaced.into(),
                ..Default::default()
            },
        );
        w.a.pending_commands.clear(); // sent, and run below
        let command_id =
            w.a.copy_tracker
                .copies
                .keys()
                .find(|id| !before.contains(*id))
                .cloned()
                .expect("schedule_copy records the copy");
        w.disk.insert(target.into());
        w.copies.push(ReplicaReport {
            block_id: BLOCK.into(),
            location: target.into(),
            replaces_location: replaced.into(),
            command_id,
            copy_name: 0,
        });
        w.n += 1;
        w
    }

    /// `record_new_replicas` for one report.
    fn report(&self, i: usize) -> World {
        let mut w = self.clone();
        let report = w.copies.remove(i);
        assert!(w
            .a
            .take_pending_copy(&report.command_id, BLOCK, &report.location));
        let replaced = apply(
            &mut w.a,
            "op",
            MasterCommand::UpdateBlockLocation {
                block_id: BLOCK.into(),
                location: report.location.clone(),
                replaces_location: report.replaces_location.clone(),
                op_id: "op".into(),
            },
        )
        .is_ok();
        w.a.replica_recorded(&report, replaced);
        w.deliver();
        w
    }

    fn delete(&self, server: &str) -> World {
        let mut w = self.clone();
        w.deletes.remove(server);
        w.disk.remove(server);
        w.a.confirm_deletes(server, &[BLOCK.to_string()]);
        w
    }

    fn id(&self) -> String {
        format!("move{}", self.moves)
    }

    fn lock(&self) -> World {
        let mut w = self.clone();
        w.moves += 1;
        let id = w.id();
        match w.how {
            Move::Rename => {
                let record = TransactionRecord::new_rename(
                    id.clone(),
                    SRC.into(),
                    w.dst().into(),
                    "A".into(),
                    "B".into(),
                    w.a.files[SRC].clone(),
                );
                apply(
                    &mut w.a,
                    &id,
                    MasterCommand::CreateTransactionRecord { record },
                )
                .unwrap();
                w.handed = w.a.transaction_records[&id].get_created_metadata(w.dst());
            }
            Move::Split => {
                let split = OutgoingSplit {
                    split_id: id,
                    range: KeyRange {
                        start: "/m".into(),
                        end: None,
                    },
                    target_shard: "B".into(),
                    target_peers: vec![],
                    frozen_at_ms: 1,
                };
                apply(
                    &mut w.a,
                    "op",
                    MasterCommand::FreezeRange {
                        split: split.clone(),
                        op_id: "op".into(),
                    },
                )
                .unwrap();
                let mut chunks = transfer_chunks(&w.a, &split, "t");
                assert_eq!(chunks.len(), 1);
                let chunk = chunks.remove(0);
                w.handed = Some(chunk.files[0].clone());
                let ingest = ingest_command(chunk, "op").unwrap();
                apply(&mut w.b, "op", ingest).unwrap();
            }
        }
        w.pc = Pc::Locked;
        w
    }

    fn finish_split(state: &mut MasterState, outgoing: bool, split_id: String, committed: bool) {
        let cmd = if outgoing {
            MasterCommand::FinishOutgoingSplit {
                split_id,
                committed,
            }
        } else {
            MasterCommand::FinishIncomingSplit {
                split_id,
                committed,
            }
        };
        apply_master_command(state, &cmd);
    }

    fn end_rename(&mut self, new_state: TxState) {
        let tx_id = self.id();
        apply_master_command(
            &mut self.a,
            &MasterCommand::UpdateTransactionState {
                tx_id,
                new_state,
                only_from: None,
            },
        );
    }

    fn abort(&self) -> World {
        let mut w = self.clone();
        let id = w.id();
        match w.how {
            Move::Rename => w.end_rename(TxState::Aborted),
            Move::Split => {
                Self::finish_split(&mut w.a, true, id.clone(), false);
                Self::finish_split(&mut w.b, false, id, false);
            }
        }
        w.handed = None;
        w.pc = Pc::Serving;
        w
    }

    fn create(&self) -> World {
        let mut w = self.clone();
        let id = w.id();
        match w.how {
            Move::Rename => {
                w.end_rename(TxState::Prepared);
                let record = TransactionRecord::new_participant(
                    id.clone(),
                    "A".into(),
                    "B".into(),
                    w.dst().into(),
                    w.handed.clone().unwrap(),
                );
                let operation = record.operations[0].clone();
                apply(
                    &mut w.b,
                    &id,
                    MasterCommand::CreateTransactionRecord { record },
                )
                .unwrap();
                w.end_rename(TxState::CommitDecided);
                apply_master_command(
                    &mut w.b,
                    &MasterCommand::ApplyTransactionOperation {
                        tx_id: id,
                        operation,
                    },
                );
            }
            Move::Split => Self::finish_split(&mut w.b, false, id, true),
        }
        w.pc = Pc::Created;
        w
    }

    fn drop_source(&self) -> World {
        let mut w = self.clone();
        let id = w.id();
        match w.how {
            Move::Rename => {
                let operation = w.a.transaction_records[&id].operations[0].clone();
                apply_master_command(
                    &mut w.a,
                    &MasterCommand::ApplyTransactionOperation {
                        tx_id: id,
                        operation,
                    },
                );
            }
            Move::Split => Self::finish_split(&mut w.a, true, id, true),
        }
        w.pc = Pc::Done;
        w
    }

    fn successors(&self) -> Vec<(String, World)> {
        let mut out = Vec::new();
        if self.n < MAX_COPIES && self.pc != Pc::Done {
            let src = locations(self.a.files.get(SRC));
            for target in SERVERS {
                if src.contains(target) || self.a.copy_target_blocked(BLOCK, target) {
                    continue;
                }
                for replaced in &src {
                    out.push((
                        format!("Copy({replaced},{target})"),
                        self.copy(replaced, target),
                    ));
                }
            }
        }
        for i in 0..self.copies.len() {
            out.push((
                format!("Report({})", self.copies[i].location),
                self.report(i),
            ));
        }
        for s in &self.deletes {
            out.push((format!("Delete({s})"), self.delete(s)));
        }
        match self.pc {
            Pc::Serving => out.push(("Lock".into(), self.lock())),
            Pc::Locked => {
                out.push(("Abort".into(), self.abort()));
                out.push(("Create".into(), self.create()));
            }
            Pc::Created => out.push(("Drop".into(), self.drop_source())),
            Pc::Done => {}
        }
        out
    }
}

fn explore(how: Move) -> usize {
    let first = World::new(how);
    let mut seen = HashSet::from([first.key()]);
    let mut queue = vec![(first, Vec::<String>::new())];
    while let Some((world, trace)) = queue.pop() {
        let (src, handed, dst, disk, ..) = world.key();
        for listed in [&src, &handed, &dst] {
            assert!(
                listed.is_subset(&disk),
                "Held: {listed:?} listed, {disk:?} hold it, after {trace:?}"
            );
        }
        if matches!(world.pc, Pc::Created | Pc::Done) {
            assert_eq!(dst, handed, "after {trace:?}");
        }
        for (label, next) in world.successors() {
            if seen.insert(next.key()) {
                let mut trace = trace.clone();
                trace.push(label);
                queue.push((next, trace));
            }
        }
    }
    seen.len()
}

#[test]
fn block_copies_of_a_renamed_file_conform_to_the_model() {
    assert_eq!(explore(Move::Rename), TLC_STATES);
}

#[test]
fn block_copies_of_a_split_range_conform_to_the_model() {
    assert_eq!(explore(Move::Split), TLC_STATES);
}
