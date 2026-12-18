//! Checks the split protocol's code against formal/tla/ShardSplit.tla.
//!
//! A source Master S, a standby target N and the Config Server run on the
//! functions their Raft state machines apply committed entries with
//! (`apply_master_command`, `apply_config_command`). The split driver's
//! steps come from split_driver.rs (`transfer_chunks`, `ingest_command`,
//! `decided`, `incoming_decided`). The test explores every reachable state
//! breadth-first, like TLC, and checks the model's invariants on the real
//! states after every step:
//!
//! - SingleOwner: S and N never both serve a key;
//! - ServesLatest: a shard that serves a key has its last acknowledged
//!   write or delete;
//! - NoLostWrite: the acknowledged content is at N once the split is
//!   committed, otherwise at S.
//!
//! The actions mirror the model's. A client write or delete may go to
//! either shard at any time; it counts as acknowledged only if the shard
//! accepted it, so refusals are checked, not assumed. A write is
//! CreateFile and CompleteFile in one step. Freeze is BeginSplit at the
//! Config Server and then FreezeRange at S. A transfer takes S's range as
//! it is now and sends it to N chunk by chunk, and any chunk can be lost.
//! The commit happens only after a transfer is completely delivered, as
//! the driver does it. An abort can happen at any time while the split is
//! pending. S and N then each learn the decision.
//!
//! Not covered: staged writes that move during a split, more than one
//! chunk per transfer (the range holds fewer files than CHUNK_FILES), Raft
//! itself, and the clients' routing.

use crate::dfs::ReceiveRangeRequest;
use crate::master::MasterState;
use crate::simple_raft::{
    apply_config_command, apply_master_command, complete_outcome_key, ConfigCommand,
    ConfigStateInner, MasterCommand, SplitDecision,
};
use crate::split::{Access, OutgoingSplit};
use crate::split_driver::{decided, incoming_decided, ingest_command, transfer_chunks};
use dfs_common::sharding::{KeyRange, ShardMap};
use std::collections::{BTreeMap, HashSet, VecDeque};

const SPLIT: &str = "split-1";
const KEYS: [&str; 2] = ["/m1", "/m2"];
const MAX_WRITES: usize = 3;
const MAX_TRANSFERS: usize = 2;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Shard {
    S,
    N,
}

#[derive(Clone, Debug)]
enum Action {
    Write(Shard, usize, bool),
    Freeze,
    StartTransfer,
    DeliverChunk,
    LoseChunk,
    Commit,
    Abort,
    FinishS,
    LearnN,
}

const ALL: [Action; 16] = [
    Action::Write(Shard::S, 0, false),
    Action::Write(Shard::S, 0, true),
    Action::Write(Shard::S, 1, false),
    Action::Write(Shard::S, 1, true),
    Action::Write(Shard::N, 0, false),
    Action::Write(Shard::N, 0, true),
    Action::Write(Shard::N, 1, false),
    Action::Write(Shard::N, 1, true),
    Action::Freeze,
    Action::StartTransfer,
    Action::DeliverChunk,
    Action::LoseChunk,
    Action::Commit,
    Action::Abort,
    Action::FinishS,
    Action::LearnN,
];

#[derive(serde::Serialize, serde::Deserialize)]
struct World {
    s: MasterState,
    n: MasterState,
    config: ConfigStateInner,
    /// Chunks of the current transfer not delivered yet.
    inflight: VecDeque<ReceiveRangeRequest>,
    /// The current transfer was delivered completely.
    delivered: bool,
    transfers: usize,
    writes: usize,
    /// Per key: content (etag) of the last acknowledged write, None = deleted.
    acked: BTreeMap<String, Option<String>>,
}

fn whole() -> KeyRange {
    KeyRange {
        start: String::new(),
        end: None,
    }
}

impl World {
    fn new() -> Self {
        let mut config = ConfigStateInner {
            shard_map: ShardMap::new(),
            masters: Default::default(),
            splits: Default::default(),
        };
        config.shard_map.add_shard("S".into(), vec!["s:1".into()]);
        config.shard_map.add_shard("N".into(), vec!["n:1".into()]);
        apply_config_command(
            &mut config,
            &ConfigCommand::SetLayout {
                starts: [(String::new(), "S".to_string())].into(),
            },
        );
        let mut s = MasterState::default();
        s.ranges.set_owned(vec![whole()]).unwrap();
        let mut n = MasterState::default();
        n.ranges.set_owned(vec![]).unwrap();
        World {
            s,
            n,
            config,
            inflight: VecDeque::new(),
            delivered: false,
            transfers: 0,
            writes: 0,
            acked: KEYS.iter().map(|k| (k.to_string(), None)).collect(),
        }
    }

    fn fingerprint(&self) -> String {
        // serde_json::Value sorts object keys, so equal worlds print equally.
        serde_json::to_value(self).unwrap().to_string()
    }

    fn copy(&self) -> World {
        serde_json::from_value(serde_json::to_value(self).unwrap()).unwrap()
    }

    fn shard(&mut self, shard: Shard) -> &mut MasterState {
        match shard {
            Shard::S => &mut self.s,
            Shard::N => &mut self.n,
        }
    }

    fn split_state(&self) -> Option<&'static str> {
        self.config.splits.get(SPLIT).map(|r| match r.decision {
            SplitDecision::Pending => "pending",
            SplitDecision::Committed => "committed",
            SplitDecision::Aborted => "aborted",
        })
    }

    /// Applies `action` if it is enabled; returns whether it was.
    fn step(&mut self, action: &Action) -> bool {
        match *action {
            Action::Write(shard, k, delete) => {
                if self.writes == MAX_WRITES {
                    return false;
                }
                self.writes += 1;
                let path = KEYS[k].to_string();
                let state = match shard {
                    Shard::S => &mut self.s,
                    Shard::N => &mut self.n,
                };
                if delete {
                    let op_id = format!("delete-{}", self.writes);
                    apply_master_command(
                        state,
                        &MasterCommand::DeleteFile {
                            path: path.clone(),
                            op_id: op_id.clone(),
                            empty_prefix: String::new(),
                            also_delete: vec![],
                        },
                    );
                    if state.op_outcomes.take(&op_id) == Some(Ok(())) {
                        self.acked.insert(path, None);
                    }
                } else {
                    let writer_id = format!("w{}", self.writes);
                    let value = format!("v{}", self.writes);
                    apply_master_command(
                        state,
                        &MasterCommand::CreateFile {
                            path: path.clone(),
                            ec_data_shards: 0,
                            ec_parity_shards: 0,
                            writer_id: writer_id.clone(),
                            precondition: None,
                        },
                    );
                    if state.op_outcomes.take(&writer_id) == Some(Ok(())) {
                        apply_master_command(
                            state,
                            &MasterCommand::CompleteFile {
                                path: path.clone(),
                                size: 0,
                                etag_md5: Some(value.clone()),
                                created_at_ms: Some(1),
                                block_checksums: vec![],
                                writer_id: writer_id.clone(),
                                precondition: None,
                                attributes: Default::default(),
                                stage_only: false,
                                part_of: String::new(),
                                container: String::new(),
                            },
                        );
                        let outcome = state.op_outcomes.take(&complete_outcome_key(&writer_id));
                        if outcome == Some(Ok(())) {
                            self.acked.insert(path, Some(value));
                        } else {
                            // The client gives up: the staged write is aborted.
                            apply_master_command(
                                state,
                                &MasterCommand::AbortWrite {
                                    path,
                                    writer_id,
                                    prefix: false,
                                },
                            );
                        }
                    }
                }
            }
            Action::Freeze => {
                if self.config.splits.contains_key(SPLIT) {
                    return false;
                }
                apply_config_command(
                    &mut self.config,
                    &ConfigCommand::BeginSplit {
                        split_id: SPLIT.into(),
                        source: "S".into(),
                        split_key: "/m".into(),
                    },
                );
                let record = self.config.splits[SPLIT].clone();
                apply_master_command(
                    &mut self.s,
                    &MasterCommand::FreezeRange {
                        split: OutgoingSplit {
                            split_id: SPLIT.into(),
                            range: record.range,
                            target_shard: record.target,
                            target_peers: vec!["n:1".into()],
                            frozen_at_ms: 1,
                        },
                        op_id: "freeze".into(),
                    },
                );
                if self.s.op_outcomes.take("freeze") != Some(Ok(())) {
                    // Never frozen, so the driver aborts the recorded split.
                    apply_config_command(
                        &mut self.config,
                        &ConfigCommand::DecideSplit {
                            split_id: SPLIT.into(),
                            commit: false,
                        },
                    );
                }
            }
            Action::StartTransfer => {
                let Some(out) = self.s.ranges.outgoing.clone() else {
                    return false;
                };
                if self.split_state() != Some("pending")
                    || self.transfers == MAX_TRANSFERS
                    || !self.inflight.is_empty()
                {
                    return false;
                }
                self.transfers += 1;
                let id = format!("transfer-{}", self.transfers);
                self.inflight = transfer_chunks(&self.s, &out, &id).into();
                self.delivered = false;
            }
            Action::DeliverChunk => {
                let Some(chunk) = self.inflight.pop_front() else {
                    return false;
                };
                apply_master_command(&mut self.n, &ingest_command(chunk, "ingest").unwrap());
                if self.n.op_outcomes.take("ingest") == Some(Ok(())) {
                    self.delivered = self.inflight.is_empty();
                } else {
                    self.inflight.clear();
                }
            }
            Action::LoseChunk => {
                if self.inflight.is_empty() {
                    return false;
                }
                self.inflight.clear();
            }
            Action::Commit | Action::Abort => {
                let commit = matches!(action, Action::Commit);
                if self.split_state() != Some("pending") || (commit && !self.delivered) {
                    return false;
                }
                apply_config_command(
                    &mut self.config,
                    &ConfigCommand::DecideSplit {
                        split_id: SPLIT.into(),
                        commit,
                    },
                );
            }
            Action::FinishS => {
                let committed = self.split_state().and_then(decided);
                let (true, Some(committed)) = (self.s.ranges.outgoing.is_some(), committed) else {
                    return false;
                };
                apply_master_command(
                    &mut self.s,
                    &MasterCommand::FinishOutgoingSplit {
                        split_id: SPLIT.into(),
                        committed,
                    },
                );
            }
            Action::LearnN => {
                let state = self.split_state().unwrap_or("pending");
                let Some(committed) = self
                    .n
                    .ranges
                    .incoming
                    .as_ref()
                    .and_then(|inc| incoming_decided(inc, state))
                else {
                    return false;
                };
                apply_master_command(
                    &mut self.n,
                    &MasterCommand::FinishIncomingSplit {
                        split_id: SPLIT.into(),
                        committed,
                    },
                );
            }
        }
        true
    }

    fn content(state: &MasterState, key: &str) -> Option<String> {
        state.files.get(key).map(|f| f.etag_md5.clone())
    }

    fn invariants(&mut self) -> Result<(), String> {
        let committed = self.split_state() == Some("committed");
        for key in KEYS {
            let acked = self.acked[key].clone();
            let serves_s = self.shard(Shard::S).ranges.access(key) == Access::Serve;
            let serves_n = self.shard(Shard::N).ranges.access(key) == Access::Serve;
            if serves_s && serves_n {
                return Err(format!("SingleOwner: S and N both serve {}", key));
            }
            for (serves, shard) in [(serves_s, &self.s), (serves_n, &self.n)] {
                if serves && Self::content(shard, key) != acked {
                    return Err(format!(
                        "ServesLatest: a serving shard has {:?} for {}, acknowledged {:?}",
                        Self::content(shard, key),
                        key,
                        acked
                    ));
                }
            }
            let keeper = if committed { &self.n } else { &self.s };
            if Self::content(keeper, key) != acked {
                return Err(format!(
                    "NoLostWrite: {} is {:?} at the {} shard, acknowledged {:?}",
                    key,
                    Self::content(keeper, key),
                    if committed { "target" } else { "source" },
                    acked
                ));
            }
        }
        Ok(())
    }
}

#[derive(Default, Debug)]
struct Stats {
    states: usize,
    committed: usize,
    aborted: usize,
    /// States where N serves the range and holds a write made at N.
    served_by_n: usize,
    lost_chunks: usize,
}

fn explore() -> Result<Stats, String> {
    let mut stats = Stats::default();
    let start = World::new();
    let mut seen = HashSet::from([start.fingerprint()]);
    let mut queue = VecDeque::from([(start, Vec::<Action>::new())]);
    while let Some((world, trace)) = queue.pop_front() {
        stats.states += 1;
        match world.split_state() {
            Some("committed") => stats.committed += 1,
            Some("aborted") => stats.aborted += 1,
            _ => {}
        }
        if world.n.ranges.access(KEYS[0]) == Access::Serve {
            stats.served_by_n += 1;
        }
        for action in &ALL {
            let mut next = world.copy();
            if !next.step(action) {
                continue;
            }
            let mut trace = trace.clone();
            trace.push(action.clone());
            if matches!(action, Action::LoseChunk) {
                stats.lost_chunks += 1;
            }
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
fn test_split_code_conforms_to_shard_split_model() {
    let stats = explore().unwrap_or_else(|e| panic!("{}", e));
    println!("{:?}", stats);
    assert!(stats.committed > 0 && stats.aborted > 0, "{:?}", stats);
    assert!(
        stats.served_by_n > 0,
        "N never served the range: {:?}",
        stats
    );
    assert!(stats.lost_chunks > 0, "{:?}", stats);
}
