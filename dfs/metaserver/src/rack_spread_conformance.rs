//! Checks that a block's copies stay in different racks against
//! formal/tla/RackSpread.tla (RackSpread.cfg).
//!
//! One block, five ChunkServers in three racks. The code is
//! `heal_under_replicated_blocks`, which heals and spreads out,
//! `schedule_move` with its `may_move`, and the recording of copies. Servers
//! die, return, and run every copy at once.
//!
//! The healer takes the server with the most free space among the equally
//! good ones, so each step is tried with each server having the most: that
//! gives it every choice the model has. The test explores every reachable
//! state, must reach as many as TLC, checks HealsApart on each copy, and from
//! each state that healing alone ends with Apart, for good.

use crate::dfs::{BlockInfo, FileMetadata, ReplicaReport};
use crate::master::{heal_under_replicated_blocks, ChunkServerStatus, MasterState};
use crate::simple_raft::{apply_master_command, MasterCommand};
use std::collections::{BTreeSet, HashSet};

const BLOCK: &str = "b";
const SERVERS: [&str; 5] = ["a1", "a2", "a3", "b1", "c1"];
const COPIES: usize = 3;
const MAX_DEATHS: usize = 3;
/// Distinct states TLC finds for RackSpread.cfg.
const TLC_STATES: usize = 368;

type Set = BTreeSet<String>;

fn racks(servers: &Set) -> usize {
    servers
        .iter()
        .map(|s| &s[..1])
        .collect::<HashSet<_>>()
        .len()
}

#[derive(Clone)]
struct World {
    master: MasterState,
    deaths: usize,
}

impl World {
    fn new() -> Self {
        let mut master = MasterState::default();
        master.files.insert(
            "/f".into(),
            FileMetadata {
                path: "/f".into(),
                blocks: vec![BlockInfo {
                    block_id: BLOCK.into(),
                    locations: ["a1", "b1", "c1"].map(String::from).to_vec(),
                    ..Default::default()
                }],
                ..Default::default()
            },
        );
        let mut world = World { master, deaths: 0 };
        for s in SERVERS {
            world.start(s);
        }
        world
    }

    fn start(&mut self, server: &str) {
        self.master.chunk_servers.insert(
            server.into(),
            ChunkServerStatus {
                rack_id: server[..1].into(),
                ..Default::default()
            },
        );
    }

    fn loc(&self) -> Set {
        self.master.files["/f"].blocks[0]
            .locations
            .iter()
            .cloned()
            .collect()
    }

    fn live(&self) -> Set {
        self.master.chunk_servers.keys().cloned().collect()
    }

    fn held(&self) -> Set {
        self.loc().intersection(&self.live()).cloned().collect()
    }

    fn key(&self) -> (Set, Set, usize) {
        (self.loc(), self.live(), self.deaths)
    }

    fn apart(&self) -> bool {
        let (held, live) = (self.held(), self.live());
        held.len() >= COPIES.min(live.len()) && racks(&held) == COPIES.min(racks(&live))
    }

    /// Runs and records one scheduled copy, and forgets the others: the model
    /// has one copy a step.
    fn run_one(mut self) -> Vec<World> {
        let commands: Vec<_> = std::mem::take(&mut self.master.pending_commands)
            .into_values()
            .flatten()
            .collect();
        self.master.copy_tracker.copies.clear();
        commands
            .into_iter()
            .filter(|c| c.r#type == 1)
            .map(|command| {
                let mut w = self.clone();
                let report = ReplicaReport {
                    block_id: BLOCK.into(),
                    location: command.target_chunk_server_address,
                    replaces_location: command.replaces_location,
                    command_id: command.command_id,
                    copy_name: 0,
                };
                apply_master_command(
                    &mut w.master,
                    &MasterCommand::UpdateBlockLocation {
                        block_id: BLOCK.into(),
                        location: report.location.clone(),
                        replaces_location: report.replaces_location.clone(),
                        op_id: "op".into(),
                    },
                );
                let replaced = w.master.op_outcomes.take("op") == Some(Ok(()));
                w.master.replica_recorded(&report, replaced);
                // The replaced copy is deleted, and that confirmed, at once.
                w.master.pending_commands.clear();
                w.master
                    .confirm_deletes(&report.replaces_location, &[BLOCK.to_string()]);
                w
            })
            .collect()
    }

    /// Steps of the healer: a copy, or a move to another rack.
    fn heal(&self) -> Vec<World> {
        let before = self.held();
        let mut out = Vec::new();
        for most_space in SERVERS {
            let mut w = self.clone();
            for (server, status) in w.master.chunk_servers.iter_mut() {
                status.available_space = 1 + u64::from(server == most_space);
            }
            heal_under_replicated_blocks(&mut w.master);
            for next in w.run_one() {
                // Of several copies the healer schedules together, each may
                // be the first to arrive; only one has the best rack.
                if before.len() + 1 >= COPIES {
                    assert!(
                        racks(&next.held()) >= racks(&self.live()).min(racks(&before) + 1),
                        "HealsApart: {before:?} to {:?}",
                        next.held()
                    );
                }
                out.push(next);
            }
        }
        out
    }

    fn moves(&self) -> Vec<World> {
        let mut out = Vec::new();
        for source in self.held() {
            for target in self.live().difference(&self.loc()) {
                let mut w = self.clone();
                if w.master.schedule_move("/f", BLOCK, &source, target).is_ok() {
                    let next = w.run_one();
                    assert!(racks(&next[0].loc()) >= racks(&self.loc()));
                    out.extend(next);
                }
            }
        }
        out
    }

    fn steps(&self) -> Vec<World> {
        let mut out = self.heal();
        out.extend(self.moves());
        for s in SERVERS {
            let mut w = self.clone();
            if self.live().contains(s) {
                let mut rest = self.held();
                rest.remove(s);
                if self.deaths < MAX_DEATHS && !rest.is_empty() {
                    w.master.chunk_servers.remove(s);
                    w.deaths += 1;
                    out.push(w);
                }
            } else {
                w.start(s);
                out.push(w);
            }
        }
        out
    }
}

#[test]
fn copies_end_up_in_different_racks() {
    let first = World::new();
    let mut seen = HashSet::from([first.key()]);
    let mut queue = vec![first];
    while let Some(world) = queue.pop() {
        // Healing alone, whatever it chooses, reaches Apart and stays there.
        let mut worlds = vec![world.clone()];
        for _ in 0..6 {
            worlds = worlds
                .into_iter()
                .flat_map(|w| {
                    let next = w.heal();
                    if next.is_empty() {
                        vec![w]
                    } else {
                        next
                    }
                })
                .collect();
            let mut keys = HashSet::new();
            worlds.retain(|w| keys.insert(w.key()));
        }
        for w in worlds {
            assert!(
                w.apart() && w.heal().is_empty(),
                "StaysApart: {:?}",
                w.key()
            );
        }
        for next in world.steps() {
            if seen.insert(next.key()) {
                queue.push(next);
            }
        }
    }
    assert_eq!(seen.len(), TLC_STATES);
}
