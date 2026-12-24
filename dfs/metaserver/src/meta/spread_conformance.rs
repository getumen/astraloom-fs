//! Checks that a block's copies stay in different racks against
//! formal/tla/RackSpread.tla (RackSpread.cfg).
//!
//! One block, five ChunkServers in three racks. The code is
//! `heal_under_replicated_blocks`, which heals and spreads out,
//! `schedule_move` with its `may_move`, and the recording of copies
//! (`Change::Copied`). Servers die, return, and run every copy at once.
//!
//! The healer takes the server with the most free space among the equally
//! good ones, and the locations in their order, so each step is tried with each
//! server having the most and in each order: that gives it every choice the
//! model has. The test explores every reachable
//! state, must reach as many as TLC, checks HealsApart on each copy, and from
//! each state that healing alone ends with Apart, for good.

use super::blocks::{heal_under_replicated_blocks, Blocks, ChunkServerStatus};
use super::change::{Change, Changed};
use super::fork::Fork;
use super::*;
use std::collections::BTreeSet;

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
    store: Fork,
    master: Blocks,
    deaths: usize,
}

impl World {
    fn new() -> Self {
        let mut world = World {
            store: Fork::default(),
            master: Blocks::default(),
            deaths: 0,
        };
        world.store.put(&FileMetadata {
            path: "/f".into(),
            blocks: vec![BlockInfo {
                block_id: BLOCK.into(),
                locations: ["a1", "b1", "c1"].map(String::from).to_vec(),
                ..Default::default()
            }],
            ..Default::default()
        });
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
        let file = self.store.file("/f").unwrap();
        file.blocks[0].locations.iter().cloned().collect()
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

    /// Has the keeper look at the file, with its locations in this order.
    fn look_at(&mut self, order: &[String]) {
        let mut file = self.store.file("/f").unwrap();
        file.blocks[0].locations = order.to_vec();
        self.master.files = [("/f".into(), file)].into();
    }

    /// Runs and records the copy that was scheduled, if there is one.
    fn run_one(mut self) -> Option<World> {
        self.master.files.clear();
        self.master.pending_commands.clear();
        let (_, copy) = self.master.copies.drain().next()?;
        let copied = Change::Copied {
            block_id: copy.block_id,
            version: copy.version,
            location: copy.target,
            replaces: copy.replaces,
        };
        let changed = self.store.change("/f", copied, 0);
        assert_ne!(changed, Changed::No);
        Some(self)
    }

    /// Steps of the healer: a copy, or a move to another rack.
    fn heal(&self) -> Vec<World> {
        let before = self.held();
        let mut out = Vec::new();
        for (most_space, order) in choices(&self.loc()) {
            let mut w = self.clone();
            for (server, status) in w.master.chunk_servers.iter_mut() {
                status.available_space = 1 + u64::from(server == most_space);
            }
            w.look_at(&order);
            heal_under_replicated_blocks(&mut w.master);
            let Some(next) = w.run_one() else { continue };
            if before.len() + 1 >= COPIES {
                assert!(
                    racks(&next.held()) >= racks(&self.live()).min(racks(&before) + 1),
                    "HealsApart: {before:?} to {:?}",
                    next.held()
                );
            }
            out.push(next);
        }
        out
    }

    fn moves(&self) -> Vec<World> {
        let mut out = Vec::new();
        for source in self.held() {
            for target in self.live().difference(&self.loc()) {
                let mut w = self.clone();
                w.look_at(&self.loc().into_iter().collect::<Vec<_>>());
                if w.master.schedule_move("/f", BLOCK, &source, target).is_ok() {
                    let next = w.run_one().expect("it was scheduled");
                    assert!(racks(&next.loc()) >= racks(&self.loc()));
                    out.push(next);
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

/// Each server having the most space, with each order of the locations.
fn choices(locations: &Set) -> Vec<(&'static str, Vec<String>)> {
    let locations: Vec<String> = locations.iter().cloned().collect();
    let orders = super::fork::orders(&locations);
    let with = |order: Vec<String>| SERVERS.map(|s| (s, order.clone()));
    orders.into_iter().flat_map(with).collect()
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
