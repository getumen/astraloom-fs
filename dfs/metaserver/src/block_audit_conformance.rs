//! Checks finding and replacing lost copies against
//! formal/tla/BlockAudit.tla (BlockAudit.cfg and BlockAudit-Three.cfg).
//!
//! One replicated block on s1, s2, s3 of four ChunkServers, or of three. The
//! Master side is the code: `audit_copies` sends the CHECKs, `mark_bad`
//! and `mark_good` take the answers, `heal_under_replicated_blocks` schedules copies,
//! `take_pending_copy`, UpdateBlockLocation and `replica_recorded` record
//! them, and `confirm_deletes` the deletions. The ChunkServers are the
//! model's. Copies can vanish between any two steps, and the answer to a
//! CHECK can be old when it is recorded.
//!
//! The test explores every reachable state, checks the invariants Readable
//! and NoDeleteOfListed, and checks HealsForGood from each one: once no more
//! copies vanish, a few rounds of every step make the block whole, and it
//! stays so. It must reach as many states as TLC.

use crate::dfs::{BlockInfo, ChunkServerCommand, FileMetadata, ReplicaReport};
use crate::master::{heal_under_replicated_blocks, ChunkServerStatus, MasterState};
use crate::simple_raft::{apply_master_command, MasterCommand};
use std::collections::{BTreeSet, HashSet};

const BLOCK: &str = "b";
/// Copies that vanish. BlockAudit.cfg has 3, which formal/check.sh runs
/// (CONFORMANCE_FULL=1); `cargo test` runs 2.
fn max_lost() -> usize {
    if crate::conformance_full() {
        3
    } else {
        2
    }
}

#[derive(Clone)]
struct World {
    master: MasterState,
    disk: BTreeSet<String>,
    /// Servers whose answer to a CHECK or VERIFY, that they have no (good)
    /// copy, is on its way to the Master.
    absent: BTreeSet<String>,
    /// Servers whose answer that their copy is good is on its way.
    good: BTreeSet<String>,
    copies: Vec<ChunkServerCommand>,
    deletes: BTreeSet<String>,
    lost: usize,
}

type Key = ([BTreeSet<String>; 6], BTreeSet<(String, String)>, usize);

impl World {
    fn new(servers: usize) -> Self {
        let mut master = MasterState::default();
        for i in 1..=servers {
            master
                .chunk_servers
                .insert(format!("s{i}"), ChunkServerStatus::default());
        }
        let copies = ["s1", "s2", "s3"].map(String::from);
        master.files.insert(
            "/f".into(),
            FileMetadata {
                path: "/f".into(),
                blocks: vec![BlockInfo {
                    block_id: BLOCK.into(),
                    locations: copies.to_vec(),
                    ..Default::default()
                }],
                ..Default::default()
            },
        );
        World {
            master,
            disk: copies.into(),
            absent: BTreeSet::new(),
            good: BTreeSet::new(),
            copies: vec![],
            deletes: BTreeSet::new(),
            lost: 0,
        }
    }

    fn loc(&self) -> BTreeSet<String> {
        self.master.files["/f"].blocks[0]
            .locations
            .iter()
            .cloned()
            .collect()
    }

    fn bad(&self) -> BTreeSet<String> {
        self.master
            .bad_block_locations
            .get(BLOCK)
            .map(|b| b.iter().cloned().collect())
            .unwrap_or_default()
    }

    fn key(&self) -> Key {
        (
            [
                self.loc(),
                self.disk.clone(),
                self.bad(),
                self.absent.clone(),
                self.good.clone(),
                self.deletes.clone(),
            ],
            self.copies
                .iter()
                .map(|c| {
                    (
                        c.target_chunk_server_address.clone(),
                        c.replaces_location.clone(),
                    )
                })
                .collect(),
            self.lost,
        )
    }

    /// Heartbeats: the queued commands go to their servers. A CHECK or
    /// VERIFY is answered at once; the answer can wait.
    fn deliver(&mut self) {
        for (server, commands) in std::mem::take(&mut self.master.pending_commands) {
            for command in commands {
                match command.r#type {
                    1 => self.copies.push(command),
                    2 => {
                        self.deletes.insert(server.clone());
                    }
                    8 => {
                        // Audits of servers with nothing listed send none.
                        assert_eq!(command.check_block_ids, [BLOCK]);
                        if !self.disk.contains(&server) {
                            self.absent.insert(server.clone());
                        }
                    }
                    6 => {
                        if self.disk.contains(&server) {
                            self.good.insert(server.clone());
                        } else {
                            self.absent.insert(server.clone());
                        }
                    }
                    other => panic!("command {other}"),
                }
            }
        }
    }

    fn audit(&self, server: &str) -> World {
        let mut w = self.clone();
        w.master.audit_wanted = BTreeSet::from([server.to_string()]);
        w.master.audit_copies();
        w.deliver();
        w
    }

    fn mark(&self, server: &str) -> World {
        let mut w = self.clone();
        w.absent.remove(server);
        w.master.mark_bad(server, &[BLOCK.to_string()]);
        w
    }

    fn clear(&self, server: &str) -> World {
        let mut w = self.clone();
        w.good.remove(server);
        w.master.mark_good(server, &[BLOCK.to_string()]);
        w
    }

    fn heal(&self) -> World {
        let mut w = self.clone();
        w.master.heal_wanted = false;
        heal_under_replicated_blocks(&mut w.master);
        w.deliver();
        w
    }

    /// The source of copy `i` runs it, if it still holds the block, and the
    /// Master records it.
    fn record(&self, i: usize, source: &str) -> World {
        let mut w = self.clone();
        let command = w.copies.remove(i);
        let target = command.target_chunk_server_address.clone();
        if !w.disk.contains(source) {
            // The copy fails and is not reported: it expires.
            w.master.copy_tracker.copies.remove(&command.command_id);
            return w;
        }
        w.disk.insert(target.clone());
        let report = ReplicaReport {
            block_id: BLOCK.into(),
            location: target,
            replaces_location: command.replaces_location.clone(),
            command_id: command.command_id.clone(),
            copy_name: 0,
        };
        assert!(w
            .master
            .take_pending_copy(&report.command_id, BLOCK, &report.location));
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
        w.deliver();
        w
    }

    fn delete(&self, server: &str) -> World {
        let mut w = self.clone();
        w.deletes.remove(server);
        w.disk.remove(server);
        w.master.confirm_deletes(server, &[BLOCK.to_string()]);
        w
    }

    fn vanish(&self) -> Vec<(String, World)> {
        let held: Vec<String> = self.loc().intersection(&self.disk).cloned().collect();
        // Never the last copy that a later step could still read.
        if self.lost == max_lost() || held.len() < 2 {
            return vec![];
        }
        held.iter()
            .map(|server| {
                let mut w = self.clone();
                w.disk.remove(server);
                w.lost += 1;
                (format!("Vanish({server})"), w)
            })
            .collect()
    }

    /// Every step but Vanish. A copy is read from any good listed server.
    fn steps(&self) -> Vec<(String, World)> {
        // The healer goes through the locations in their order, which is
        // arbitrary: every order gives it every choice the model has.
        let mut out = Vec::new();
        for order in orders(&self.master.files["/f"].blocks[0].locations) {
            let mut w = self.clone();
            w.master.files.get_mut("/f").unwrap().blocks[0].locations = order.clone();
            out.push((format!("Heal{order:?}"), w.heal()));
        }
        // A command or its report is lost, and the copy expires.
        for i in 0..self.copies.len() {
            let mut w = self.clone();
            let copy = w.copies.remove(i);
            w.master.copy_tracker.copies.remove(&copy.command_id);
            out.push((format!("Lose({i})"), w));
        }
        for s in self.master.chunk_servers.keys() {
            out.push((format!("Audit({s})"), self.audit(s)));
        }
        for s in &self.absent {
            out.push((format!("Mark({s})"), self.mark(s)));
        }
        for s in &self.good {
            out.push((format!("Clear({s})"), self.clear(s)));
        }
        for i in 0..self.copies.len() {
            for s in self.loc().difference(&self.bad()) {
                out.push((format!("Record({i},{s})"), self.record(i, s)));
            }
        }
        for s in &self.deletes {
            out.push((format!("Delete({s})"), self.delete(s)));
        }
        out
    }

    fn whole(&self) -> bool {
        let loc = self.loc();
        loc.len() == 3 && loc.is_subset(&self.disk)
    }

    /// One round in which every step that can be taken is taken.
    fn round(&self) -> World {
        let mut w = self.clone();
        // Old answers arrive first, then the ones to this round's audit.
        for s in w.absent.clone() {
            w = w.mark(&s);
        }
        for s in w.good.clone() {
            w = w.clear(&s);
        }
        for s in self.master.chunk_servers.keys() {
            w = w.audit(s);
        }
        for s in w.absent.clone() {
            w = w.mark(&s);
        }
        for s in w.good.clone() {
            w = w.clear(&s);
        }
        w = w.heal();
        while !w.copies.is_empty() {
            let good = w
                .loc()
                .difference(&w.bad())
                .find(|s| w.disk.contains(*s))
                .cloned();
            match good {
                Some(source) => w = w.record(0, &source),
                // It fails, and is forgotten once it expires.
                None => {
                    let copy = w.copies.remove(0);
                    w.master.copy_tracker.copies.remove(&copy.command_id);
                }
            }
        }
        for s in w.deletes.clone() {
            w = w.delete(&s);
        }
        w
    }
}

fn orders(items: &[String]) -> Vec<Vec<String>> {
    if items.is_empty() {
        return vec![vec![]];
    }
    (0..items.len())
        .flat_map(|i| {
            let mut rest = items.to_vec();
            let first = rest.remove(i);
            orders(&rest).into_iter().map(move |mut order| {
                order.insert(0, first.clone());
                order
            })
        })
        .collect()
}

/// `tlc_states`: the distinct states TLC finds for this many servers.
fn explore(servers: usize, tlc_states: usize) {
    let first = World::new(servers);
    let mut seen = HashSet::from([first.key()]);
    let mut queue = vec![(first, Vec::<String>::new())];
    let mut in_place = 0;
    while let Some((world, trace)) = queue.pop() {
        let loc = world.loc();
        assert!(
            loc.iter().any(|s| world.disk.contains(s)),
            "Readable: after {trace:?}"
        );
        assert!(
            world.deletes.is_disjoint(&loc),
            "NoDeleteOfListed: after {trace:?}"
        );
        in_place += world
            .copies
            .iter()
            .filter(|c| loc.contains(&c.target_chunk_server_address))
            .count();
        let mut healed = world.clone();
        for _ in 0..4 {
            healed = healed.round();
        }
        assert!(
            healed.whole() && healed.round().whole(),
            "HealsForGood: {:?} on {:?} after {trace:?}",
            healed.loc(),
            healed.disk
        );
        for (label, next) in world.vanish().into_iter().chain(world.steps()) {
            if seen.insert(next.key()) {
                let mut trace = trace.clone();
                trace.push(label);
                queue.push((next, trace));
            }
        }
    }
    println!("{servers} servers: {} states", seen.len());
    assert_eq!(seen.len(), tlc_states);
    if servers == 3 {
        assert!(in_place > 0, "no copy was made in place");
    }
}

#[test]
fn lost_copies_are_found_and_replaced() {
    // BlockAudit.cfg; with MaxLost = 2, 2,059.
    explore(
        4,
        if crate::conformance_full() {
            32_453
        } else {
            2_059
        },
    );
}

#[test]
fn lost_copies_are_replaced_in_place_when_every_server_has_one() {
    // BlockAudit-Three.cfg; with MaxLost = 2, 615.
    explore(
        3,
        if crate::conformance_full() {
            3_755
        } else {
            615
        },
    );
}
