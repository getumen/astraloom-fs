//! Checks finding and replacing lost copies against
//! formal/tla/BlockAudit.tla (BlockAudit.cfg and BlockAudit-Three.cfg).
//!
//! One replicated block on s1, s2, s3 of four ChunkServers, or of three. The
//! Master side is the code: `audit_copies` sends the CHECKs, `mark_bad` and
//! `mark_good` take the answers, `heal_under_replicated_blocks` schedules a
//! copy, and `take_pending_copy`, `Change::Copied` and `copied`
//! record it. The ChunkServers are the model's; they delete a copy only by its
//! name. Copies can vanish between any two steps, and the answer to a CHECK
//! can be old when it is recorded.
//!
//! The model has no names: a DELETE for a copy that is not there any more does
//! nothing. Here the names are real, and what is compared with the model is
//! which DELETEs still have their copy.
//!
//! The test explores every reachable state, checks the invariants Readable
//! and NoDeleteOfListed, and checks HealsForGood from each one: once no more
//! copies vanish, a few rounds of every step make the block whole, and it
//! stays so. It must reach as many states as TLC.

use super::blocks::{heal_under_replicated_blocks, Blocks, ChunkServerStatus};
use super::change::{Change, Changed};
use super::fork::{orders, Fork};
use super::*;
use crate::dfs::{ChunkServerCommand, ReplicaReport};
use std::collections::{BTreeMap, BTreeSet};

const BLOCK: &str = "b";
const PATH: &str = "/f";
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
    store: Fork,
    master: Blocks,
    /// By server: the name of its copy.
    disk: BTreeMap<String, u64>,
    /// Servers whose answer to a CHECK or VERIFY, that they have no (good)
    /// copy, is on its way to the Master.
    absent: BTreeSet<String>,
    /// Servers whose answer that their copy is good is on its way.
    good: BTreeSet<String>,
    copy: Option<ChunkServerCommand>,
    /// DELETEs to run: server and name.
    deletes: BTreeSet<(String, Option<u64>)>,
    lost: usize,
}

type Key = ([BTreeSet<String>; 6], Option<(String, String)>, usize);

impl World {
    fn new(servers: usize) -> Self {
        let (mut store, mut master) = (Fork::default(), Blocks::default());
        for i in 1..=servers {
            master
                .chunk_servers
                .insert(format!("s{i}"), ChunkServerStatus::default());
        }
        let copies = ["s1", "s2", "s3"].map(String::from);
        store.put(&FileMetadata {
            path: PATH.into(),
            blocks: vec![BlockInfo {
                block_id: BLOCK.into(),
                locations: copies.to_vec(),
                ..Default::default()
            }],
            ..Default::default()
        });
        World {
            store,
            master,
            disk: copies.map(|s| (s, 0)).into(),
            absent: BTreeSet::new(),
            good: BTreeSet::new(),
            copy: None,
            deletes: BTreeSet::new(),
            lost: 0,
        }
    }

    fn loc(&self) -> BTreeSet<String> {
        self.locations().into_iter().collect()
    }

    fn locations(&self) -> Vec<String> {
        self.store.file(PATH).unwrap().blocks[0].locations.clone()
    }

    fn held(&self) -> BTreeSet<String> {
        self.disk.keys().cloned().collect()
    }

    /// The servers whose copy a DELETE on its way removes.
    fn doomed(&self) -> BTreeSet<String> {
        let doomed = |(s, name): &&(String, Option<u64>)| {
            let held = self.disk.get(s);
            held.is_some() && (name.is_none() || held == name.as_ref())
        };
        self.deletes
            .iter()
            .filter(doomed)
            .map(|d| d.0.clone())
            .collect()
    }

    /// Has the keeper look at the file, with its locations in this order.
    fn look_at(&mut self, order: &[String], look: impl Fn(&mut Blocks)) {
        let mut file = self.store.file(PATH).unwrap();
        file.blocks[0].locations = order.to_vec();
        self.master.files = [(PATH.into(), file)].into();
        look(&mut self.master);
        self.master.files.clear();
        self.deliver();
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
                self.held(),
                self.bad(),
                self.absent.clone(),
                self.good.clone(),
                self.doomed(),
            ],
            self.copy.as_ref().map(|c| {
                let target = c.target_chunk_server_address.clone();
                (target, c.replaces_location.clone())
            }),
            self.lost,
        )
    }

    /// Heartbeats: the queued commands go to their servers. A CHECK or
    /// VERIFY is answered at once; the answer can wait.
    fn deliver(&mut self) {
        for (server, commands) in std::mem::take(&mut self.master.pending_commands) {
            for command in commands {
                match command.r#type {
                    1 => assert!(self.copy.replace(command).is_none(), "two copies"),
                    2 => {
                        self.deletes.insert((server.clone(), command.copy_name));
                    }
                    8 => {
                        // Audits of servers with nothing listed send none.
                        assert_eq!(command.check_block_ids, [BLOCK]);
                        if !self.disk.contains_key(&server) {
                            self.absent.insert(server.clone());
                        }
                    }
                    6 => {
                        if self.disk.contains_key(&server) {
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
        w.look_at(&self.locations(), Blocks::audit_copies);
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

    fn heal(&self, order: &[String]) -> World {
        let mut w = self.clone();
        w.look_at(order, heal_under_replicated_blocks);
        // For the keeper to look again soon.
        (w.master.heal_wanted, w.master.waiting) = Default::default();
        w
    }

    /// The copy is given up: the command or its report was lost.
    fn lose(&self) -> World {
        let mut w = self.clone();
        w.copy = None;
        w.master.copies.clear();
        w
    }

    /// The server `source` makes the copy, if it still holds the block, and the
    /// Master records it.
    fn record(&self, source: &str) -> World {
        if !self.disk.contains_key(source) {
            // The copy fails and is not reported: it expires.
            return self.lose();
        }
        let mut w = self.clone();
        let command = w.copy.take().unwrap();
        let target = command.target_chunk_server_address;
        let name = command.copy_name.unwrap();
        let held = w.disk.insert(target.clone(), name);
        assert!(held.is_none_or(|held| held <= name), "it has a newer one");
        let report = ReplicaReport {
            block_id: BLOCK.into(),
            location: target,
            replaces_location: command.replaces_location,
            command_id: command.command_id,
            copy_name: name,
        };
        let copy = w.master.take_pending_copy(&report).expect("it is pending");
        let copied = Change::Copied {
            block_id: BLOCK.into(),
            version: copy.version,
            location: copy.target.clone(),
            replaces: copy.replaces.clone(),
        };
        let changed = w.store.change(PATH, copied, 0);
        assert_ne!(changed, Changed::No, "only one copy is under way");
        w.master.copied(&copy, changed);
        w.deliver();
        w
    }

    fn delete(&self, delete: &(String, Option<u64>)) -> World {
        let mut w = self.clone();
        let (server, name) = delete;
        if name.is_none() || w.disk.get(server) == name.as_ref() {
            w.disk.remove(server);
        }
        w.deletes.remove(delete);
        w
    }

    fn vanish(&self) -> Vec<(String, World)> {
        let held: Vec<String> = self.loc().intersection(&self.held()).cloned().collect();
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
        for order in orders(&self.locations()) {
            out.push((format!("Heal{order:?}"), self.heal(&order)));
        }
        if self.copy.is_some() {
            out.push(("Lose".into(), self.lose()));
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
        if self.copy.is_some() {
            for s in self.loc().difference(&self.bad()) {
                out.push((format!("Record({s})"), self.record(s)));
            }
        }
        for s in &self.deletes {
            out.push((format!("Delete({s:?})"), self.delete(s)));
        }
        out
    }

    fn whole(&self) -> bool {
        let loc = self.loc();
        loc.len() == 3 && loc.is_subset(&self.held())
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
        // One at a time. If nothing good is left, it is given up.
        for _ in 0..3 {
            w = w.heal(&w.locations());
            if w.copy.is_some() {
                let good = w
                    .loc()
                    .difference(&w.bad())
                    .find(|s| w.disk.contains_key(*s))
                    .cloned();
                w = good.map_or_else(|| w.lose(), |source| w.record(&source));
            }
        }
        for s in w.deletes.clone() {
            w = w.delete(&s);
        }
        w
    }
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
            loc.iter().any(|s| world.disk.contains_key(s)),
            "Readable: after {trace:?}"
        );
        assert!(
            world.doomed().is_disjoint(&loc),
            "NoDeleteOfListed: after {trace:?}"
        );
        let copy = world.copy.as_ref();
        in_place += usize::from(copy.is_some_and(|c| loc.contains(&c.target_chunk_server_address)));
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
    // BlockAudit.cfg; with MaxLost = 2, 688.
    explore(
        4,
        if crate::conformance_full() {
            9_816
        } else {
            688
        },
    );
}

#[test]
fn lost_copies_are_replaced_in_place_when_every_server_has_one() {
    // BlockAudit-Three.cfg; with MaxLost = 2, 540.
    explore(
        3,
        if crate::conformance_full() {
            2_933
        } else {
            540
        },
    );
}
