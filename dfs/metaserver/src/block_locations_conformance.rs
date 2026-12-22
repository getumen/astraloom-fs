//! Checks the Master's block location tracking against
//! formal/tla/BlockLocations.tla (Fixed = TRUE, BlockLocations.cfg).
//!
//! One replicated block on s1, s2, s3 of four ChunkServers. The Master side
//! is the code: `copy_target_blocked` decides which targets a scheduler may
//! use, `schedule_copy` and `schedule_delete` queue commands,
//! `take_pending_copy` accepts a report, `apply_master_command` applies the
//! UpdateBlockLocation entry, `replica_recorded` reacts to it,
//! `confirm_deletes` and `expire_pending_copies` clear the tracker. The
//! ChunkServers are the model's: a server runs its commands in order, a
//! copy needs the server's own copy, and a DELETE removes the local copy and
//! is confirmed as it runs. Commands, reports and pending copies can be
//! lost, and the Master may consider any server dead or live at any time.
//! The scheduler may pick any source, target and replaced server the model
//! allows (Targets excludes what copy_target_blocked reports).
//!
//! The test explores every reachable state breadth-first and checks
//! LocationsHeld (every listed location holds the block) and Readable.

use crate::dfs::{BlockInfo, ChunkServerCommand, FileMetadata, ReplicaReport};
use crate::master::{ChunkServerStatus, MasterState};
use crate::simple_raft::{apply_master_command, MasterCommand};
use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};

const BLOCK: &str = "b";
const SERVERS: [&str; 4] = ["s1", "s2", "s3", "s4"];
/// Scheduled copies. BlockLocations.cfg uses 3, which formal/check.sh runs
/// (CONFORMANCE_FULL=1, 343,936 states, about 30 s in a release build); unit test
/// runs use 2 (17,248 states, about 3 s in a debug build). Some broken variants need 3: a
/// Master that records reports of copies it no longer tracks loses a copy
/// only after 12 steps and three schedules.
fn max_schedule() -> usize {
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
    queues: BTreeMap<String, VecDeque<ChunkServerCommand>>,
    reports: Vec<ReplicaReport>,
    /// Command ids in the order they were scheduled.
    ids: Vec<String>,
}

#[derive(Default, Debug)]
struct Stats {
    states: usize,
    moves_recorded: usize,
    deletes_run: usize,
    expired: usize,
    ignored_reports: usize,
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
                    locations: vec!["s1".into(), "s2".into(), "s3".into()],
                    ..Default::default()
                }],
                ..Default::default()
            },
        );
        for s in SERVERS {
            master
                .chunk_servers
                .insert(s.into(), ChunkServerStatus::default());
        }
        World {
            master,
            disk: ["s1", "s2", "s3"].iter().map(|s| s.to_string()).collect(),
            queues: SERVERS
                .iter()
                .map(|s| (s.to_string(), VecDeque::new()))
                .collect(),
            reports: vec![],
            ids: vec![],
        }
    }

    fn loc(&self) -> Vec<String> {
        self.master.files["/f"].blocks[0].locations.clone()
    }

    fn live(&self, s: &str) -> bool {
        self.master.chunk_servers.contains_key(s)
    }

    /// Heartbeats: the Master's queued commands go to their servers.
    fn deliver(&mut self) {
        for (server, cmds) in self.master.pending_commands.drain() {
            self.queues.entry(server).or_default().extend(cmds);
        }
    }

    fn canonical(&self, id: &str) -> String {
        match self.ids.iter().position(|i| i == id) {
            Some(n) => format!("#{}", n),
            None => id.to_string(),
        }
    }

    fn fingerprint(&self) -> String {
        let cmd = |c: &ChunkServerCommand| {
            format!(
                "{}:{}:{}:{}",
                c.r#type,
                c.target_chunk_server_address,
                c.replaces_location,
                self.canonical(&c.command_id)
            )
        };
        let queues: Vec<Vec<String>> = self
            .queues
            .values()
            .map(|q| q.iter().map(cmd).collect())
            .collect();
        let mut reports: Vec<String> = self
            .reports
            .iter()
            .map(|r| {
                format!(
                    "{}:{}:{}",
                    r.location,
                    r.replaces_location,
                    self.canonical(&r.command_id)
                )
            })
            .collect();
        reports.sort();
        let mut copies: Vec<String> = self
            .master
            .copy_tracker
            .copies
            .iter()
            .map(|(id, c)| format!("{}:{}", self.canonical(id), c.target))
            .collect();
        copies.sort();
        let deletes: BTreeSet<&String> = self
            .master
            .copy_tracker
            .deletes
            .get(BLOCK)
            .map(|s| s.iter().collect())
            .unwrap_or_default();
        let live: BTreeSet<&String> = self.master.chunk_servers.keys().collect();
        format!(
            "{:?}|{:?}|{:?}|{:?}|{:?}|{:?}|{:?}|{:?}|{}",
            self.loc(),
            self.disk,
            live,
            queues,
            reports,
            copies,
            deletes,
            self.master.pending_commands.len(),
            self.ids.len()
        )
    }

    /// Every enabled successor, with a label for traces.
    fn successors(&self, stats: &mut Stats) -> Vec<(String, World)> {
        let mut out = Vec::new();
        let loc = self.loc();
        // Schedule a copy src -> tgt replacing rpl ("" = none).
        if self.ids.len() < max_schedule() {
            for src in loc.iter().filter(|s| self.live(s)) {
                for tgt in SERVERS.iter().filter(|t| {
                    self.live(t)
                        && !loc.iter().any(|l| l == *t)
                        && !self.master.copy_target_blocked(BLOCK, t)
                }) {
                    let mut replaced: Vec<&str> = vec![src.as_str(), ""];
                    replaced.extend(loc.iter().filter(|l| !self.live(l)).map(String::as_str));
                    for rpl in replaced {
                        let mut w = self.clone();
                        let before: HashSet<String> =
                            w.master.copy_tracker.copies.keys().cloned().collect();
                        w.master.schedule_copy(
                            src,
                            ChunkServerCommand {
                                r#type: 1,
                                block_id: BLOCK.into(),
                                target_chunk_server_address: tgt.to_string(),
                                replaces_location: rpl.into(),
                                ..Default::default()
                            },
                        );
                        let id = w
                            .master
                            .copy_tracker
                            .copies
                            .keys()
                            .find(|k| !before.contains(*k))
                            .cloned()
                            .expect("schedule_copy records the copy");
                        w.ids.push(id);
                        w.deliver();
                        out.push((format!("Schedule({},{},{:?})", src, tgt, rpl), w));
                    }
                }
            }
        }
        for s in SERVERS {
            let Some(head) = self.queues[s].front() else {
                continue;
            };
            // Run the next command.
            let mut w = self.clone();
            let cmd = w.queues.get_mut(s).unwrap().pop_front().unwrap();
            if cmd.r#type == 2 {
                w.disk.remove(s);
                w.master.confirm_deletes(s, &[BLOCK.to_string()]);
                stats.deletes_run += 1;
                out.push((format!("RunDelete({})", s), w));
            } else if self.disk.contains(s) {
                w.disk.insert(head.target_chunk_server_address.clone());
                w.reports.push(ReplicaReport {
                    block_id: BLOCK.into(),
                    location: cmd.target_chunk_server_address.clone(),
                    replaces_location: cmd.replaces_location.clone(),
                    command_id: cmd.command_id.clone(),
                    copy_name: 0,
                });
                out.push((format!("RunCopy({})", s), w));
            }
            // Lose it.
            let mut w = self.clone();
            w.queues.get_mut(s).unwrap().pop_front();
            out.push((format!("LoseCommand({})", s), w));
        }
        for i in 0..self.reports.len() {
            // Record the report (record_new_replicas).
            let mut w = self.clone();
            let r = w.reports.remove(i);
            if w.master
                .take_pending_copy(&r.command_id, BLOCK, &r.location)
            {
                apply_master_command(
                    &mut w.master,
                    &MasterCommand::UpdateBlockLocation {
                        block_id: BLOCK.into(),
                        location: r.location.clone(),
                        replaces_location: r.replaces_location.clone(),
                        op_id: "update".into(),
                    },
                );
                let replaced = w.master.op_outcomes.take("update") == Some(Ok(()));
                w.master.replica_recorded(&r, replaced);
                w.deliver();
                if replaced {
                    stats.moves_recorded += 1;
                }
            } else {
                stats.ignored_reports += 1;
            }
            out.push((format!("Record({})", r.location), w));
            // Lose it.
            let mut w = self.clone();
            w.reports.remove(i);
            out.push(("LoseReport".to_string(), w));
        }
        // A pending copy expires.
        for id in self.master.copy_tracker.copies.keys() {
            let mut w = self.clone();
            w.master
                .copy_tracker
                .copies
                .get_mut(id)
                .unwrap()
                .scheduled_at_ms = 0;
            w.master.expire_pending_copies(10_000, 1_000);
            stats.expired += 1;
            out.push((format!("Expire({})", self.canonical(id)), w));
        }
        // The Master considers a server dead, or live again.
        for s in SERVERS {
            let mut w = self.clone();
            if w.master.chunk_servers.remove(s).is_none() {
                w.master
                    .chunk_servers
                    .insert(s.into(), ChunkServerStatus::default());
            }
            out.push((format!("Liveness({})", s), w));
        }
        out
    }

    fn invariants(&self) -> Result<(), String> {
        let loc = self.loc();
        if let Some(s) = loc.iter().find(|s| !self.disk.contains(*s)) {
            return Err(format!("LocationsHeld: {} is listed but has no copy", s));
        }
        if !loc.iter().any(|s| self.disk.contains(s)) {
            return Err("Readable: no listed location has the block".into());
        }
        Ok(())
    }
}

fn explore() -> Result<Stats, String> {
    let mut stats = Stats::default();
    let start = World::new();
    let mut seen = HashSet::from([start.fingerprint()]);
    let mut queue = VecDeque::from([(start, Vec::<String>::new())]);
    while let Some((world, trace)) = queue.pop_front() {
        stats.states += 1;
        for (label, next) in world.successors(&mut stats) {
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
fn test_block_location_code_conforms_to_model() {
    let stats = explore().unwrap_or_else(|e| panic!("{}", e));
    println!("max_schedule {}: {:?}", max_schedule(), stats);
    assert!(stats.moves_recorded > 0, "{:?}", stats);
    assert!(stats.deletes_run > 0, "{:?}", stats);
    assert!(stats.expired > 0, "{:?}", stats);
    assert!(stats.ignored_reports > 0, "{:?}", stats);
}
