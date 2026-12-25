//! Checks EC conversion against formal/tla/EcConvert.tla (EcConvert.cfg:
//! three servers, EC(2,1), replicas on two servers, two encodes, two
//! versions).
//!
//! The Master is the code: `schedule_ec_encode`, `encode_reported`,
//! `take_verified_encode` and `expire_pending_encodes` of its `Blocks`, the
//! step that `Keeper::record_encoding` makes, and `Op::Encode` in the metadata,
//! whose garbage is deleted at any time (BlockGc.tla has the grace period).
//! The step is evaluated any number of times, also while a rename holds the
//! file. Versions are published with Create, Allocate and Complete. The ChunkServers are the
//! model's: a server holding the block, faulty or not, writes the shards one
//! at a time and reports when all are written; the server the Master sends
//! the VERIFY_EC to reports whether they decode to the block (they do not if
//! the encoder is faulty); commands and reports can be lost; DELETE commands
//! run in any order. The test explores every reachable state breadth-first
//! and checks the model's invariants on the real state: each version, also an
//! old one that is kept, reads as itself (`Current`), can be read
//! (`Readable`), and its EC block is not a faulty encoder's (`Intact`).

use super::blocks::{Blocks, ChunkServerStatus};
use super::change::Change;
use super::fork::{complete, Fork};
use super::keeper::record_encoding;
use super::step::{Done, Step};
use super::*;
use crate::dfs::{ChunkServerCommand, EcEncodeReport, EcVerifyReport};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

const PATH: &str = "/obj";
const SERVERS: [&str; 3] = ["s1", "s2", "s3"];
const REP_LOCS: [&str; 2] = ["s1", "s2"];
const K: usize = 2;
/// Scheduled encodes. EcConvert.cfg uses 2, which formal/check.sh runs
/// (CONFORMANCE_FULL=1); unit test runs use 1.
fn max_encodes() -> usize {
    if crate::conformance_full() {
        2
    } else {
        1
    }
}
const MAX_GEN: u64 = 2;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum St {
    Sent,
    Reported,
    /// The VERIFY_EC sent, to the verifier.
    Verifying(ChunkServerCommandKey),
    /// The verifier's report: the command, the verifier and the verdict.
    Checked(ChunkServerCommandKey, bool),
    Lost,
    Proposed,
    Done,
}

/// A VERIFY_EC command and the server it was sent to.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct ChunkServerCommandKey {
    verifier: String,
    command_id: String,
}

#[derive(Clone)]
struct Encode {
    source: String,
    cmd: ChunkServerCommand,
    /// The encoder is faulty: its shards do not decode to the block.
    bad: bool,
    /// The version current when it was scheduled (the model's egen).
    gen: u64,
    st: St,
    /// Set once it is proposed: the step, which is the same each time.
    step: Option<Step>,
    /// The first answer.
    answer: Option<bool>,
}

#[derive(Clone)]
struct World {
    store: Fork,
    master: Blocks,
    disk: BTreeMap<String, BTreeSet<String>>,
    gen: u64,
    encodes: Vec<Encode>,
}

fn rep(g: u64) -> String {
    format!("r{}", g)
}

impl World {
    fn new() -> Self {
        let mut master = Blocks::default();
        for s in SERVERS {
            master.chunk_servers.insert(
                s.into(),
                ChunkServerStatus {
                    available_space: 1,
                    ..Default::default()
                },
            );
        }
        let mut w = World {
            store: Fork::default(),
            master,
            disk: SERVERS
                .iter()
                .map(|s| (s.to_string(), BTreeSet::new()))
                .collect(),
            gen: 0,
            encodes: Vec::new(),
        };
        w.publish();
        w
    }

    /// Publishes the next version with a replicated block on REP_LOCS.
    fn publish(&mut self) {
        self.gen += 1;
        let block = rep(self.gen);
        self.store.stage(PATH, &block, &REP_LOCS, self.gen);
        let complete = complete(&block, &REP_LOCS);
        self.store.request(PATH, complete, self.gen).unwrap();
        for s in REP_LOCS {
            self.disk.get_mut(s).unwrap().insert(block.clone());
        }
    }

    fn file(&self) -> FileMetadata {
        self.store.file(PATH).unwrap()
    }

    /// All versions there were, in order: none is forgotten.
    fn versions(&self) -> Vec<FileMetadata> {
        let old = Reader(&self.store.view()).old(PATH).unwrap();
        let mut versions: Vec<_> = old.into_iter().map(|o| o.version).collect();
        versions.push(self.file());
        versions
    }

    /// Canonical names for the random ids, in order of the encodes.
    fn aliases(&self) -> Vec<(String, String)> {
        let mut out = Vec::new();
        for (i, e) in self.encodes.iter().enumerate() {
            out.push((e.cmd.ec_block_id.clone(), format!("E{}", i)));
            out.push((e.cmd.command_id.clone(), format!("C{}", i)));
            if let St::Verifying(k) | St::Checked(k, _) = &e.st {
                out.push((k.command_id.clone(), format!("V{}", i)));
            }
        }
        out
    }

    fn fingerprint(&self) -> String {
        let versions: Vec<_> = self.versions();
        let mut tracked: Vec<&String> = self.master.encodes.keys().collect();
        tracked.sort();
        let mut queued: Vec<_> = self
            .master
            .pending_commands
            .iter()
            .map(|(s, c)| {
                let ids: BTreeSet<_> = c.iter().map(|c| (c.r#type, &c.block_id)).collect();
                (s, ids)
            })
            .collect();
        queued.sort();
        let states: Vec<_> = self
            .encodes
            .iter()
            .map(|e| (&e.st, e.gen, e.bad, e.answer))
            .collect();
        let mut s = format!(
            "{}|{:?}|{:?}|{:?}|{:?}|{:?}",
            self.gen,
            versions
                .iter()
                .flat_map(|v| &v.blocks)
                .map(|b| (&b.block_id, &b.locations))
                .collect::<Vec<_>>(),
            self.disk,
            states,
            tracked,
            queued
        );
        for (id, alias) in self.aliases() {
            s = s.replace(&id, &alias);
        }
        s
    }

    fn content(&self, block_id: &str) -> Option<u64> {
        (1..=MAX_GEN).find(|g| rep(*g) == block_id).or_else(|| {
            self.encodes
                .iter()
                .find(|e| e.cmd.ec_block_id == block_id)
                .map(|e| e.gen)
        })
    }

    fn invariants(&self) -> std::result::Result<(), String> {
        let versions = self.versions();
        assert_eq!(versions.len() as u64, self.gen);
        for (version, gen) in versions.iter().zip(1..) {
            self.version_is_there(version, gen)?;
        }
        Ok(())
    }

    fn version_is_there(&self, file: &FileMetadata, gen: u64) -> std::result::Result<(), String> {
        let [block] = &file.blocks[..] else {
            return Err(format!("{} blocks", file.blocks.len()));
        };
        if self.content(&block.block_id) != Some(gen) {
            return Err(format!(
                "Current: block {} of version {} holds version {:?}",
                block.block_id,
                gen,
                self.content(&block.block_id),
            ));
        }
        let holders = block
            .locations
            .iter()
            .filter(|l| self.disk[*l].contains(&block.block_id))
            .count();
        if let Some(e) = self
            .encodes
            .iter()
            .find(|e| e.cmd.ec_block_id == block.block_id)
        {
            if e.bad {
                return Err(format!(
                    "Intact: block {} is the shards of a faulty encoder",
                    block.block_id
                ));
            }
        }
        let needed = if block.ec_data_shards > 0 { K } else { 1 };
        if holders < needed {
            return Err(format!(
                "Readable: block {} on {} of {:?}, needs {}",
                block.block_id, holders, block.locations, needed
            ));
        }
        Ok(())
    }

    fn schedule(&mut self, bad: bool) -> bool {
        if self.encodes.len() >= max_encodes() {
            return false;
        }
        let file = self.file();
        let block_id = file.blocks[0].block_id.clone();
        self.master.files = [(PATH.into(), file)].into();
        let scheduled = self.master.schedule_ec_encode(PATH, &block_id, 2, 1);
        self.master.files.clear();
        if scheduled.is_err() {
            return false;
        }
        let (source, cmd) = self
            .master
            .pending_commands
            .iter_mut()
            .find_map(|(s, cmds)| {
                let i = cmds.iter().position(|c| c.r#type == 5)?;
                Some((s.clone(), cmds.remove(i)))
            })
            .expect("an ENCODE_EC command");
        self.master.pending_commands.retain(|_, c| !c.is_empty());
        self.encodes.push(Encode {
            source,
            cmd,
            bad,
            gen: self.gen,
            st: St::Sent,
            step: None,
            answer: None,
        });
        true
    }

    fn write_shard(&mut self, i: usize, shard: usize) -> bool {
        let e = &self.encodes[i];
        let target = e.cmd.ec_shard_targets[shard].clone();
        if e.st != St::Sent
            || !self.disk[&e.source].contains(&e.cmd.block_id)
            || self.disk[&target].contains(&e.cmd.ec_block_id)
        {
            return false;
        }
        let id = e.cmd.ec_block_id.clone();
        self.disk.get_mut(&target).unwrap().insert(id);
        true
    }

    fn report(&mut self, i: usize) -> bool {
        let e = &self.encodes[i];
        if e.st != St::Sent
            || !e
                .cmd
                .ec_shard_targets
                .iter()
                .all(|t| self.disk[t].contains(&e.cmd.ec_block_id))
        {
            return false;
        }
        self.encodes[i].st = St::Reported;
        true
    }

    fn lose(&mut self, i: usize) -> bool {
        if !matches!(
            self.encodes[i].st,
            St::Sent | St::Reported | St::Verifying(_) | St::Checked(..)
        ) {
            return false;
        }
        self.encodes[i].st = St::Lost;
        true
    }

    fn expire(&mut self, i: usize) -> bool {
        let id = &self.encodes[i].cmd.command_id;
        let Some(p) = self.master.encodes.get_mut(id) else {
            return false;
        };
        p.scheduled_at_ms = 0;
        self.master.expire_pending_encodes(1_000, 10);
        true
    }

    /// The Master takes the encoder's report.
    fn assign(&mut self, i: usize) -> bool {
        if self.encodes[i].st != St::Reported {
            return false;
        }
        let e = &self.encodes[i];
        let report = EcEncodeReport {
            shard_blake3: vec![vec![1; 32]; e.cmd.ec_shard_targets.len()],
            command_id: e.cmd.command_id.clone(),
            block_id: e.cmd.block_id.clone(),
            ec_block_id: e.cmd.ec_block_id.clone(),
        };
        let source = e.source.clone();
        if self.master.encode_reported(&report, &source).is_err() {
            self.encodes[i].st = St::Done;
            return true;
        }
        let (verifier, cmd) = self
            .master
            .pending_commands
            .iter_mut()
            .find_map(|(s, cmds)| {
                let j = cmds.iter().position(|c| c.r#type == 7)?;
                Some((s.clone(), cmds.remove(j)))
            })
            .expect("a VERIFY_EC command");
        self.master.pending_commands.retain(|_, c| !c.is_empty());
        assert_ne!(verifier, source, "the encoder verifies its own shards");
        assert_eq!(cmd.block_id, self.encodes[i].cmd.ec_block_id);
        self.encodes[i].st = St::Verifying(ChunkServerCommandKey {
            verifier,
            command_id: cmd.command_id,
        });
        true
    }

    /// The verifier reads every shard and reports whether they decode to
    /// the block.
    fn check(&mut self, i: usize) -> bool {
        let e = &self.encodes[i];
        let St::Verifying(k) = &e.st else {
            return false;
        };
        if !e
            .cmd
            .ec_shard_targets
            .iter()
            .all(|t| self.disk[t].contains(&e.cmd.ec_block_id))
        {
            return false;
        }
        self.encodes[i].st = St::Checked(k.clone(), !e.bad);
        true
    }

    /// The Master takes the verifier's report.
    fn accept(&mut self, i: usize) -> bool {
        let St::Checked(k, verified) = self.encodes[i].st.clone() else {
            return false;
        };
        let report = EcVerifyReport {
            command_id: k.command_id.clone(),
            ec_block_id: self.encodes[i].cmd.ec_block_id.clone(),
            verified,
        };
        match self.master.take_verified_encode(&report, &k.verifier) {
            Ok(Some(p)) => {
                self.encodes[i].st = St::Proposed;
                self.encodes[i].step = Some(record_encoding(p, self.gen + 1_000));
            }
            Ok(None) | Err(_) => self.encodes[i].st = St::Done,
        }
        true
    }

    /// The step is evaluated, perhaps while a rename holds the file. The
    /// answer arrives, or it is lost and the step comes again.
    fn commit(&mut self, i: usize, held: bool, lost: bool) -> bool {
        if self.encodes[i].st != St::Proposed {
            return false;
        }
        let id = RequestId {
            client: "a rename".into(),
            stamp: 1,
        };
        let lock = id.key_as(PATH, kind::LOCK);
        if held {
            let mut batch = WriteBatch::default();
            batch.put(lock.clone(), "");
            self.store.write(batch);
        }
        let step = self.encodes[i].step.clone().unwrap();
        let Done::Answer(Ok(Reply::Encoded(taken))) = self.store.step(step, 0) else {
            panic!("no answer");
        };
        if held {
            let mut batch = WriteBatch::default();
            batch.delete(lock);
            self.store.write(batch);
        }
        // What is garbage now, is deleted at any time.
        let (garbage, _) = Reader(&self.store.view()).garbage(b"", 10).unwrap();
        let first = key(PATH, kind::GARBAGE, b"");
        for (at, garbage) in garbage {
            let block_id = String::from_utf8(at[first.len()..].to_vec()).unwrap();
            for server in &garbage.locations {
                self.master.delete_copy(server, &block_id, None);
            }
            let block_ids = vec![block_id];
            self.store.change(PATH, Change::Collected { block_ids }, 0);
        }
        self.encodes[i].answer.get_or_insert(taken);
        if !lost {
            self.encodes[i].st = St::Done;
        }
        true
    }

    fn run_deletes(&self) -> Vec<World> {
        let mut out = Vec::new();
        for (server, cmds) in &self.master.pending_commands {
            for (j, c) in cmds.iter().enumerate() {
                assert_eq!(c.r#type, 2, "only DELETEs stay queued");
                let mut w = self.clone();
                w.master.pending_commands.get_mut(server).unwrap().remove(j);
                w.master.pending_commands.retain(|_, c| !c.is_empty());
                w.disk.get_mut(server).unwrap().remove(&c.block_id);
                out.push(w);
            }
        }
        out
    }
}

#[derive(Default, Debug)]
struct Stats {
    states: usize,
    converted: usize,
    refused: usize,
    rejected: usize,
    expired: usize,
    overwritten_while_encoding: usize,
    repeated: usize,
    old_converted: usize,
}

fn explore() -> std::result::Result<Stats, String> {
    let mut stats = Stats::default();
    let start = World::new();
    let mut seen = HashSet::from([start.fingerprint()]);
    let mut queue = VecDeque::from([(start, Vec::<String>::new())]);
    while let Some((world, trace)) = queue.pop_front() {
        stats.states += 1;
        if stats.states % 100_000 == 0 {
            eprintln!("{} states, {} queued", stats.states, queue.len());
        }
        if world.file().blocks[0].ec_data_shards > 0 {
            stats.converted += 1;
        }
        let versions = world.versions();
        let (_, old) = versions.split_last().unwrap();
        stats.old_converted += usize::from(old.iter().any(|v| v.blocks[0].ec_data_shards > 0));
        let again = |e: &Encode| e.st == St::Proposed && e.answer.is_some();
        stats.repeated += usize::from(world.encodes.iter().any(again));
        let mut moves: Vec<(String, World)> = Vec::new();
        let mut try_move = |label: String, f: &dyn Fn(&mut World) -> bool| {
            let mut w = world.clone();
            if f(&mut w) {
                moves.push((label, w));
            }
        };
        try_move("Schedule".into(), &|w| w.schedule(false));
        try_move("ScheduleFaulty".into(), &|w| w.schedule(true));
        if world.gen < MAX_GEN {
            try_move("Overwrite".into(), &|w| {
                w.publish();
                true
            });
        }
        for i in 0..world.encodes.len() {
            for shard in 0..SERVERS.len() {
                try_move(format!("WriteShard(e{},{})", i, shard), &|w| {
                    w.write_shard(i, shard)
                });
            }
            try_move(format!("Report(e{})", i), &|w| w.report(i));
            try_move(format!("Lose(e{})", i), &|w| w.lose(i));
            try_move(format!("Expire(e{})", i), &|w| w.expire(i));
            try_move(format!("Assign(e{})", i), &|w| w.assign(i));
            try_move(format!("Check(e{})", i), &|w| w.check(i));
            try_move(format!("Accept(e{})", i), &|w| w.accept(i));
            for (held, lost) in [(false, false), (false, true), (true, false), (true, true)] {
                let label = format!("Commit(e{}, held: {}, lost: {})", i, held, lost);
                try_move(label, &|w| w.commit(i, held, lost));
            }
        }
        for w in world.run_deletes() {
            moves.push(("RunDelete".into(), w));
        }
        for (label, next) in moves {
            if label.starts_with("Accept")
                && matches!(
                    world.encodes[label[8..label.len() - 1].parse::<usize>().unwrap()].st,
                    St::Checked(_, false)
                )
            {
                stats.rejected += 1;
            }
            if label.starts_with("Expire") {
                stats.expired += 1;
            }
            if label.starts_with("Commit") && next.file().blocks[0].ec_data_shards == 0 {
                stats.refused += 1;
            }
            if label == "Overwrite" && next.encodes.iter().any(|e| e.st != St::Done) {
                stats.overwritten_while_encoding += 1;
            }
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
fn blocks_are_encoded_like_the_model_says() {
    let stats = explore().unwrap_or_else(|e| panic!("{}", e));
    println!("{:?}", stats);
    assert!(stats.converted > 0, "{:?}", stats);
    assert!(stats.refused > 0, "{:?}", stats);
    assert!(stats.rejected > 0, "{:?}", stats);
    assert!(stats.expired > 0, "{:?}", stats);
    assert!(stats.overwritten_while_encoding > 0, "{:?}", stats);
    assert!(stats.repeated > 0, "{:?}", stats);
    assert!(stats.old_converted > 0, "{:?}", stats);
}
