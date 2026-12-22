//! Checks `Change::Copied` against formal/tla/CopyNames.tla (CopyNames.cfg):
//! copies and DELETEs of one block that come at any time and again, from
//! whoever led when they were sent.
//!
//! The locations, their version and the names are in the metadata, and are
//! changed only by the real code, which also says which copy is to be deleted.
//! The ChunkServers' two rules (never a lower name, delete only by name) are
//! written here: the ChunkServer does not have them yet.
//!
//! The test explores every reachable state, checks Held, and must reach as
//! many states as TLC.

use super::*;
use raftstore::kv::MemKv;
use std::collections::{BTreeMap, BTreeSet};

const PATH: &str = "/f";
const SERVERS: [&str; 3] = ["s1", "s2", "s3"];
const MAX_VERSION: u64 = 3;
/// Distinct states TLC finds for CopyNames.cfg.
const TLC_STATES: usize = 11_128;

/// By server: the name of its copy.
type Copies = BTreeMap<&'static str, u64>;

#[derive(Clone, PartialEq, Eq, Hash)]
struct State {
    /// The listed copies in every version up to the current one.
    listed: Vec<Copies>,
    disk: Copies,
    /// Sent: at a server, for a name.
    deletes: BTreeSet<(&'static str, u64)>,
    /// Copies made: the target, and the version they were made for.
    reports: BTreeSet<(&'static str, u64)>,
}

#[derive(Clone)]
struct World {
    /// The metadata, as it is stored.
    file: Vec<u8>,
    state: State,
}

fn server(name: &str) -> &'static str {
    SERVERS.into_iter().find(|s| *s == name).unwrap()
}

impl World {
    fn new() -> Self {
        let block = BlockInfo {
            block_id: "b".into(),
            locations: vec!["s1".into(), "s2".into()],
            ..Default::default()
        };
        let file = FileMetadata {
            path: PATH.into(),
            blocks: vec![block],
            ..Default::default()
        };
        let first = Copies::from([("s1", 0), ("s2", 0)]);
        World {
            file: file.encode_to_vec(),
            state: State {
                listed: vec![first.clone()],
                disk: first,
                deletes: BTreeSet::new(),
                reports: BTreeSet::new(),
            },
        }
    }

    fn version(&self) -> u64 {
        self.state.listed.len() as u64 - 1
    }

    /// The report of a copy arrives at the leader. None if it changes nothing.
    fn record(&self, (location, version): (&'static str, u64), replaces: &str) -> Option<World> {
        let kv = MemKv::default();
        let mut batch = WriteBatch::default();
        batch.put(key(PATH, kind::FILE, b""), self.file.clone());
        kv.apply(batch);
        let copied = Change::Copied {
            block_id: "b".into(),
            version,
            location: location.into(),
            replaces: replaces.into(),
        };
        let (batch, changed) = change(&kv.now(), PATH, copied, 0).unwrap();
        assert_eq!(batch.is_empty(), changed == Changed::No);
        if batch.is_empty() {
            return None;
        }
        kv.apply(batch);
        let file = Reader(&kv.now()).file(PATH).unwrap().unwrap();
        let block = &file.blocks[0];
        assert_eq!(block.locations_version, self.version() + 1);
        assert_eq!(block.copy_names.len(), block.locations.len());
        let servers = block.locations.iter().map(|l| server(l));
        let mut next = self.clone();
        let listed: Copies = servers.zip(block.copy_names.iter().copied()).collect();
        assert_eq!(
            listed.len(),
            block.locations.len(),
            "a server is listed twice"
        );
        next.state.listed.push(listed);
        next.file = file.encode_to_vec();
        if let Changed::Replaced { server: at, name } = changed {
            next.state.deletes.insert((server(&at), name));
        }
        Some(next)
    }

    fn steps(&self) -> Vec<World> {
        let mut out = Vec::new();
        for version in 0..=self.version().min(MAX_VERSION - 1) {
            for source in self.state.listed[version as usize].keys() {
                for target in SERVERS.into_iter().filter(|t| t != source) {
                    let held = self.state.disk.get(target);
                    let newer = held.is_some_and(|name| *name > version + 1);
                    if self.state.disk.contains_key(source) && !newer {
                        let mut next = self.clone();
                        next.state.disk.insert(target, version + 1);
                        next.state.reports.insert((target, version));
                        out.push(next);
                    }
                }
            }
        }
        if self.version() < MAX_VERSION {
            for report in &self.state.reports {
                // What the command said that the copy replaces.
                let then = &self.state.listed[report.1 as usize];
                if then.contains_key(report.0) {
                    out.extend(self.record(*report, report.0));
                } else {
                    let replaced = then.keys().copied().chain([""]);
                    out.extend(replaced.filter_map(|r| self.record(*report, r)));
                }
            }
        }
        for (at, name) in &self.state.deletes {
            if self.state.disk.get(at) == Some(name) {
                let mut next = self.clone();
                next.state.disk.remove(at);
                out.push(next);
            }
        }
        out
    }

    fn check(&self) {
        for (at, name) in self.state.listed.last().unwrap() {
            let held = self.state.disk.get(at);
            let held = held.unwrap_or_else(|| panic!("Held: {at} has no copy {name}"));
            let doomed = self.state.deletes.contains(&(*at, *held));
            assert!(!doomed, "Held: a DELETE is on its way to {held} at {at}");
        }
    }
}

#[test]
fn copies_have_names_like_the_model_says() {
    let first = World::new();
    let mut seen = HashSet::from([first.state.clone()]);
    let mut queue = vec![first];
    while let Some(world) = queue.pop() {
        for next in world.steps() {
            next.check();
            if seen.insert(next.state.clone()) {
                queue.push(next);
            }
        }
    }
    assert_eq!(seen.len(), TLC_STATES);
}

/// No leader schedules these, so the model does not have them.
#[test]
fn a_server_is_not_listed_twice() {
    for replaces in ["", "s1", "s3"] {
        assert!(World::new().record(("s2", 0), replaces).is_none());
    }
}
