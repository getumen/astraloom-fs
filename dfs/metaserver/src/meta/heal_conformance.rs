//! Checks what the healer does about ChunkServers that it does not hear
//! against formal/tla/HealRacks.tla (HealRacks.cfg) and
//! formal/tla/HealShards.tla (HealShards.cfg, HealShards-Spares.cfg).
//!
//! The code is `heal_under_replicated_blocks`, with `may_replace` and
//! `copy_apart`, and `change`, which records what it had made. Of several
//! copies that it wants, the one whose name is the next one is made first.
//!
//! From each state that the code reaches, any set of servers may be heard. The
//! healer takes the server with the most free space among the equally good
//! ones, so each step is tried with each server having the most, and the list
//! of the locations in both directions. Each step has to be one of the model,
//! and when there is nothing that the code does, there must be nothing that the
//! model would do: so it heals what the model heals. The code must reach as
//! many states as TLC finds. A server that is lost (`lost`) only makes no copy
//! and gets none, which here is a step that does not happen.

use super::change::{change, Change, Changed};
use super::*;
use crate::master::{heal_under_replicated_blocks, ChunkServerStatus, MasterState};
use raftstore::kv::MemKv;
use std::collections::BTreeSet;

type Set = BTreeSet<&'static str>;

const PATH: &str = "/f";

struct Model {
    servers: &'static [&'static str],
    /// Data and parity shards; none for a replicated block.
    shards: (i32, i32),
    first: Vec<Set>,
    /// The locations after a step of the healer, from the locations, the
    /// servers that are heard, and those whose racks are known.
    heal: fn(&Set, &Set, &Set) -> BTreeSet<Set>,
    apart: fn(&Set) -> bool,
}

fn rack(server: &str) -> &str {
    &server[..1]
}

fn racks(servers: &Set) -> usize {
    let racks: BTreeSet<_> = servers.iter().map(|s| rack(s)).collect();
    racks.len()
}

fn subsets(servers: &[&'static str]) -> Vec<Set> {
    let all = 0..1usize << servers.len();
    let subset = |bits: usize| {
        let has = |i: &usize| bits >> i & 1 == 1;
        (0..servers.len()).filter(has).map(|i| servers[i]).collect()
    };
    all.map(subset).collect()
}

fn with(servers: &Set, without: Option<&'static str>, new: &'static str) -> Set {
    let mut out = servers.clone();
    out.retain(|s| Some(*s) != without);
    out.insert(new);
    out
}

/// `Heal` of HealRacks.tla, with Guard and Apart.
fn heal_copies(loc: &Set, heard: &Set, _: &Set) -> BTreeSet<Set> {
    let good: Set = loc & heard;
    let gone: Set = loc - heard;
    let mut out = BTreeSet::new();
    for t in heard - loc {
        let held = with(&good, None, t);
        let gathered = !gone.is_empty() && racks(&good) == 1 && racks(&held) == 2;
        if good.is_empty() || (good.len() >= 3 && !gathered) {
            continue;
        }
        if gone.is_empty() || racks(&held) < 2 {
            out.insert(with(loc, None, t));
        } else {
            out.extend(gone.iter().map(|d| with(loc, Some(d), t)));
        }
    }
    out
}

fn outside(servers: &Set, of: &str) -> usize {
    servers.iter().filter(|s| rack(s) != of).count()
}

/// `Heal` of HealShards.tla, with the rule "some".
fn heal_shards(loc: &Set, heard: &Set, knows: &Set) -> BTreeSet<Set> {
    let good: Set = loc & heard;
    let mut out = BTreeSet::new();
    for t in heard - loc {
        for d in loc - heard {
            let same = knows.contains(d) && rack(d) == rack(t);
            if good.len() >= 2 && (outside(&good, rack(t)) >= 2 || same) {
                out.insert(with(loc, Some(d), t));
            }
        }
    }
    out
}

impl Model {
    /// What the healer does first, and what `change` makes of it.
    fn step(&self, loc: &[&'static str], heard: &Set, knows: &Set, most: &str) -> Option<Set> {
        let (data, parity) = self.shards;
        let file = FileMetadata {
            path: PATH.into(),
            blocks: vec![BlockInfo {
                block_id: "b".into(),
                locations: loc.iter().map(|s| s.to_string()).collect(),
                ec_data_shards: data,
                ec_parity_shards: parity,
                ..Default::default()
            }],
            ..Default::default()
        };
        let mut state = MasterState {
            named_copies: true,
            survive_rack_loss: true,
            ..Default::default()
        };
        for s in knows {
            state.last_racks.insert(s.to_string(), rack(s).into());
        }
        for s in heard {
            let status = ChunkServerStatus {
                rack_id: rack(s).into(),
                available_space: 1 + u64::from(*s == most),
                ..Default::default()
            };
            state.chunk_servers.insert(s.to_string(), status);
        }
        state.files.insert(PATH.into(), file.clone());
        heal_under_replicated_blocks(&mut state);

        let copies: Vec<_> = state.copy_tracker.copies.into_values().collect();
        assert!(copies.len() <= 1, "only one copy has the next name");
        let copy = copies.into_iter().next()?;
        let store = MemKv::default();
        let mut batch = WriteBatch::default();
        batch.put(key(PATH, kind::FILE, b""), file.encode_to_vec());
        store.apply(batch);
        let copied = Change::Copied {
            block_id: copy.block_id,
            version: copy.version,
            location: copy.target,
            replaces: copy.replaces,
        };
        let (batch, changed) = change(&store.now(), PATH, copied, 0).unwrap();
        assert_ne!(changed, Changed::No);
        store.apply(batch);
        let file = Reader(&store.now()).file(PATH).unwrap().unwrap();
        let listed = &file.blocks[0].locations;
        let name = |l: &String| *self.servers.iter().find(|s| *s == l).unwrap();
        Some(listed.iter().map(name).collect())
    }

    /// All that the healer may do in a state.
    fn steps(&self, loc: &Set, heard: &Set, knows: &Set) -> BTreeSet<Set> {
        let mut list: Vec<_> = loc.iter().copied().collect();
        let mut out = BTreeSet::new();
        for _ in 0..2 {
            for most in self.servers {
                out.extend(self.step(&list, heard, knows, most));
            }
            list.reverse();
        }
        out
    }

    /// Explores the states; gives the number of the sets of locations.
    fn explore(&self) -> usize {
        let mut seen: BTreeSet<Set> = self.first.iter().cloned().collect();
        let mut queue = self.first.clone();
        while let Some(loc) = queue.pop() {
            for knows in subsets(self.servers) {
                let known: Vec<_> = knows.iter().copied().collect();
                for heard in subsets(&known) {
                    let allowed = (self.heal)(&loc, &heard, &knows);
                    let steps = self.steps(&loc, &heard, &knows);
                    let at = format!("{loc:?}, hearing {heard:?} of {knows:?}");
                    assert_eq!(steps.is_empty(), allowed.is_empty(), "{at}: {allowed:?}");
                    for next in steps {
                        assert!(allowed.contains(&next), "{at}: to {next:?}");
                        assert!((self.apart)(&next), "{at}: to {next:?}");
                        if seen.insert(next.clone()) {
                            queue.push(next);
                        }
                    }
                }
            }
        }
        seen.len()
    }
}

#[test]
fn copies_stay_in_two_racks() {
    let servers = &["a1", "a2", "a3", "b1", "b2"];
    let mut first = subsets(servers);
    first.retain(|s| (2..=3).contains(&s.len()) && racks(s) == 2);
    let model = Model {
        servers,
        shards: (0, 0),
        first,
        heal: heal_copies,
        apart: |loc| racks(loc) == 2,
    };
    // Any set of servers heard, and none or one of the five lost.
    assert_eq!(model.explore() * (1 << 5) * (1 + 5), 4_032);
}

fn shards(servers: &'static [&'static str]) -> usize {
    let apart = |loc: &Set| outside(loc, "a") >= 2 && outside(loc, "b") >= 2;
    let mut first = subsets(servers);
    first.retain(|s| s.len() == 4 && apart(s));
    let model = Model {
        servers,
        shards: (2, 2),
        first,
        heal: heal_shards,
        apart,
    };
    // Each server heard, heard before, or neither.
    model.explore() * 3usize.pow(servers.len() as u32)
}

#[test]
fn shards_outlive_a_rack() {
    assert_eq!(shards(&["a1", "a2", "b1", "b2", "b3", "b4"]), 4_374);
}

#[test]
fn shards_outlive_a_rack_with_spares() {
    assert_eq!(shards(&["a1", "a2", "a3", "b1", "b2", "b3"]), 6_561);
}

/// A bad copy on a server that is heard is made anew in its place, also if the
/// block has enough others, when these are all in one rack.
#[test]
fn a_bad_copy_in_the_other_rack_is_made_anew() {
    let mut state = MasterState {
        named_copies: true,
        survive_rack_loss: true,
        ..Default::default()
    };
    let servers = ["a1", "a2", "a3", "b1"];
    for s in servers {
        let status = ChunkServerStatus {
            rack_id: rack(s).into(),
            ..Default::default()
        };
        state.chunk_servers.insert(s.into(), status);
    }
    let block = BlockInfo {
        block_id: "b".into(),
        locations: servers.map(String::from).to_vec(),
        ..Default::default()
    };
    let file = FileMetadata {
        blocks: vec![block],
        ..Default::default()
    };
    state.files.insert(PATH.into(), file);
    heal_under_replicated_blocks(&mut state);
    assert!(state.copy_tracker.copies.is_empty(), "all are good");

    let bad = HashSet::from(["b1".to_string()]);
    state.bad_block_locations.insert("b".into(), bad);
    heal_under_replicated_blocks(&mut state);
    let copies: Vec<_> = state.copy_tracker.copies.values().collect();
    assert_eq!(copies.len(), 1);
    assert_eq!((&*copies[0].target, &*copies[0].replaces), ("b1", "b1"));
}
