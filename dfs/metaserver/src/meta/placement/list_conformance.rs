//! Checks how readers find the Masters against formal/tla/MasterList.tla
//! (MasterList.cfg): three Masters, of which two begin the cluster, and one
//! reader that was started with the addresses of these two.
//!
//! The code is `alive`, `forget` and `nodes`, which write and read the list in
//! the metadata, `Known`, a Master's copy of it, and `Masters`, what a reader
//! has. That Masters are cut off, stop, move, lose their disk and come back is
//! the test's own.
//!
//! The test explores every reachable state, checks OneList, Remembers and
//! NeverBack, and must reach as many as TLC. For Learns, it lets the Masters
//! write themselves in and the reader ask all its targets from each state until
//! nothing changes: a reader that can find the cluster then knows every Master
//! that is not cut off.

use super::*;
use dfs_common::masters::Masters;
use raftstore::kv::MemKv;
use std::collections::BTreeMap;

const MAX_FAULTS: usize = 2;
/// Distinct states TLC finds for MasterList.cfg.
const TLC_STATES: usize = 54_239;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Is {
    New,
    Up,
    /// From the other Masters; readers reach it.
    Cut,
    Down,
    /// It has ended, as its id had another disk.
    Refused,
}

/// Number and list, as the model has them.
type Copy = (u64, MasterList);

#[derive(Clone)]
struct World {
    is: [Is; 3],
    /// Master `i + 1` is at the address `at[i]`, a digit.
    at: [u64; 3],
    disk: [u64; 3],
    metadata: Option<Nodes>,
    copy: [Option<ListView<MasterList>>; 3],
    held: Option<ListView<MasterList>>,
    faults: usize,
    /// A Master takes part whose id had another disk.
    forgot: bool,
}

type StateKey = (
    [Is; 3],
    [u64; 3],
    [u64; 3],
    Copy,
    [u64; 3],
    [Copy; 3],
    Copy,
    usize,
    bool,
);

fn shape(view: &Option<ListView<MasterList>>) -> Copy {
    view.as_ref()
        .map_or((0, vec![]), |v| (v.number, v.list.clone()))
}

impl World {
    fn new() -> Self {
        World {
            is: [Is::Up, Is::Up, Is::New],
            at: [1, 2, 3],
            disk: [1; 3],
            metadata: None,
            copy: [None, None, None],
            held: None,
            faults: 0,
            forgot: false,
        }
    }

    fn list(&self) -> Option<ListView<MasterList>> {
        self.metadata.as_ref().map(|m| m.list())
    }

    fn key(&self) -> StateKey {
        let nodes = self.metadata.iter().flat_map(|m| &m.nodes);
        let mut records = [0; 3];
        nodes.for_each(|n| records[n.id - 1] = n.disk);
        (
            self.is,
            self.at,
            self.disk,
            shape(&self.list()),
            records,
            self.copy.each_ref().map(shape),
            shape(&self.held),
            self.faults,
            self.forgot,
        )
    }

    /// Does a write to the metadata as they are.
    fn write(
        &mut self,
        write: impl FnOnce(&<MemKv as Kv>::View) -> Result<(WriteBatch, bool)>,
    ) -> bool {
        let store = MemKv::default();
        if let Some(metadata) = &self.metadata {
            let mut batch = WriteBatch::default();
            put_record(&mut batch, head_key(), &metadata.head).unwrap();
            for node in &metadata.nodes {
                put_record(&mut batch, node_key(node.id), node).unwrap();
            }
            store.apply(batch);
        }
        let (batch, taken) = write(&store.now()).unwrap();
        store.apply(batch);
        self.metadata = nodes(&store.now()).unwrap();
        taken
    }

    fn alive(&mut self, i: usize) {
        let myself = Node {
            id: i + 1,
            url: String::new(),
            address: self.at[i].to_string(),
            listed: true,
            rack: String::new(),
            disk: self.disk[i],
            at_ms: 0,
            draining: false,
            replicas: 0,
            leads: 0,
        };
        if !self.write(|view| alive(view, myself, 100)) {
            self.is[i] = Is::Refused;
            return;
        }
        self.forgot |= self.disk[i] != 1;
        let own = self.copy[i].as_ref().map(|c| c.cluster);
        let known = Known::new(own, |_| Ok(()));
        known.read(self.list().unwrap()).unwrap();
        self.copy[i] = known.copy();
    }

    fn masters(&self) -> Masters {
        let masters = Masters::new(vec!["1".into(), "2".into()]);
        if let Some(held) = &self.held {
            masters.hear("before", held.clone());
        }
        masters
    }

    /// The reader asks whoever answers at `address`.
    fn hear(&mut self, address: &str) {
        for i in 0..3 {
            let answers = matches!(self.is[i], Is::Up | Is::Cut);
            let Some(copy) = &self.copy[i] else { continue };
            if answers && self.at[i].to_string() == address {
                let masters = self.masters();
                masters.hear(address, copy.clone());
                // What it has now is what it had or what it heard.
                let was = self.held.take();
                let same = |v: &ListView<MasterList>| {
                    Some(v.cluster) == masters.cluster()
                        && masters.listed()
                            == dfs_common::masters::targets(
                                &v.list.iter().map(|m| m.1.clone()).collect::<Vec<_>>(),
                                &[],
                            )
                };
                let now = dfs_common::masters::adopt(was, copy.clone());
                assert!(same(&now));
                self.held = Some(now);
                return;
            }
        }
    }

    fn free(&self, address: u64, but: usize) -> bool {
        let there = |j: &usize| matches!(self.is[*j], Is::Up | Is::Cut) && self.at[*j] == address;
        !(0..3).filter(|j| *j != but).any(|j| there(&j))
    }

    fn steps(&self) -> Vec<World> {
        let mut out = Vec::new();
        let mut step = |change: &dyn Fn(&mut World)| {
            let mut next = self.clone();
            change(&mut next);
            out.push(next);
        };
        let is = |i: usize, any: &[Is]| any.contains(&self.is[i]);
        for i in 0..3 {
            if is(i, &[Is::Up]) {
                step(&|w| w.alive(i));
                // It is not silent.
                let mut w = self.clone();
                w.write(|view| forget(view, i + 1, 50, 120));
                assert_eq!(w.key(), self.key());
            }
            if is(i, &[Is::Cut, Is::Down, Is::Refused]) && self.is.contains(&Is::Up) {
                step(&|w| {
                    w.write(|view| forget(view, i + 1, 50, 200));
                });
            }
            if is(i, &[Is::New, Is::Cut, Is::Down]) && self.free(self.at[i], i) {
                step(&|w| w.is[i] = Is::Up);
            }
            if self.faults == MAX_FAULTS {
                continue;
            }
            let mut fault = |change: &dyn Fn(&mut World)| {
                step(&|w| {
                    w.faults += 1;
                    change(w);
                })
            };
            if is(i, &[Is::Up]) {
                fault(&|w| w.is[i] = Is::Cut);
            }
            if is(i, &[Is::Up, Is::Cut]) {
                fault(&|w| {
                    w.is[i] = Is::Down;
                    w.copy[i] = None;
                });
            }
            if is(i, &[Is::Down]) {
                for address in 1..=3 {
                    if address != self.at[i] && self.free(address, 3) {
                        fault(&|w| w.at[i] = address);
                    }
                }
                let took_part = self.metadata.iter().flat_map(|m| &m.nodes);
                if self.disk[i] == 1 && took_part.clone().any(|n| n.id == i + 1) {
                    fault(&|w| w.disk[i] = 2);
                }
            }
        }
        for address in self.masters().targets() {
            step(&|w| w.hear(&address));
        }
        out
    }

    fn check(&self) {
        assert!(!self.forgot, "Remembers");
        let now = self.list();
        let all = self.copy.iter().chain([&self.held, &now]).flatten();
        let mut by_number = BTreeMap::new();
        for view in all {
            let same = by_number.entry(view.number).or_insert(view);
            assert_eq!(*same, view, "OneList");
        }
    }

    /// Learns, from here on without faults.
    fn learns(&self) {
        let mut w = self.clone();
        loop {
            let before = w.key();
            for i in 0..3 {
                if w.is[i] == Is::Up {
                    w.alive(i);
                }
            }
            for address in w.masters().targets() {
                w.hear(&address);
            }
            if w.key() == before {
                break;
            }
        }
        let held = shape(&w.held).1;
        let up: Vec<_> = (0..3).filter(|i| w.is[*i] == Is::Up).collect();
        let here = |i: &usize| w.at[*i] <= 2 || held.iter().any(|m| m.1 == w.at[*i].to_string());
        if up.iter().any(here) {
            for i in up {
                let entry = (i as u64 + 1, w.at[i].to_string());
                assert!(held.contains(&entry), "Learns: {:?}", w.key());
            }
        }
    }
}

#[test]
fn readers_find_the_masters() {
    let first = World::new();
    let mut seen = HashSet::from([first.key()]);
    let mut queue = vec![first];
    while let Some(world) = queue.pop() {
        world.check();
        world.learns();
        for next in world.steps() {
            assert!(shape(&next.held).0 >= shape(&world.held).0, "NeverBack");
            if seen.insert(next.key()) {
                queue.push(next);
            }
        }
    }
    assert_eq!(seen.len(), TLC_STATES);
}
