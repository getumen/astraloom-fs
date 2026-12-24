//! How ChunkServers and clients find the Masters (docs/finding_masters.md).
//!
//! The Masters keep a list of themselves in the metadata, with a number that
//! rises with every change of it. The decisions are `write`, `adopt` and
//! `targets`; formal/lean/MasterList.lean has the same functions and proves what
//! they are for, and a table compares the two.

use std::sync::Mutex;

/// What the metadata has about a Master, as far as the list goes. It stays when
/// the Master is forgotten; only `listed` changes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    /// The number of its disk.
    pub disk: u64,
    /// Where readers reach it.
    pub address: String,
    pub listed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Write {
    /// The Master writes itself in, from the disk and the address it has.
    Alive { disk: u64, address: String },
    /// An operator has the cluster forget it. `silent`: it has not written
    /// itself in for as long as it takes to count as dead.
    Forget { silent: bool },
}

/// What a write about one Master makes of its record and of the number of the
/// list; nothing if it is refused.
pub fn write(known: Option<&Record>, number: u64, write: Write) -> Option<(Record, u64)> {
    let new = match (write, known) {
        (Write::Alive { disk, .. }, Some(known)) if known.disk != disk => return None,
        (Write::Alive { disk, address }, _) => Record {
            disk,
            address,
            listed: true,
        },
        (Write::Forget { silent: true }, Some(known)) => Record {
            listed: false,
            ..known.clone()
        },
        (Write::Forget { .. }, _) => return None,
    };
    let shown = |r: &Record| r.listed.then(|| r.address.clone());
    let same = shown(&new) == known.and_then(shown);
    Some((new, if same { number } else { number + 1 }))
}

/// A list as a Master sends it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct View<L> {
    /// The number of the cluster; never 0.
    pub cluster: u64,
    pub number: u64,
    pub list: L,
}

/// What a reader has after it hears `heard`: the first list that it hears, and
/// then only newer ones of the same cluster.
pub fn adopt<L>(held: Option<View<L>>, heard: View<L>) -> View<L> {
    match held {
        Some(held) if heard.cluster != held.cluster || heard.number <= held.number => held,
        _ => heard,
    }
}

/// The addresses to ask: those of the list, then the seeds, each once.
pub fn targets(held: &[String], seeds: &[String]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for address in held.iter().chain(seeds) {
        if !out.contains(address) {
            out.push(address.clone());
        }
    }
    out
}

/// The id and the address of each Master.
pub type MasterList = Vec<(u64, String)>;

/// The Masters as a reader knows them.
#[derive(Debug)]
pub struct Masters {
    /// The addresses that it was started with.
    seeds: Vec<String>,
    state: Mutex<State>,
}

#[derive(Debug, Default)]
struct State {
    held: Option<View<MasterList>>,
    /// The Master that answered last.
    last: Option<String>,
    turn: usize,
}

impl Masters {
    pub fn new(seeds: Vec<String>) -> Self {
        let mut seeds = seeds;
        seeds.retain(|s| !s.is_empty());
        Masters {
            seeds,
            state: Default::default(),
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().expect("Mutex poisoned")
    }

    /// Takes the list if it is newer.
    pub fn hear(&self, from: &str, heard: View<MasterList>) {
        let mut state = self.state();
        if let Some(held) = &state.held {
            if held.cluster != heard.cluster {
                tracing::error!(
                    "The Master at {from} is of cluster {:016x}, not of {:016x}. To move to another cluster, restart.",
                    heard.cluster,
                    held.cluster
                );
            }
        }
        let before = state.held.as_ref().map(|h| h.number);
        let now = adopt(state.held.take(), heard);
        if before != Some(now.number) {
            tracing::info!("The Masters are {:?} (list {})", now.list, now.number);
        }
        state.held = Some(now);
    }

    /// The cluster of the list, once there is one.
    pub fn cluster(&self) -> Option<u64> {
        self.state().held.as_ref().map(|h| h.cluster)
    }

    /// The addresses in the list, each once.
    pub fn listed(&self) -> Vec<String> {
        targets(&addresses(&self.state()), &[])
    }

    /// The addresses to ask, first those of the list.
    pub fn targets(&self) -> Vec<String> {
        targets(&addresses(&self.state()), &self.seeds)
    }

    /// The same, but first the Master that answered last.
    pub fn in_order(&self) -> Vec<String> {
        let last = self.state().last.clone();
        let mut all = self.targets();
        if let Some(at) = all.iter().position(|a| Some(a) == last.as_ref()) {
            all[..=at].rotate_right(1);
        }
        all
    }

    /// That this Master answered a request.
    pub fn answered(&self, address: &str) {
        let mut state = self.state();
        if state.last.as_deref() != Some(address) {
            state.last = Some(address.to_string());
        }
    }

    /// The next of the targets in turn, so that a reader does not stay with one
    /// that is cut off from the others.
    pub fn next_in_turn(&self) -> Option<String> {
        let all = self.targets();
        let mut state = self.state();
        state.turn = state.turn.wrapping_add(1);
        let at = (state.turn - 1).checked_rem(all.len())?;
        all.into_iter().nth(at)
    }
}

fn addresses(state: &State) -> Vec<String> {
    let list = state.held.iter().flat_map(|h| &h.list);
    list.map(|(_, address)| address.clone()).collect()
}

/// What the ChunkServers fence the writes of a cluster by (a shard id).
pub fn fence_id(cluster: u64) -> String {
    format!("{cluster:016x}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};
    use std::fmt::Write as _;

    /// SHA-256 of the table that formal/lean/MasterList.lean writes.
    const TABLE: &str = "4ed06d4fde5db332264068e0f52450f1555b2b0262855f30aa14d88fa6c6532c";

    fn lists(names: &[&str], longest: usize) -> Vec<Vec<String>> {
        let mut out = vec![vec![]];
        let mut last = out.clone();
        for _ in 0..longest {
            let more = |l: &Vec<String>| {
                let with = |n: &&str| [l.clone(), vec![n.to_string()]].concat();
                names.iter().map(with).collect::<Vec<_>>()
            };
            last = last.iter().flat_map(more).collect();
            out.extend(last.clone());
        }
        out
    }

    fn table() -> String {
        let mut out = String::new();
        let text = |r: &Record| format!("{} {} {}", r.disk, r.address, u8::from(r.listed));
        let mut records = vec![None];
        for disk in [1, 2] {
            for address in ["a", "b"] {
                for listed in [false, true] {
                    let address = address.to_string();
                    records.push(Some(Record {
                        disk,
                        address,
                        listed,
                    }));
                }
            }
        }
        for number in [0, 7] {
            for known in &records {
                let was = known.as_ref().map_or("none".to_string(), text);
                let mut line = |name: String, made: Option<(Record, u64)>| {
                    let made =
                        made.map_or("refused".to_string(), |(r, n)| format!("{n} {}", text(&r)));
                    writeln!(out, "write {number} {was}: {name}: {made}").unwrap();
                };
                for disk in [1, 2] {
                    for address in ["a", "b"] {
                        let alive = Write::Alive {
                            disk,
                            address: address.into(),
                        };
                        let made = write(known.as_ref(), number, alive);
                        line(format!("alive {disk} {address}"), made);
                    }
                }
                for silent in [false, true] {
                    let made = write(known.as_ref(), number, Write::Forget { silent });
                    line(format!("forget {}", u8::from(silent)), made);
                }
            }
        }
        let view = |cluster, number, list| View {
            cluster,
            number,
            list,
        };
        for held in 0..=9 {
            for heard in 0..9 {
                let was = (held > 0).then(|| view((held - 1) / 3, (held - 1) % 3, "held"));
                let now = adopt(was, view(heard / 3, heard % 3, "heard"));
                let (c, n, l) = (now.cluster, now.number, now.list);
                writeln!(out, "adopt {held} {heard}: {c} {n} {l}").unwrap();
            }
        }
        for held in lists(&["a", "b", "c"], 3) {
            for seeds in lists(&["a", "b", "d"], 2) {
                let asked = targets(&held, &seeds).join(",");
                let (held, seeds) = (held.join(","), seeds.join(","));
                writeln!(out, "targets [{held}] [{seeds}]: {asked}").unwrap();
            }
        }
        out
    }

    /// The table of MasterList.lean: formal/lean/check.sh gives its path. The
    /// digest is there for runs without Lean.
    #[test]
    fn the_list_conforms_to_the_one_proved_in_lean() {
        let table = table();
        if let Ok(path) = std::env::var("MASTERS_TABLE") {
            let lean = std::fs::read_to_string(path).unwrap();
            for (n, (rust, lean)) in table.lines().zip(lean.lines()).enumerate() {
                assert_eq!(rust, lean, "line {}", n + 1);
            }
            assert_eq!(table.len(), lean.len());
        }
        let digest = Sha256::digest(table.as_bytes());
        let digest: String = digest.iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(digest, TABLE, "{} lines", table.lines().count());
    }

    fn view(number: u64, addresses: &[&str]) -> View<MasterList> {
        let list = (1..).zip(addresses.iter().map(|a| a.to_string()));
        View {
            cluster: 5,
            number,
            list: list.collect(),
        }
    }

    #[test]
    fn a_reader_asks_everybody_and_first_who_answered_last() {
        let masters = Masters::new(vec!["seed".into(), "m1".into(), String::new()]);
        assert_eq!(masters.targets(), ["seed", "m1"]);
        assert_eq!((masters.cluster(), masters.listed()), (None, vec![]));

        masters.hear("seed", view(2, &["m1", "m2", "m1"]));
        assert_eq!(masters.listed(), ["m1", "m2"]);
        assert_eq!(masters.targets(), ["m1", "m2", "seed"]);
        masters.answered("seed");
        assert_eq!(masters.in_order(), ["seed", "m1", "m2"]);
        masters.answered("elsewhere");
        assert_eq!(masters.in_order(), ["m1", "m2", "seed"]);
        let turns: Vec<_> = (0..4).filter_map(|_| masters.next_in_turn()).collect();
        assert_eq!(turns, ["m1", "m2", "seed", "m1"]);

        masters.hear("m1", view(1, &["m9"]));
        let mut other = view(9, &["m9"]);
        other.cluster = 6;
        masters.hear("m1", other);
        assert_eq!((masters.cluster(), masters.listed().len()), (Some(5), 2));
        assert_eq!(Masters::new(vec![]).next_in_turn(), None);
    }

    #[test]
    fn a_cluster_names_a_fence() {
        assert!(crate::ids::is_shard_id(&fence_id(1)));
        assert_ne!(fence_id(1), fence_id(16));
    }
}
