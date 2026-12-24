//! Checks the copies of a block whose file is renamed to another range against
//! formal/tla/MovingBlocks.tla (MovingBlocks.cfg).
//!
//! The metadata of both paths is changed only by the code, evaluated as the
//! leader of each range does: `Change::Copied` records a copy and says which
//! one is to be deleted; `prepare`, `place` and `finish` are the rename. The
//! ChunkServers' two rules (never a lower name, delete only by name) are
//! written here, as in change/conformance.rs.
//!
//! The test explores every reachable state, checks Held, and must reach as
//! many states as TLC.

use super::change::{Change, Changed};
use super::fork::Fork;
use super::*;
use std::collections::{BTreeMap, BTreeSet};

const SERVERS: [&str; 4] = ["s1", "s2", "s3", "s4"];
const BLOCK: &str = "b";
const PATHS: [&str; 2] = ["/m/file", "/z/file"];
const MAX_COPIES: usize = 3;
/// Distinct states TLC finds for MovingBlocks.cfg.
const TLC_STATES: usize = 13_034;

/// By server: the name of its copy.
type Names = BTreeMap<String, u64>;
/// The version of the locations, and the listed copies.
type Listed = Option<(u64, Names)>;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Pc {
    Serving,
    Locked,
    Created,
    Done,
}

/// A copy that was made: by the leader of the range of `by`, for a version of
/// the locations there.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct Copy {
    by: usize,
    target: String,
    replaces: String,
    version: u64,
}

#[derive(Clone)]
struct World {
    store: Fork,
    disk: Names,
    copies: BTreeSet<Copy>,
    /// DELETEs to run: server and name.
    deletes: BTreeSet<(String, Option<u64>)>,
    pc: Pc,
    n: usize,
    /// Renames begun, to tell them apart.
    renames: u64,
}

#[derive(PartialEq, Eq, Hash)]
struct State {
    listed: [Listed; 3],
    disk: Names,
    copies: BTreeSet<Copy>,
    deletes: BTreeSet<(String, Option<u64>)>,
    pc: Pc,
    n: usize,
}

fn listed(file: Option<&FileMetadata>) -> Listed {
    let block = &file?.blocks[0];
    let names = block.copy_names.iter().copied().chain(std::iter::repeat(0));
    Some((
        block.locations_version,
        block.locations.iter().cloned().zip(names).collect(),
    ))
}

impl World {
    fn new() -> Self {
        let mut store = Fork::default();
        store.put(&FileMetadata {
            path: PATHS[0].into(),
            blocks: vec![BlockInfo {
                block_id: BLOCK.into(),
                locations: vec!["s1".into(), "s2".into()],
                ..Default::default()
            }],
            ..Default::default()
        });
        World {
            store,
            disk: [("s1".into(), 0), ("s2".into(), 0)].into(),
            copies: BTreeSet::new(),
            deletes: BTreeSet::new(),
            pc: Pc::Serving,
            n: 0,
            renames: 0,
        }
    }

    fn id(&self) -> RequestId {
        RequestId {
            client: "mover".into(),
            stamp: self.renames,
        }
    }

    fn moving(&self) -> Option<rename::Moving> {
        rename::moving(&self.store.view(), PATHS[0], &self.id()).unwrap()
    }

    /// At the source, in the lock, and at the destination.
    fn state(&self) -> State {
        let at = |path| listed(self.store.file(path).as_ref());
        let handed = self.moving().map(|m| m.file);
        State {
            listed: [at(PATHS[0]), listed(handed.as_ref()), at(PATHS[1])],
            disk: self.disk.clone(),
            copies: self.copies.clone(),
            deletes: self.deletes.clone(),
            pc: self.pc,
            n: self.n,
        }
    }

    fn report(&self, copy: &Copy) -> World {
        let mut w = self.clone();
        w.copies.remove(copy);
        let copied = Change::Copied {
            block_id: BLOCK.into(),
            version: copy.version,
            location: copy.target.clone(),
            replaces: copy.replaces.clone(),
        };
        match w.store.change(PATHS[copy.by], copied, 0) {
            Changed::No => {}
            Changed::Replaced { server, name } => {
                w.deletes.insert((server, Some(name)));
            }
            Changed::Yes => panic!("{copy:?} replaced nothing"),
        }
        w
    }

    fn delete(&self, (server, name): &(String, Option<u64>)) -> World {
        let mut w = self.clone();
        w.deletes.remove(&(server.clone(), *name));
        if name.is_none() || w.disk.get(server) == name.as_ref() {
            w.disk.remove(server);
        }
        w
    }

    fn lock(&self) -> World {
        let mut w = self.clone();
        w.renames += 1;
        let view = w.store.view();
        let (batch, locked) = rename::prepare(&view, PATHS[0], PATHS[1], &w.id()).unwrap();
        assert!(matches!(locked, rename::Prepared::Locked(_)), "{locked:?}");
        w.store.write(batch);
        w.pc = Pc::Locked;
        w
    }

    fn create(&self) -> World {
        let mut w = self.clone();
        let moving = w.moving().unwrap();
        let view = w.store.view();
        let place = rename::place(&view, PATHS[0], &w.id(), &moving, None, 1);
        let (batch, placed) = place.unwrap();
        assert!(
            matches!(placed, rename::Placed::Decided(Ok(_))),
            "{placed:?}"
        );
        w.store.write(batch);
        w.pc = Pc::Created;
        w
    }

    /// Ends the rename as was decided.
    fn finish(&self, decided: Answer, pc: Pc) -> World {
        let mut w = self.clone();
        let (batch, _) = rename::finish(&w.store.view(), PATHS[0], &w.id(), &decided).unwrap();
        w.store.write(batch);
        w.pc = pc;
        w
    }

    fn successors(&self) -> Vec<(String, World)> {
        let mut out = Vec::new();
        let state = self.state();
        for by in 0..2 {
            // `Reader::file` of the source goes on until it is dropped.
            let Some((version, names)) = &state.listed[2 * by] else {
                continue;
            };
            let name = version + 1;
            for target in SERVERS.map(String::from) {
                let newer = self.disk.get(&target).is_some_and(|held| *held > name);
                if self.n == MAX_COPIES || names.contains_key(&target) || newer {
                    continue;
                }
                for replaces in names.keys() {
                    let mut w = self.clone();
                    w.n += 1;
                    w.disk.insert(target.clone(), name);
                    let copy = Copy {
                        by,
                        target: target.clone(),
                        replaces: replaces.clone(),
                        version: *version,
                    };
                    let label = format!("{copy:?}");
                    w.copies.insert(copy);
                    out.push((label, w));
                }
            }
        }
        for copy in &self.copies {
            out.push((format!("Report {copy:?}"), self.report(copy)));
        }
        for delete in &self.deletes {
            out.push((format!("Delete {delete:?}"), self.delete(delete)));
        }
        match self.pc {
            Pc::Serving => out.push(("Lock".into(), self.lock())),
            Pc::Locked => {
                let refused = Err(rename::DESTINATION_EXISTS.to_string());
                out.push(("Abort".into(), self.finish(refused, Pc::Serving)));
                out.push(("Create".into(), self.create()));
            }
            Pc::Created => {
                let view = self.store.view();
                let decided = rename::decided(&view, PATHS[1], &self.id()).unwrap();
                out.push(("Drop".into(), self.finish(decided.unwrap(), Pc::Done)));
            }
            Pc::Done => {}
        }
        out
    }

    fn check(&self, trace: &[String]) {
        let [src, handed, dst] = self.state().listed;
        let served = match self.pc {
            Pc::Serving => vec![src],
            Pc::Locked => vec![src, handed],
            Pc::Created | Pc::Done => vec![dst],
        };
        for (_, names) in served.into_iter().flatten() {
            for server in names.keys() {
                let held = self.disk.get(server);
                let doomed = |d: &&(String, Option<u64>)| {
                    d.0 == *server && (d.1.is_none() || d.1.as_ref() == held)
                };
                assert!(
                    held.is_some() && !self.deletes.iter().any(|d| doomed(&d)),
                    "Held: {server} of {names:?}, {:?} on disk, {:?} on their way, after {trace:?}",
                    self.disk,
                    self.deletes
                );
            }
        }
    }
}

#[test]
fn block_copies_of_a_renamed_file_conform_to_the_model() {
    let first = World::new();
    let mut seen = HashSet::from([first.state()]);
    let mut queue = vec![(first, Vec::<String>::new())];
    while let Some((world, trace)) = queue.pop() {
        world.check(&trace);
        for (label, next) in world.successors() {
            if seen.insert(next.state()) {
                let mut trace = trace.clone();
                trace.push(label);
                queue.push((next, trace));
            }
        }
    }
    assert_eq!(seen.len(), TLC_STATES);
}
