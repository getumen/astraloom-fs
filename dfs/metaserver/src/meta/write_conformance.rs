//! Checks what the Master records of a replicated write against
//! formal/tla/BlockWrite.tla (BlockWrite.cfg).
//!
//! The pipeline's outcomes are the model's: each allocated server stores and
//! acknowledges its copy, stores it but the acknowledgement is lost, or does
//! not store it. Completing the write is the code: the CompleteFile
//! handler's `check_min_replicas`, then `Op::Complete`. The ChunkServer's skipping of a failed server is not
//! run here; `a_write_skips_a_server_that_is_down` tests it.
//!
//! The test explores every reachable state, checks LocationsHeld and
//! Durable, and compares the number of states with TLC's.

use super::checks::check_min_replicas;
use super::fork::{complete, reports, Fork};
use std::collections::{BTreeSet, HashSet};

const SERVERS: [&str; 3] = ["s1", "s2", "s3"];
const MIN: usize = 2;
const NEEDED: usize = 2;
/// Distinct states TLC finds for BlockWrite.cfg.
const TLC_STATES: usize = 67;

#[derive(Clone, Default, PartialEq, Eq, Hash, Debug)]
struct World {
    tried: usize,
    disk: BTreeSet<&'static str>,
    acked: BTreeSet<&'static str>,
    loc: BTreeSet<String>,
    published: Option<bool>,
}

impl World {
    fn next(&self) -> Vec<World> {
        if self.published.is_some() {
            return vec![];
        }
        let Some(&server) = SERVERS.get(self.tried) else {
            return vec![self.complete()];
        };
        [(true, true), (true, false), (false, false)]
            .into_iter()
            .map(|(stored, acked)| {
                let mut w = self.clone();
                w.tried += 1;
                if stored {
                    w.disk.insert(server);
                }
                if acked {
                    w.acked.insert(server);
                }
                w
            })
            .collect()
    }

    fn complete(&self) -> World {
        let mut store = Fork::default();
        store.stage("/f", "w", &SERVERS, 1);
        let acked: Vec<&str> = self.acked.iter().copied().collect();
        if check_min_replicas(&reports("w", &acked), MIN).is_ok() {
            store.request("/f", complete("w", &acked), 2).unwrap();
        }
        let mut w = self.clone();
        let file = store.file("/f");
        w.published = Some(file.is_some());
        if let Some(file) = file {
            w.loc = file.blocks[0].locations.iter().cloned().collect();
        }
        w
    }
}

#[test]
fn the_masters_locations_conform_to_the_block_write_model() {
    let mut seen = HashSet::from([World::default()]);
    let mut queue = vec![World::default()];
    while let Some(world) = queue.pop() {
        assert!(
            world.loc.iter().all(|l| world.disk.contains(l.as_str())),
            "LocationsHeld: {world:?}"
        );
        if let Some(published) = world.published {
            assert!(
                !published || world.disk.len() >= NEEDED,
                "Durable: {world:?}"
            );
            // As in the model: published exactly when enough servers
            // acknowledged, with those servers listed.
            assert_eq!(published, world.acked.len() >= MIN, "{world:?}");
            let listed: BTreeSet<&str> = world.loc.iter().map(String::as_str).collect();
            assert!(!published || listed == world.acked, "{world:?}");
        }
        for next in world.next() {
            if seen.insert(next.clone()) {
                queue.push(next);
            }
        }
    }
    assert_eq!(seen.len(), TLC_STATES);
}
