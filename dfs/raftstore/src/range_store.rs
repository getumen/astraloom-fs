//! The Raft state of many ranges in one database (docs/multi_raft.md).

use crate::raft::RaftStore;
use anyhow::Result;
use rocksdb::DB;
use std::sync::Arc;

/// Identifies a range, and so its Raft group, for as long as the cluster
/// lives. 0 is never used.
pub type RangeId = u64;

/// The range of a Master or Config Server process, which runs one group.
pub const ONLY_RANGE: RangeId = 1;

/// First byte of the keys of the Raft logs.
const RAFT_KEYS: u8 = 1;
/// First byte of the keys of the state machines (range_disk.rs).
pub(crate) const STATE_KEYS: u8 = 2;

/// One range's view of a database shared by all ranges of the node: every key
/// is prefixed with a byte for the Raft logs and the range's id. The id has a fixed length, so no key of
/// one range can be read as a key of another, and the ranges' keys do not
/// interleave.
#[derive(Clone)]
pub struct RangeStore {
    db: Arc<DB>,
    range: RangeId,
}

impl RangeStore {
    pub fn new(db: Arc<DB>, range: RangeId) -> Self {
        assert_ne!(range, 0, "0 is not a range id");
        Self { db, range }
    }

    /// Where the keys of the range begin and end.
    pub(crate) fn span(&self) -> (Vec<u8>, Vec<u8>) {
        let first = self.key(b"");
        let mut last = first.clone();
        // The id after this one; ids do not reach the highest number.
        for byte in last.iter_mut().rev() {
            *byte = byte.wrapping_add(1);
            if *byte != 0 {
                break;
            }
        }
        (first, last)
    }

    pub(crate) fn key(&self, key: &[u8]) -> Vec<u8> {
        [&[RAFT_KEYS], &self.range.to_be_bytes()[..], key].concat()
    }
}

/// The range and the Raft key of a database key, if it is one of a Raft log.
pub(crate) fn parse_key(key: &[u8]) -> Option<(RangeId, &[u8])> {
    let (range, name) = key.strip_prefix(&[RAFT_KEYS])?.split_first_chunk::<8>()?;
    Some((u64::from_be_bytes(*range), name))
}

impl RaftStore for RangeStore {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        RaftStore::get(&*self.db, &self.key(key))
    }

    fn write_batch(&self, pairs: Vec<(Vec<u8>, Vec<u8>)>, deletes: Vec<Vec<u8>>) -> Result<()> {
        RaftStore::write_batch(
            &*self.db,
            pairs.into_iter().map(|(k, v)| (self.key(&k), v)).collect(),
            deletes.iter().map(|k| self.key(k)).collect(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raft::{
        ClusterConfiguration, Command, RaftCore, RaftNode, RequestVoteArgs, StateMachine,
    };
    use std::collections::HashMap;
    use std::sync::Mutex;

    /// A state machine that is its last command.
    #[derive(Default)]
    struct Last(String);

    impl StateMachine for Last {
        type Command = String;

        fn apply(&mut self, command: &String) {
            self.0 = command.clone();
        }

        fn snapshot(&self) -> Result<Vec<u8>> {
            Ok(self.0.clone().into_bytes())
        }

        fn restore(data: &[u8]) -> Result<Self> {
            Ok(Last(String::from_utf8(data.to_vec())?))
        }
    }

    /// The core of a node restarted from its store, and the state machine it
    /// loaded.
    fn boot(store: &RangeStore, members: &[usize]) -> (RaftCore<String>, String) {
        let state = Arc::new(Mutex::new(Last::default()));
        let persisted = RaftNode::load_state(store, &state).unwrap();
        let initial = ClusterConfiguration::Simple {
            members: members
                .iter()
                .map(|id| (*id, format!("https://m{id}:1")))
                .collect::<HashMap<_, _>>(),
            version: 0,
        };
        let core = RaftCore::new(members[0], "m:1".into(), persisted, initial);
        let loaded = state.lock().unwrap().0.clone();
        (core, loaded)
    }

    /// Two groups of one database vote, append, compact and restart without
    /// seeing each other's term, vote, log or snapshot.
    #[test]
    fn ranges_of_one_database_are_separate_raft_groups() {
        let dir = tempfile::tempdir().unwrap();
        let open = || Arc::new(DB::open_default(dir.path()).unwrap());
        // Ids whose bytes end or start alike.
        let (a, b) = (1, 256);
        {
            let db = open();
            let store_a = RangeStore::new(db.clone(), a);
            let store_b = RangeStore::new(db, b);

            // Range a: the only voter leads and compacts its log.
            let (mut core, _) = boot(&store_a, &[1]);
            core.start_election(&store_a).unwrap();
            core.append_commands(vec![Command::NoOp; 4], &store_a);
            core.compact(2, b"a", &store_a).unwrap();

            // Range b is still new, then votes in term 7.
            let (mut core, _) = boot(&store_b, &[1, 2, 3]);
            assert_eq!((core.current_term, core.last_log_index()), (0, 0));
            let vote = RequestVoteArgs {
                term: 7,
                candidate_id: 3,
                last_log_index: 0,
                last_log_term: 0,
                transfer: false,
            };
            let reply = core.handle_request_vote(&vote, false, &store_b).unwrap();
            assert!(reply.vote_granted);
        }
        // After a restart each has its own state.
        let db = open();
        let (core, state) = boot(&RangeStore::new(db.clone(), a), &[1]);
        assert_eq!((core.current_term, core.voted_for), (1, Some(1)));
        assert_eq!(core.last_included_index, 2);
        assert!(core.last_log_index() >= 4);
        assert_eq!(state, "a");
        let (core, state) = boot(&RangeStore::new(db.clone(), b), &[1, 2, 3]);
        assert_eq!((core.current_term, core.voted_for), (7, Some(3)));
        assert_eq!((core.last_included_index, core.last_log_index()), (0, 0));
        assert_eq!(state, "");
        // Every key belongs to one of them.
        for item in db.iterator(rocksdb::IteratorMode::Start) {
            let (key, _) = item.unwrap();
            let id = u64::from_be_bytes(key[1..9].try_into().unwrap());
            assert!(key[0] == RAFT_KEYS && (id == a || id == b), "{key:?}");
        }
    }
}
