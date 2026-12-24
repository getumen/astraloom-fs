//! Runs formal/tla/PreVote.tla on `RaftCore`: three nodes, of which 1 leads in
//! term 2 and 2 hears from it, while 3 is away and comes back at any time.
//! Every state that the model's steps reach is visited, the model's invariants
//! are checked, and there have to be as many states as TLC finds.
//!
//! Whether a node heard from its leader recently is `MultiRaft`'s to say, by
//! its clock: here a contact counts, for the term it was in, until the model
//! ends it. `multi/simulation.rs` runs that part.

use super::conformance::MemStore;
use super::*;
use std::collections::{BTreeSet, VecDeque};
use std::rc::Rc;

type Core = RaftCore<usize>;

const NODES: [usize; 3] = [1, 2, 3];
const LEADER: usize = 1;
const AWAY: usize = 3;
const MAX_TERM: u64 = 3;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum Kind {
    PreVote,
    PreVoteReply,
    RequestVote,
    VoteReply,
    Append,
    AppendReply,
}

/// The model's message.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct Msg {
    kind: Kind,
    src: usize,
    dst: usize,
    term: u64,
    ok: bool,
}

#[derive(Clone)]
struct Node {
    core: Core,
    store: MemStore,
    /// The term of the last contact with a leader, while it is recent.
    contact: Option<u64>,
}

/// A node as the model sees it: term, vote, role, votes, preVotes, heard.
type NodeKey = (u64, Option<usize>, u8, Vec<usize>, Vec<usize>, bool);
type Key = (Vec<NodeKey>, BTreeSet<Msg>, bool, BTreeSet<(u64, usize)>);

impl Node {
    fn heard(&self) -> bool {
        self.contact == Some(self.core.current_term)
    }

    fn recent(&self) -> bool {
        self.core.role == Role::Leader || self.heard()
    }

    fn key(&self) -> NodeKey {
        let sorted = |set: &HashSet<usize>| {
            let mut ids: Vec<usize> = set.iter().copied().collect();
            ids.sort();
            ids
        };
        let c = &self.core;
        let votes = match c.role {
            Role::Candidate => sorted(&c.voters),
            _ => vec![],
        };
        let role = c.role as u8;
        let asked = sorted(&c.pre_voters);
        (
            c.current_term,
            c.voted_for,
            role,
            votes,
            asked,
            self.heard(),
        )
    }
}

fn boot(id: usize, store: MemStore) -> Node {
    let members = NODES.iter().map(|n| (*n, n.to_string())).collect();
    let first = ClusterConfiguration::Simple {
        members,
        version: 0,
    };
    let persisted = load_raft_state(&store).unwrap();
    Node {
        core: RaftCore::new(id, id.to_string(), persisted, first),
        store,
        contact: None,
    }
}

#[derive(Clone)]
struct World {
    nodes: Vec<Rc<Node>>,
    messages: BTreeSet<Msg>,
    failed: bool,
    elected: BTreeSet<(u64, usize)>,
}

impl World {
    /// The leader leads, and the node that is away is in term `away`.
    fn new(away: u64) -> Self {
        let node = |id: usize| {
            let store = MemStore::default();
            if id == AWAY {
                save_term_and_vote(&store, away, None);
            } else {
                save_term_and_vote(&store, 2, Some(LEADER));
            }
            let mut node = boot(id, store);
            if id == LEADER {
                // Its log is the others', so that no log holds anybody back.
                node.core.role = Role::Leader;
                node.core.next_index = vec![1; 2];
                node.core.match_index = vec![0; 2];
            } else if id != AWAY {
                node.contact = Some(2);
            }
            Rc::new(node)
        };
        World {
            nodes: NODES.map(node).to_vec(),
            messages: BTreeSet::new(),
            failed: false,
            elected: BTreeSet::from([(2, LEADER)]),
        }
    }

    fn key(&self) -> Key {
        let nodes = self.nodes.iter().map(|n| n.key()).collect();
        let messages = self.messages.clone();
        (nodes, messages, self.failed, self.elected.clone())
    }

    fn node(&mut self, id: usize) -> &mut Node {
        Rc::make_mut(&mut self.nodes[id - 1])
    }

    fn send_all(&mut self, kind: Kind, src: usize, term: u64) {
        for dst in NODES.into_iter().filter(|n| *n != src) {
            self.messages.insert(Msg {
                kind,
                src,
                dst,
                term,
                ok: true,
            });
        }
    }

    fn ask(&mut self, kind: Kind, src: usize, args: Option<RequestVoteArgs>) {
        let Some(args) = args else {
            return;
        };
        assert_eq!((args.candidate_id, args.transfer), (src, false));
        assert_eq!((args.last_log_index, args.last_log_term), (0, 0));
        self.send_all(kind, src, args.term);
    }

    fn receive(&mut self, m: Msg) {
        let vote_args = RequestVoteArgs {
            term: m.term,
            candidate_id: m.src,
            last_log_index: 0,
            last_log_term: 0,
            transfer: false,
        };
        let vote_reply = RequestVoteReply {
            term: m.term,
            vote_granted: m.ok,
            peer_id: m.src,
        };
        let node = self.node(m.dst);
        let recent = node.recent();
        let Node {
            core,
            store,
            contact,
        } = node;
        let reply = match m.kind {
            Kind::PreVote => {
                let r = core.handle_pre_vote(&vote_args, recent);
                Some((Kind::PreVoteReply, r.term, r.vote_granted))
            }
            Kind::PreVoteReply => {
                let vote = core.handle_pre_vote_reply(&vote_reply, store).unwrap();
                self.ask(Kind::RequestVote, m.dst, vote);
                None
            }
            Kind::RequestVote => {
                let r = core.handle_request_vote(&vote_args, recent, store).unwrap();
                Some((Kind::VoteReply, r.term, r.vote_granted))
            }
            Kind::VoteReply => {
                core.handle_vote_reply(&vote_reply, store);
                if core.take_elected() {
                    let won = (core.current_term, m.dst);
                    self.elected.insert(won);
                }
                None
            }
            Kind::Append => {
                if m.term >= core.current_term {
                    *contact = Some(m.term);
                }
                let args = AppendEntriesArgs {
                    term: m.term,
                    leader_id: m.src,
                    prev_log_index: 0,
                    prev_log_term: 0,
                    entries: vec![],
                    leader_commit: 0,
                    leader_address: m.src.to_string(),
                    read_round: 0,
                };
                let r = core.handle_append_entries(&args, store).unwrap();
                Some((Kind::AppendReply, r.term, r.success))
            }
            Kind::AppendReply => {
                let reply = AppendEntriesReply {
                    term: m.term,
                    success: m.ok,
                    match_index: 0,
                    peer_id: m.src,
                    read_round: 0,
                };
                core.handle_append_reply(&reply, store);
                None
            }
        };
        if let Some((kind, term, ok)) = reply {
            self.messages.insert(Msg {
                kind,
                src: m.dst,
                dst: m.src,
                term,
                ok,
            });
        }
    }

    fn successors(&self, may_fail: bool) -> Vec<World> {
        let mut out = vec![];
        let runs = |id: usize| !(self.failed && id == LEADER);
        for id in NODES.into_iter().filter(|id| runs(*id)) {
            let node = &self.nodes[id - 1];
            let leads = node.core.role == Role::Leader;
            let term = node.core.current_term;
            if !leads && !node.heard() && term < MAX_TERM {
                let mut w = self.clone();
                let asked = w.node(id).core.start_pre_vote().unwrap();
                assert!(asked.is_some(), "one of three needs others");
                w.ask(Kind::PreVote, id, asked);
                out.push(w);
            }
            if node.heard() && (id == AWAY || self.failed) {
                let mut w = self.clone();
                w.node(id).contact = None;
                out.push(w);
            }
            if id == AWAY {
                let mut w = self.clone();
                *w.node(id) = boot(id, node.store.clone());
                out.push(w);
            }
            if leads {
                let mut w = self.clone();
                w.send_all(Kind::Append, id, term);
                out.push(w);
            }
        }
        if may_fail && !self.failed {
            let mut w = self.clone();
            w.failed = true;
            out.push(w);
        }
        for m in self.messages.iter().filter(|m| runs(m.dst)) {
            let mut w = self.clone();
            w.receive(*m);
            out.push(w);
        }
        out
    }

    fn check(&self) {
        let terms: HashSet<u64> = self.elected.iter().map(|e| e.0).collect();
        assert_eq!(terms.len(), self.elected.len(), "OneLeader");
        if !self.failed {
            let leader = &self.nodes[LEADER - 1].core;
            assert_eq!(leader.role, Role::Leader, "LeaderStays");
            let stay = self.nodes.iter().all(|n| n.core.current_term <= 2);
            assert!(stay, "TermStays");
        }
    }
}

/// `CONFORMANCE_FULL=1` (formal/check.sh) has the leader stop, too, as
/// PreVote.cfg does.
#[test]
fn a_node_that_was_away_does_not_disturb_the_leader() {
    let full = std::env::var("CONFORMANCE_FULL").is_ok_and(|v| v == "1");
    let mut seen = HashSet::new();
    let mut next = VecDeque::new();
    let mut elections = 0;
    for away in [1, 2] {
        let w = World::new(away);
        seen.insert(w.key());
        next.push_back(w);
    }
    while let Some(w) = next.pop_front() {
        w.check();
        elections += usize::from(w.elected.len() > 1);
        for w in w.successors(full) {
            if seen.insert(w.key()) {
                next.push_back(w);
            }
        }
    }
    println!("{} states, {elections} with another leader", seen.len());
    assert_eq!(elections > 0, full);
    let tlc = if full { 56_452 } else { 149 };
    assert_eq!(seen.len(), tlc, "TLC finds another number of states");
}
