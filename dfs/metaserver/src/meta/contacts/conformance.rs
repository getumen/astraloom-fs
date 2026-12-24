//! Checks how Masters find each other against formal/tla/Contacts.tla
//! (Contacts.cfg): two Masters that begin the cluster, and two that come later
//! and are given the first one.
//!
//! The code is `Contacts`, which every node here makes anew for each step from
//! what it wrote on disk and its `--peers`, and `http::serve` and
//! `http::outcome`, by which a node hears where the leader is. Who is elected,
//! stops, comes in or leaves is the test's own, as in the model.
//!
//! The test explores every reachable state, checks OneKnows, and must reach as
//! many as TLC. For Meets and TakesPart it lets the nodes talk from each state
//! until nothing changes.

use super::*;
use crate::meta::step::{http, Step, Steps};
use raftstore::kv::KvError;
use std::collections::HashSet;
use std::sync::{Arc, Mutex};

const NODES: std::ops::Range<usize> = 0..4;
const FIRST: usize = 2;
const MAX_STOPS: usize = 3;
/// Distinct states TLC finds for Contacts.cfg.
const TLC_STATES: usize = 34_851;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Phase {
    Out,
    Entered,
    In,
}

/// Node `n` here is `n + 1` in the model and in the code.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct World {
    phase: [Phase; 4],
    up: [bool; 4],
    disk: [Urls; 4],
    member: [bool; 4],
    leader: Option<usize>,
    stops: usize,
}

fn url(n: usize) -> String {
    format!("https://master{}:8080", n + 1)
}

/// Another node leads, or none.
struct Follower(Option<usize>);

impl Steps for Follower {
    async fn run(&self, _: Step) -> http::Outcome {
        let hint = self.0.map(|n| (n + 1).to_string());
        Err(KvError::NotLeader(hint))
    }
}

impl World {
    fn new() -> Self {
        let first = [true, true, false, false];
        World {
            phase: first.map(|first| if first { Phase::In } else { Phase::Out }),
            up: [true; 4],
            disk: Default::default(),
            member: first,
            leader: None,
            stops: 0,
        }
    }

    /// Does something at a node, as if it had just been started.
    fn at<T>(&mut self, n: usize, act: impl FnOnce(&Contacts) -> T) -> T {
        let disk = Arc::new(Mutex::new(self.disk[n].clone()));
        let written = disk.clone();
        let peer = if n == 0 { 1 } else { 0 };
        disk.lock().unwrap().insert(peer + 1, url(peer));
        let known = disk.lock().unwrap().clone();
        let contacts = Contacts::new(n + 1, known, move |_, urls| {
            *written.lock().unwrap() = urls.clone();
        });
        let done = act(&contacts);
        self.disk[n] = disk.lock().unwrap().clone();
        for m in NODES {
            assert_eq!(contacts.url(m + 1).as_ref(), self.disk[n].get(&(m + 1)));
        }
        done
    }

    fn knows(&self, n: usize, other: usize) -> bool {
        self.disk[n].contains_key(&(other + 1))
    }

    fn talk(&self, a: usize, b: usize) -> bool {
        a == b || (self.up[a] && self.up[b] && self.knows(a, b) && self.knows(b, a))
    }

    fn members(&self) -> impl Iterator<Item = usize> + '_ {
        NODES.filter(|n| self.member[*n])
    }

    fn majority(&self, n: usize) -> bool {
        let heard = self.members().filter(|m| self.talk(n, *m)).count();
        self.up[n] && 2 * heard > self.members().count()
    }

    /// The leader, if it serves.
    fn serves(&self) -> Option<usize> {
        self.leader.filter(|l| self.majority(*l))
    }

    fn reaches(&self, n: usize) -> bool {
        let leads = |l: usize| l == n || self.knows(n, l);
        self.up[n] && self.serves().is_some_and(leads)
    }

    fn helped(&self, n: usize) -> bool {
        let help = |a: usize| self.phase[a] == Phase::In && self.reaches(a);
        self.up[n]
            && NODES
                .filter(|a| *a != n)
                .any(|a| self.knows(n, a) && help(a))
    }

    fn read(&mut self, n: usize) {
        let there = NODES.filter(|m| self.phase[*m] != Phase::Out);
        let nodes: Vec<Node> = there
            .map(|m| Node {
                id: m + 1,
                url: url(m),
                address: String::new(),
                listed: true,
                rack: String::new(),
                disk: 1,
                at_ms: 0,
                draining: false,
                replicas: 0,
                leads: 0,
            })
            .collect();
        self.at(n, |contacts| contacts.read(&nodes));
    }

    fn message(&mut self, from: usize, to: usize) {
        self.at(to, |contacts| contacts.learn(from + 1, &url(from)));
    }

    fn ask(&mut self, n: usize, other: usize) {
        let step = postcard::to_stdvec(&Step::Nodes).unwrap();
        let follower = Follower(self.leader);
        let answer = self.at(other, |contacts| {
            futures_util::FutureExt::now_or_never(http::serve(&follower, contacts, &step))
        });
        let answer = answer.unwrap().unwrap();
        let outcome: http::Outcome = self
            .at(n, |contacts| http::outcome(contacts, &answer))
            .unwrap();
        assert!(matches!(outcome, Err(KvError::NotLeader(_))));
    }

    /// What the nodes do as long as nothing fails: messages between members,
    /// and what each does to get its steps done.
    fn talks(&self) -> Vec<World> {
        let mut out = Vec::new();
        let mut step = |change: &dyn Fn(&mut World)| {
            let mut next = self.clone();
            change(&mut next);
            out.push(next);
        };
        for a in NODES {
            if self.phase[a] == Phase::In && self.reaches(a) {
                step(&|w| w.read(a));
            }
            for b in NODES.filter(|b| *b != a) {
                if !(self.up[a] && self.up[b] && self.knows(a, b)) {
                    continue;
                }
                if self.member[a] && self.member[b] {
                    step(&|w| w.message(a, b));
                }
                let leader = self.serves().filter(|l| *l != b && self.knows(b, *l));
                if self.phase[a] == Phase::In && self.member[b] && leader.is_some() {
                    step(&|w| w.ask(a, b));
                }
            }
        }
        out
    }

    fn steps(&self) -> Vec<World> {
        let mut out = self.talks();
        let mut step = |change: &dyn Fn(&mut World)| {
            let mut next = self.clone();
            change(&mut next);
            out.push(next);
        };
        for n in NODES {
            if self.member[n] && self.majority(n) && self.leader != Some(n) {
                step(&|w| w.leader = Some(n));
            }
            if self.phase[n] == Phase::Out && self.helped(n) {
                step(&|w| w.phase[n] = Phase::Entered);
            }
            if self.phase[n] == Phase::Entered && self.helped(n) {
                step(&|w| {
                    w.read(n);
                    w.phase[n] = Phase::In;
                });
            }
            if let Some(leader) = self.serves() {
                let there = self.phase[n] == Phase::In && self.up[n];
                if there && !self.member[n] && self.knows(leader, n) {
                    step(&|w| {
                        w.message(leader, n);
                        w.member[n] = true;
                    });
                }
                if self.member[n] && n != leader && self.members().count() > FIRST {
                    let mut left = self.clone();
                    left.member[n] = false;
                    if left.majority(leader) {
                        step(&|w| w.member[n] = false);
                    }
                }
            }
            if self.up[n] && self.stops < MAX_STOPS {
                step(&|w| {
                    w.stops += 1;
                    w.up[n] = false;
                    w.leader = w.leader.filter(|l| *l != n);
                });
            }
            if !self.up[n] {
                step(&|w| w.up[n] = true);
            }
        }
        out
    }

    /// Lets the nodes talk until they have nothing new to say.
    fn settle(&mut self) {
        while let Some(next) = self.talks().into_iter().find(|next| next != self) {
            *self = next;
        }
    }

    fn check(&self) {
        let taking_part = || NODES.filter(|n| self.phase[*n] == Phase::In);
        for a in taking_part() {
            for b in taking_part().filter(|b| *b != a) {
                let known = self.knows(a, b) || self.knows(b, a);
                assert!(known, "OneKnows: {self:?}");
            }
        }
        // Meets
        let up = self.members().filter(|m| self.up[*m]).count();
        if 2 * up <= self.members().count() {
            return;
        }
        let mut w = self.clone();
        w.settle();
        if w.serves().is_none() {
            let elected = w.members().find(|m| w.majority(*m));
            w.leader = elected;
            assert!(w.serves().is_some(), "Meets: {self:?}");
        }
        // TakesPart
        w.settle();
        let leader = w.serves().unwrap();
        for n in taking_part().filter(|n| self.up[*n]) {
            let meets = |m: usize| w.up[m] && w.talk(leader, m) && (m == n || w.knows(n, m));
            if w.members().any(meets) {
                assert!(w.reaches(n), "TakesPart: {n} in {w:?}");
            }
        }
    }
}

#[test]
fn masters_find_each_other() {
    let mut first = World::new();
    // Every node has read its `--peers`.
    NODES.for_each(|n| first.at(n, |_| ()));
    let mut seen = HashSet::from([first.clone()]);
    let mut queue = vec![first];
    while let Some(world) = queue.pop() {
        world.check();
        for next in world.steps() {
            if seen.insert(next.clone()) {
                queue.push(next);
            }
        }
    }
    assert_eq!(seen.len(), TLC_STATES);
}
