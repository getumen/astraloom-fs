//! Runs `decide` for ranges on some nodes, step by step, until nobody wants
//! to change anything.

use super::*;
use rand::{rngs::StdRng, seq::SliceRandom, Rng, SeedableRng};

struct Cluster {
    /// By range: its members, and the one that leads.
    ranges: Vec<(Vec<NodeId>, NodeId)>,
    usable: Vec<NodeId>,
    rack: fn(NodeId) -> String,
}

fn no_racks(_: NodeId) -> String {
    String::new()
}

impl Cluster {
    fn nodes(&self) -> Vec<Node> {
        let node = |id: &NodeId| Node {
            id: *id,
            url: String::new(),
            address: String::new(),
            listed: true,
            rack: (self.rack)(*id),
            disk: 0,
            at_ms: 0,
            draining: false,
            replicas: self.ranges.iter().filter(|r| r.0.contains(id)).count(),
            leads: self.ranges.iter().filter(|r| r.1 == *id).count(),
        };
        self.usable.iter().map(node).collect()
    }

    /// The leaders act one after the other, in some order. Whether any did.
    fn round(&mut self, rng: &mut StdRng) -> bool {
        let mut order: Vec<usize> = (0..self.ranges.len()).collect();
        order.shuffle(rng);
        for i in order {
            let nodes = self.nodes();
            let (members, leader) = &mut self.ranges[i];
            if !self.usable.contains(leader) {
                // It is dead, or still works although it is to be emptied.
                let next = members.iter().find(|m| self.usable.contains(m));
                if rng.gen_bool(0.5) {
                    *leader = *next.expect("a member that works");
                }
            }
            match decide(members, *leader, &nodes) {
                Some(Action::Members(wanted)) => {
                    let added = wanted.iter().filter(|m| !members.contains(m)).count();
                    let removed = members.iter().filter(|m| !wanted.contains(m)).count();
                    assert_eq!(added + removed, 1, "one step: {members:?} to {wanted:?}");
                    assert!(wanted.contains(leader), "{leader} does not remove itself");
                    // What a move takes away was too much before.
                    assert!(removed == 0 || members.len() > REPLICAS);
                    *members = wanted;
                    return true;
                }
                Some(Action::HandOver(to)) => {
                    assert!(members.contains(&to) && to != *leader);
                    *leader = to;
                    return true;
                }
                None => {}
            }
        }
        false
    }

    fn settle(&mut self, rng: &mut StdRng) {
        let mut steps = 0;
        while self.round(rng) {
            steps += 1;
            assert!(steps < 100 * self.ranges.len(), "it never ends");
        }
        let wanted = REPLICAS.min(self.usable.len());
        for (members, leader) in &self.ranges {
            let good = members.iter().filter(|m| self.usable.contains(m)).count();
            assert_eq!(good, wanted, "{members:?} of {:?}", self.usable);
            assert!(members.contains(leader));
            if self.usable.len() > REPLICAS {
                assert_eq!(members.len(), REPLICAS, "nothing is left on lost nodes");
            }
        }
        let nodes = self.nodes();
        for (members, _) in &self.ranges {
            let mut racks: Vec<_> = nodes.iter().map(|n| (self.rack)(n.id)).collect();
            racks.sort();
            racks.dedup();
            if racks.len() >= REPLICAS {
                assert_eq!(pairs(members, &nodes), 0, "{members:?} share a rack");
            }
        }
        if nodes.iter().any(|n| !n.rack.is_empty()) {
            return; // a small rack has more ranges on each node
        }
        let spread = |of: fn(&Node) -> usize| {
            let counts = nodes.iter().map(of);
            counts.clone().max().unwrap() - counts.min().unwrap()
        };
        assert!(spread(|n| n.replicas) <= 2, "{nodes:?}");
        assert!(spread(|n| n.leads) <= 1 + self.usable.len(), "{nodes:?}");
    }
}

#[test]
fn ranges_leave_lost_nodes_and_spread_over_new_ones() {
    for seed in 0..200 {
        let mut rng = StdRng::seed_from_u64(seed);
        let ranges = rng.gen_range(1..40);
        let mut cluster = Cluster {
            ranges: vec![(vec![1, 2, 3], 1); ranges],
            usable: vec![1, 2, 3],
            rack: no_racks,
        };
        cluster.settle(&mut rng);
        cluster.usable.extend([4, 5]); // new ones
        cluster.settle(&mut rng);
        cluster.usable.retain(|n| *n != 2); // dead, or to be emptied
        cluster.settle(&mut rng);
        cluster.usable.retain(|n| *n != 5);
        cluster.settle(&mut rng);
        cluster.usable.push(6);
        cluster.settle(&mut rng);
    }
}

#[test]
fn a_range_stays_where_it_is_if_there_is_nowhere_to_go() {
    let mut cluster = Cluster {
        ranges: vec![(vec![1, 2, 3], 1); 4],
        usable: vec![1, 2],
        rack: no_racks,
    };
    let mut rng = StdRng::seed_from_u64(1);
    while cluster.round(&mut rng) {}
    assert!(cluster.ranges.iter().all(|r| r.0 == [1, 2, 3]));
}

#[test]
fn ranges_spread_over_racks() {
    for seed in 0..40 {
        let mut rng = StdRng::seed_from_u64(seed);
        let ranges = rng.gen_range(1..40);
        let mut cluster = Cluster {
            ranges: vec![(vec![1, 2, 3], 1); ranges],
            usable: vec![1, 2, 3],
            // 1 to 3 in one, 4 to 6 in another, and so on.
            rack: |id| format!("rack{}", (id - 1) / 3),
        };
        cluster.settle(&mut rng);
        cluster.usable.extend([4, 5]);
        cluster.settle(&mut rng);
        cluster.usable.extend([7, 8, 10]);
        cluster.settle(&mut rng);
        cluster.usable.retain(|n| *n != 10); // a whole rack
        cluster.settle(&mut rng);
        cluster.usable.retain(|n| *n != 4);
        cluster.settle(&mut rng);
    }
}

/// A node that leads too many ranges first gives those the members that they
/// need, whichever comes first.
#[test]
fn moving_a_range_does_not_wait_for_a_leader() {
    let node = |id: NodeId, rack: &str, leads| Node {
        id,
        url: String::new(),
        address: String::new(),
        listed: true,
        rack: rack.to_string(),
        disk: 0,
        at_ms: 0,
        draining: false,
        replicas: 2,
        leads,
    };
    let usable = [
        node(1, "a", 2),
        node(2, "a", 0),
        node(3, "b", 0),
        node(4, "c", 0),
    ];
    let done: &[NodeId] = &[1, 3, 4];
    let not_yet: &[NodeId] = &[1, 2, 3];
    assert_eq!(decide(done, 1, &usable), Some(Action::HandOver(3)));
    let members = Some((8, Action::Members(vec![1, 2, 3, 4])));
    let step = first_step([(7, done), (8, not_yet)].into_iter(), 1, &usable);
    assert_eq!(step, members);
    let step = first_step([(7, done)].into_iter(), 1, &usable);
    assert_eq!(step, Some((7, Action::HandOver(3))));
}
