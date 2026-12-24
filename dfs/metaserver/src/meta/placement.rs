//! Which nodes have the replicas of the ranges, and which of them lead.
//!
//! Every node writes about itself every few seconds, in the store itself. The
//! leader of a range looks at all of them and takes one step at a time towards
//! where the range should be (`decide`): away from nodes that are dead or to be
//! emptied, to three replicas, to different racks, and to nodes with fewer
//! ranges. There is no
//! node that decides for the others. Two leaders that move ranges at the same
//! time may overdo it a little, and move some back.
//!
//! A member is added before another one is removed, so a range never has fewer
//! replicas because of a move.

use super::contacts::Contacts;
use super::step::{Done, Step, Steps};
use super::*;
use dfs_common::masters::{self, MasterList, Record, View as ListView, Write};
use raftstore::multi::node::MultiNode;
use raftstore::multi::NodeId;
use raftstore::range_store::RangeId;
use std::time::Duration;

/// Where the records of the nodes are. No file has this path.
pub(super) const NODES: &str = "\u{1}nodes";

pub const REPLICAS: usize = 3;

/// What a node says of itself.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Node {
    pub id: NodeId,
    /// Where the other Masters reach it.
    pub url: String,
    /// Where ChunkServers and clients reach it.
    pub address: String,
    /// Whether these are told of it: not once an operator had it forgotten.
    pub listed: bool,
    /// What it can be lost together with; empty if it does not say.
    pub rack: String,
    /// The number of its disk (`MultiRaft::disk_id`).
    pub disk: u64,
    /// When it last wrote this, by the clock of the leader that took it.
    pub at_ms: u64,
    /// It is to be emptied.
    pub draining: bool,
    pub replicas: usize,
    pub leads: usize,
}

/// The numbers of the cluster and of its list of Masters
/// (docs/finding_masters.md).
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Head {
    /// Random and not 0, made with the first record and never changed.
    pub cluster: u64,
    /// Rises with each write that changes what readers see.
    pub number: u64,
}

/// All records, as they are together.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Nodes {
    pub head: Head,
    pub nodes: Vec<Node>,
}

impl Nodes {
    /// What readers see of them.
    pub fn list(&self) -> ListView<MasterList> {
        let listed = self.nodes.iter().filter(|n| n.listed);
        ListView {
            cluster: self.head.cluster,
            number: self.head.number,
            list: listed.map(|n| (n.id as u64, n.address.clone())).collect(),
        }
    }
}

fn node_key(id: NodeId) -> Key {
    key(NODES, kind::NODE, &(id as u64).to_be_bytes())
}

fn head_key() -> Key {
    key(NODES, kind::MASTERS, b"")
}

/// Nothing before the first record.
pub(super) fn nodes(view: &impl View) -> Result<Option<Nodes>> {
    let Some(head) = Reader(view).record(&head_key())? else {
        return Ok(None);
    };
    let first = key(NODES, kind::NODE, b"");
    let found = view.scan(&first, Some(&end_of(&first)), usize::MAX)?;
    let node = |(_, value): (Key, Vec<u8>)| postcard::from_bytes(&value);
    let nodes: std::result::Result<_, _> = found.into_iter().map(node).collect();
    let nodes = nodes.context("Corrupted node")?;
    Ok(Some(Nodes { head, nodes }))
}

/// Does a write about the list (`masters::write`) to the record of a node, which
/// is `node` afterwards. The number of the list is in the same batch.
fn write_list(view: &impl View, node: Node, write: Write) -> Result<(WriteBatch, bool)> {
    let mut batch = WriteBatch::default();
    let reader = Reader(view);
    let head = reader.record::<Head>(&head_key())?;
    let known = reader.record::<Node>(&node_key(node.id))?;
    let known = known.map(|n| Record {
        disk: n.disk,
        address: n.address,
        listed: n.listed,
    });
    let number = head.map_or(0, |h| h.number);
    let Some((record, number)) = masters::write(known.as_ref(), number, write) else {
        return Ok((batch, false));
    };
    let head_then = Head {
        cluster: head.map_or_else(|| rand::random::<u64>().max(1), |h| h.cluster),
        number,
    };
    if head != Some(head_then) {
        put_record(&mut batch, head_key(), &head_then)?;
    }
    let node = Node {
        disk: record.disk,
        address: record.address,
        listed: record.listed,
        ..node
    };
    put_record(&mut batch, node_key(node.id), &node)?;
    Ok((batch, true))
}

/// Takes what a node says of itself, and lists it. Refused if another disk has
/// said it with this id: a node that has lost its disk has forgotten what it
/// voted and acknowledged, and must not come back under its old id.
pub(super) fn alive(view: &impl View, mut node: Node, now_ms: u64) -> Result<(WriteBatch, bool)> {
    if let Some(known) = Reader(view).record::<Node>(&node_key(node.id))? {
        node.draining = known.draining;
    }
    node.at_ms = now_ms;
    let write = Write::Alive {
        disk: node.disk,
        address: node.address.clone(),
    };
    write_list(view, node, write)
}

/// Takes a node off the list. Refused if there is none, or it has written within
/// `dead_ms`. Its record stays, with the number of its disk, and if it was only
/// cut off, it lists itself again.
pub(super) fn forget(
    view: &impl View,
    id: NodeId,
    dead_ms: u64,
    now_ms: u64,
) -> Result<(WriteBatch, bool)> {
    let Some(node) = Reader(view).record::<Node>(&node_key(id))? else {
        return Ok((WriteBatch::default(), false));
    };
    let silent = now_ms.saturating_sub(node.at_ms) > dead_ms;
    write_list(view, node, Write::Forget { silent })
}

pub(super) fn drain(view: &impl View, id: NodeId, draining: bool) -> Result<(WriteBatch, bool)> {
    let mut batch = WriteBatch::default();
    let Some(mut node) = Reader(view).record::<Node>(&node_key(id))? else {
        return Ok((batch, false));
    };
    node.draining = draining;
    put_record(&mut batch, node_key(id), &node)?;
    Ok((batch, true))
}

/// What the leader of a range does next.
#[derive(Debug, Clone, PartialEq)]
pub enum Action {
    Members(Vec<NodeId>),
    HandOver(NodeId),
}

/// How many of `members` are in the rack of `id`, without itself. A node that
/// names no rack is in one of its own.
fn beside(id: NodeId, members: &[NodeId], usable: &[Node]) -> usize {
    let rack = |id: NodeId| {
        let node = usable.iter().find(|n| n.id == id);
        node.map(|n| n.rack.as_str()).filter(|r| !r.is_empty())
    };
    let others = members.iter().filter(|m| **m != id);
    match rack(id) {
        Some(own) => others.filter(|m| rack(**m) == Some(own)).count(),
        None => 0,
    }
}

/// Pairs of members that a single rack can take away.
fn pairs(members: &[NodeId], usable: &[Node]) -> usize {
    let beside = members.iter().map(|m| beside(*m, members, usable));
    beside.sum::<usize>() / 2
}

/// The next step for a range with `members` that the node `me` leads. `usable`
/// are the nodes that are alive and not to be emptied; the others count as
/// lost. Racks come first, then the number of ranges on a node.
///
/// It ends: each move that is not for a lost member leaves fewer `pairs`, or as
/// many and the ranges more even.
pub fn decide(members: &[NodeId], me: NodeId, usable: &[Node]) -> Option<Action> {
    let find = |id: NodeId| usable.iter().find(|n| n.id == id);
    let replicas = |id: NodeId| find(id).map_or(usize::MAX, |n| n.replicas);
    let without = |of: &[NodeId], out: NodeId| -> Vec<NodeId> {
        of.iter().copied().filter(|m| *m != out).collect()
    };
    let with = |new: NodeId| {
        let mut wanted = members.to_vec();
        wanted.push(new);
        wanted.sort();
        wanted
    };
    // Who is too many: a lost one, one that shares its rack, or the one with
    // the most.
    let worst = |of: &[NodeId]| {
        let key = |m: &NodeId| (find(*m).is_none(), beside(*m, of, usable), replicas(*m), *m);
        of.iter().copied().max_by_key(key)
    };
    let free = || usable.iter().filter(|n| !members.contains(&n.id));
    let lost = members.iter().copied().find(|m| find(*m).is_none());

    if members.len() > REPLICAS {
        let out = lost.filter(|l| *l != me).or(worst(members))?;
        if out == me {
            // Somebody else has to remove this node.
            let mut others = members.iter().filter_map(|m| find(*m));
            let next = others.find(|n| n.id != me)?;
            return Some(Action::HandOver(next.id));
        }
        return Some(Action::Members(without(members, out)));
    }
    if lost.is_some() || members.len() < REPLICAS {
        let new = free().min_by_key(|n| (beside(n.id, members, usable), n.replicas, n.id))?;
        return Some(Action::Members(with(new.id)));
    }
    // All is well: even out, first the replicas and then the leaders.
    let now = pairs(members, usable);
    let better = free().filter_map(|new| {
        let four = with(new.id);
        let out = worst(&four)?;
        let then = pairs(&without(&four, out), usable);
        // Never more than now: `new` itself could go again.
        let even = new.replicas.saturating_add(2) <= replicas(out);
        (then < now || even).then_some((then, new.replicas, new.id))
    });
    if let Some((_, _, new)) = better.min() {
        return Some(Action::Members(with(new)));
    }
    let mine = find(me)?.leads;
    let others = members.iter().filter_map(|m| find(*m));
    let least = others.min_by_key(|n| (n.leads, n.id))?;
    (least.leads + 2 <= mine).then_some(Action::HandOver(least.id))
}

/// The next step of the node `me`, for one of the ranges that it leads. To even
/// out the leaders comes last: it is the least important, and it must not keep
/// the others waiting if it does not succeed.
fn first_step<'a>(
    led: impl Iterator<Item = (RangeId, &'a [NodeId])>,
    me: NodeId,
    usable: &[Node],
) -> Option<(RangeId, Action)> {
    let steps = led.filter_map(|(range, members)| Some((range, decide(members, me, usable)?)));
    steps.min_by_key(|(_, action)| matches!(action, Action::HandOver(_)))
}

/// What a Master knows of the list. It answers readers from here, so also while
/// the first range has no leader.
pub struct Known {
    /// The number of its cluster, from its disk or the metadata.
    cluster: std::sync::OnceLock<u64>,
    copy: std::sync::RwLock<Option<ListView<MasterList>>>,
    /// Writes the number to the disk.
    keep: Box<dyn Fn(u64) -> Result<()> + Send + Sync>,
}

impl Known {
    pub fn new(
        cluster: Option<u64>,
        keep: impl Fn(u64) -> Result<()> + Send + Sync + 'static,
    ) -> Self {
        let known = Known {
            cluster: Default::default(),
            copy: Default::default(),
            keep: Box::new(keep),
        };
        if let Some(cluster) = cluster {
            let _ = known.cluster.set(cluster);
        }
        known
    }

    /// Nothing if this node has never taken part.
    pub fn cluster(&self) -> Option<u64> {
        self.cluster.get().copied()
    }

    pub fn copy(&self) -> Option<ListView<MasterList>> {
        self.copy.read().expect("Lock poisoned").clone()
    }

    /// Takes what the metadata has. Fails if this node is of another cluster.
    pub fn read(&self, list: ListView<MasterList>) -> Result<()> {
        match self.cluster() {
            None => {
                (self.keep)(list.cluster)?;
                let _ = self.cluster.set(list.cluster);
            }
            Some(own) => anyhow::ensure!(
                own == list.cluster,
                "This node is of cluster {own:016x}, and the metadata of {:016x}",
                list.cluster
            ),
        }
        *self.copy.write().expect("Lock poisoned") = Some(list);
        Ok(())
    }
}

pub struct Placement {
    pub id: NodeId,
    pub url: String,
    pub address: String,
    pub rack: String,
    pub disk: u64,
    pub every: Duration,
    /// Nodes that have not written for this long are dead.
    pub dead_ms: u64,
    pub masters: Arc<Known>,
}

impl Placement {
    /// Works until the node stops.
    pub async fn run(&self, node: &MultiNode, steps: &impl Steps, contacts: &Contacts) {
        let mut interval = tokio::time::interval(self.every);
        loop {
            interval.tick().await;
            if let Err(e) = self.round(node, steps, contacts).await {
                tracing::debug!("Placement goes on later: {e:?}");
            }
        }
    }

    async fn round(
        &self,
        node: &MultiNode,
        steps: &impl Steps,
        contacts: &Contacts,
    ) -> std::result::Result<(), KvError> {
        let status = node.status().await?;
        let myself = Node {
            id: self.id,
            url: self.url.clone(),
            address: self.address.clone(),
            listed: true,
            rack: self.rack.clone(),
            disk: self.disk,
            at_ms: 0,
            draining: false,
            replicas: status.len(),
            leads: status.iter().filter(|r| r.leads).count(),
        };
        if steps.run(Step::Alive(myself)).await? == Done::Yes(false) {
            tracing::error!(
                "Another disk was node {} before. A node that lost its disk needs a new id.",
                self.id
            );
            std::process::exit(1);
        }
        let Done::Nodes(Some(nodes)) = steps.run(Step::Nodes).await? else {
            return Err(KvError::Other("no nodes".to_string()));
        };
        if let Err(e) = self.masters.read(nodes.list()) {
            tracing::error!("{e:#}");
            std::process::exit(1);
        }
        let nodes = nodes.nodes;
        contacts.read(&nodes);
        let now = now_ms().map_err(failed)?;
        let dead = |n: &Node| now.saturating_sub(n.at_ms) > self.dead_ms;
        let usable: Vec<Node> = nodes
            .into_iter()
            .filter(|n| n.listed && !n.draining && !dead(n))
            .collect();
        // The numbers in `usable` are only right for the first step.
        let led = status.iter().filter(|r| r.leads && r.settled);
        let led = led.map(|r| (r.descriptor.range, r.members.as_slice()));
        match first_step(led, self.id, &usable) {
            Some((range, Action::Members(members))) => {
                tracing::info!("Range {range} gets the members {members:?}");
                node.want_members(range, members);
            }
            Some((range, Action::HandOver(to))) => {
                tracing::info!("Node {to} is to lead range {range}");
                node.hand_over(range, to);
            }
            None => {}
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod list_conformance;
