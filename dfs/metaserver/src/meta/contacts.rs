//! Where this node reaches the other Masters. It is on disk: after a power
//! failure the nodes have to find each other before any of them can read the
//! list in the metadata, also when none of the first Masters exists any more.
//!
//! Of two nodes of a cluster at least one knows the other, because a new node
//! reads the list before it takes part. That is enough: a node learns of
//! another one from its messages, and who leads from any node that knows
//! (formal/tla/Contacts.tla).

use super::placement::Node;
use raftstore::multi::NodeId;
use std::collections::BTreeMap;
use std::sync::RwLock;

pub type Urls = BTreeMap<NodeId, String>;
/// Is told which URL is new, and writes down the URLs there are.
type Learnt = Box<dyn Fn(NodeId, &Urls) + Send + Sync>;

struct Contact {
    url: String,
    /// Whether it is asked when nobody says who leads. One that was forgotten
    /// is not, but it can still lead a range.
    listed: bool,
}

pub struct Contacts {
    me: NodeId,
    others: RwLock<BTreeMap<NodeId, Contact>>,
    learnt: Learnt,
}

impl Contacts {
    /// `known` is on disk already.
    pub fn new(
        me: NodeId,
        known: Urls,
        learnt: impl Fn(NodeId, &Urls) + Send + Sync + 'static,
    ) -> Self {
        let others = known.into_iter().filter(|(node, _)| *node != me);
        let others = others.map(|(node, url)| (node, Contact { url, listed: true }));
        Contacts {
            me,
            others: RwLock::new(others.collect()),
            learnt: Box::new(learnt),
        }
    }

    pub fn learn(&self, node: NodeId, url: &str) {
        if node == self.me {
            return;
        }
        let mut others = self.others.write().expect("Lock poisoned");
        match others.get_mut(&node) {
            Some(known) if known.url == url => return,
            Some(known) => known.url = url.to_string(),
            None => {
                let url = url.to_string();
                others.insert(node, Contact { url, listed: true });
            }
        }
        let urls = others.iter().map(|(id, known)| (*id, known.url.clone()));
        (self.learnt)(node, &urls.collect());
    }

    /// Takes what the list in the metadata says.
    pub fn read(&self, nodes: &[Node]) {
        for node in nodes {
            self.learn(node.id, &node.url);
            let mut others = self.others.write().expect("Lock poisoned");
            if let Some(known) = others.get_mut(&node.id) {
                known.listed = node.listed;
            }
        }
    }

    pub fn url(&self, node: NodeId) -> Option<String> {
        let others = self.others.read().expect("Lock poisoned");
        others.get(&node).map(|known| known.url.clone())
    }

    /// Whom to ask when nobody says who leads.
    pub fn listed(&self) -> Vec<NodeId> {
        let others = self.others.read().expect("Lock poisoned");
        let listed = others.iter().filter(|(_, known)| known.listed);
        listed.map(|(node, _)| *node).collect()
    }
}

#[cfg(test)]
mod conformance;
