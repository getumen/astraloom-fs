//! `Kv` replicated by one Raft group: the entries are write batches, and the
//! leader evaluates requests (docs/multi_raft.md).
//!
//! The state is in memory for now, and a snapshot is all of it.

use crate::kv::{Key, Kv, KvError, MemView, Value, WriteBatch};
use crate::raft::{Command, Event, Rejection, StateMachine};
use anyhow::Result;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use tokio::sync::{mpsc, oneshot};

/// The state machine: a sorted map, changed by batches.
#[derive(Default)]
pub struct KvState {
    map: Arc<BTreeMap<Key, Value>>,
    /// The term this replica leads in, or 0.
    leader_term: u64,
}

impl KvState {
    /// The state now, if this replica leads in `term`.
    fn view_in(&self, term: u64) -> Option<MemView> {
        (term != 0 && self.leader_term == term).then(|| MemView {
            map: self.map.clone(),
            floor: 0, // it has no command to raise it
        })
    }
}

impl StateMachine for KvState {
    type Command = WriteBatch;

    fn apply(&mut self, batch: &WriteBatch) {
        batch.clone().apply_to(Arc::make_mut(&mut self.map));
    }

    fn snapshot(&self) -> Result<Vec<u8>> {
        Ok(serde_json::to_vec(&self.map.iter().collect::<Vec<_>>())?)
    }

    fn restore(data: &[u8]) -> Result<Self> {
        let pairs: Vec<(Key, Value)> = serde_json::from_slice(data)?;
        Ok(KvState {
            map: Arc::new(pairs.into_iter().collect()),
            leader_term: 0,
        })
    }

    fn set_leadership(&mut self, term: u64) {
        self.leader_term = term;
    }
}

/// A replica's access to its group: it serves views and writes while it
/// leads.
pub struct RaftKv {
    state: Arc<Mutex<KvState>>,
    raft: mpsc::Sender<Event<WriteBatch>>,
}

impl RaftKv {
    /// `state` is the state machine of the RaftNode that receives from
    /// `raft`.
    pub fn new(state: Arc<Mutex<KvState>>, raft: mpsc::Sender<Event<WriteBatch>>) -> Self {
        Self { state, raft }
    }

    async fn ask<T>(
        &self,
        event: impl FnOnce(oneshot::Sender<T>) -> Event<WriteBatch>,
    ) -> Result<T, KvError> {
        let stopped = || KvError::Other("the Raft node has stopped".to_string());
        let (tx, rx) = oneshot::channel();
        self.raft.send(event(tx)).await.map_err(|_| stopped())?;
        rx.await.map_err(|_| stopped())
    }
}

impl Kv for RaftKv {
    type View = MemView;
    /// The term the view was given in.
    type Basis = u64;

    /// A linearizable read: its ReadIndex is at least the leader's NoOp, so
    /// what former leaders committed is applied, and it was confirmed in the
    /// view's term, because the node led in that term before and after it.
    async fn view(&self, _: &[Key]) -> Result<(MemView, u64), KvError> {
        let term = self.state.lock().expect("Mutex poisoned").leader_term;
        self.ask(|reply_tx| Event::GetReadIndex { reply_tx })
            .await?
            .map_err(KvError::NotLeader)?;
        self.state
            .lock()
            .expect("Mutex poisoned")
            .view_in(term)
            .map(|view| (view, term))
            .ok_or(KvError::NotLeader(None))
    }

    async fn write(&self, term: u64, batch: WriteBatch) -> Result<(), KvError> {
        self.ask(|reply_tx| Event::TermRequest {
            term,
            command: Command::App(batch),
            reply_tx,
        })
        .await?
        .map_err(|rejection| match rejection {
            Rejection::NotLeader(hint) => KvError::NotLeader(hint),
            Rejection::Lost(_) => KvError::Unknown,
        })
    }
}

#[cfg(test)]
mod conformance;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kv::{update, Latches, View};
    use crate::raft::{RaftNode, RaftNodeConfig, Start};

    #[test]
    fn a_snapshot_restores_the_state_and_no_leadership() {
        let mut state = KvState::default();
        let mut batch = WriteBatch::default();
        batch.put([0u8, 255], [1u8, 2]);
        batch.put("gone", "x");
        batch.delete("gone");
        state.apply(&batch);
        state.set_leadership(3);
        let restored = KvState::restore(&state.snapshot().unwrap()).unwrap();
        assert_eq!(restored.map, state.map);
        assert!(restored.view_in(3).is_none() && restored.view_in(0).is_none());
        assert!(state.view_in(3).is_some() && state.view_in(2).is_none());
    }

    /// Requests through a running Raft node, with a restart: the only member
    /// of its group, so it leads.
    #[tokio::test]
    async fn updates_go_through_raft_and_survive_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let start = |dir: &std::path::Path| {
            let state = Arc::new(Mutex::new(KvState::default()));
            let (tx, rx) = mpsc::channel(64);
            let mut node = RaftNode::new(RaftNodeConfig {
                id: 1,
                start: Start::Member {
                    raft_url: "https://127.0.0.1:1".into(),
                    peers: vec![],
                },
                client_address: "127.0.0.1:2".into(),
                storage_dir: dir.to_str().unwrap().into(),
                app_state: state.clone(),
                inbox: rx,
                self_tx: tx.clone(),
                http_client: Default::default(),
            });
            let task = tokio::spawn(async move { node.run().await });
            (Arc::new(RaftKv::new(state, tx)), task)
        };
        let latches = Latches::default();
        let add_one = |view: &MemView| {
            let n = view.get(b"n")?.map_or(0, |v| v[0]) + 1;
            let mut batch = WriteBatch::default();
            batch.put("n", vec![n]);
            Ok((batch, n))
        };
        let key = || vec![b"n".to_vec()];

        let (kv, task) = start(dir.path());
        // Not the leader before its election.
        while update(&kv, &latches, key(), add_one).await.is_err() {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        // Enough to compact the log.
        let requests: Vec<_> = (0..149)
            .map(|_| {
                let (kv, latches) = (kv.clone(), latches.clone());
                tokio::spawn(async move { update(&kv, &latches, key(), add_one).await })
            })
            .collect();
        for request in requests {
            request.await.unwrap().unwrap();
        }
        // A write decided in another term is refused, and changes nothing.
        let (view, term) = kv.view(&key()).await.unwrap();
        assert_eq!(view.get(b"n").unwrap(), Some(vec![150]));
        let mut stale = WriteBatch::default();
        stale.put("n", vec![0]);
        assert!(matches!(
            kv.write(term - 1, stale).await,
            Err(KvError::NotLeader(_))
        ));
        task.abort();
        let _ = task.await;
        drop(kv);

        let (kv, _task) = start(dir.path());
        loop {
            match update(&kv, &latches, key(), add_one).await {
                Ok(n) => {
                    assert_eq!(n, 151);
                    break;
                }
                Err(_) => tokio::time::sleep(std::time::Duration::from_millis(50)).await,
            }
        }
    }
}
