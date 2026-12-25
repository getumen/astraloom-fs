//! A node of a cluster: `MultiRaft` on a real clock and network, and `Kv` on
//! the ranges it leads.
//!
//! The groups run on a thread of their own, because every round can wait for
//! the disk. It takes everything that has arrived as one round, so the busier
//! the node, the more requests share a sync.

use super::{Input, MultiRaft, NodeId, Output, RangeCommand, RangeMessage, Refusal};
use crate::kv::{Key, Kv, KvError, WriteBatch};
use crate::raft::Rejection;
use crate::range_disk::{Descriptor, DiskView};
use crate::range_store::RangeId;
use anyhow::{Context, Result};
use std::collections::HashMap;
use std::sync::mpsc::{sync_channel, Receiver, RecvTimeoutError, SyncSender, TrySendError};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};

const TICK: Duration = Duration::from_millis(100);
/// Requests and messages that wait for a round. More are refused or dropped.
const INBOX: usize = 10_000;
/// Messages to one node that wait to be sent. More are dropped: Raft sends
/// again what is not answered.
const OUTBOX: usize = 10_000;
/// Most messages in one request to a node.
const BATCH: usize = 1_000;
const SEND_TIMEOUT: Duration = Duration::from_secs(10);

/// Sends messages to other nodes. It must not wait; messages may be lost.
pub trait Transport: Send + 'static {
    fn send(&self, message: RangeMessage);
}

enum Request {
    Messages(Vec<RangeMessage>),
    View {
        keys: Vec<Key>,
        reply: oneshot::Sender<Result<(DiskView, u64), KvError>>,
    },
    Propose {
        range: RangeId,
        term: u64,
        command: RangeCommand,
        reply: oneshot::Sender<Result<(), KvError>>,
    },
    Status(oneshot::Sender<Vec<RangeStatus>>),
    /// Raise what `MultiRaft` does without an answer.
    Tell(Input),
    Stop,
}

/// A replica of this node.
#[derive(Debug, Clone)]
pub struct RangeStatus {
    pub descriptor: Descriptor,
    pub leads: bool,
    pub applied: usize,
    pub members: Vec<NodeId>,
    /// No change of the members is under way.
    pub settled: bool,
}

/// A handle to a running node. The node stops when all are dropped.
#[derive(Clone)]
pub struct MultiNode {
    requests: SyncSender<Request>,
    /// Closed when the thread ends, also by a panic.
    running: tokio::sync::watch::Receiver<()>,
    _thread: Arc<StopOnDrop>,
}

struct StopOnDrop {
    requests: SyncSender<Request>,
    thread: std::sync::Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        // The thread drains its inbox all the time, unless it has ended.
        let _ = self.requests.send(Request::Stop);
        if let Some(thread) = self.thread.lock().ok().and_then(|mut t| t.take()) {
            let _ = thread.join();
        }
    }
}

fn stopped() -> KvError {
    KvError::Other("the node has stopped".to_string())
}

impl MultiNode {
    /// Runs `raft`, whose ranges are open.
    pub fn start(raft: MultiRaft, transport: impl Transport) -> Result<Self> {
        let (requests, inbox) = sync_channel(INBOX);
        let (alive, running) = tokio::sync::watch::channel(());
        let thread = std::thread::Builder::new()
            .name(format!("raft-node-{}", raft.id))
            .spawn(move || {
                let _alive = alive;
                let id = raft.id;
                if let Err(e) = Runner::new(raft, transport).run(inbox) {
                    // Its memory may be ahead of its disk: it must not go on.
                    tracing::error!("Raft node {} stops: {:#}", id, e);
                }
            })
            .context("starting the Raft thread")?;
        Ok(Self {
            _thread: Arc::new(StopOnDrop {
                requests: requests.clone(),
                thread: std::sync::Mutex::new(Some(thread)),
            }),
            requests,
            running,
        })
    }

    /// Waits until the node has stopped by itself: after a fault it does
    /// nothing any more, and answers nobody.
    pub async fn ended(&self) {
        let mut running = self.running.clone();
        while running.changed().await.is_ok() {}
    }

    /// Takes messages from other nodes, unless there are too many already.
    pub fn receive(&self, messages: Vec<RangeMessage>) {
        let _ = self.requests.try_send(Request::Messages(messages));
    }

    async fn ask<T>(
        &self,
        request: impl FnOnce(oneshot::Sender<T>) -> Request,
    ) -> Result<T, KvError> {
        let (tx, rx) = oneshot::channel();
        self.requests.try_send(request(tx)).map_err(|e| match e {
            TrySendError::Full(_) => KvError::Other("the node is overloaded".to_string()),
            TrySendError::Disconnected(_) => stopped(),
        })?;
        rx.await.map_err(|_| stopped())
    }

    /// Splits the range that has `at` there; the keys from `at` on become
    /// `right`, an id that no range ever had.
    pub async fn split(&self, at: Key, right: RangeId) -> Result<(), KvError> {
        let (view, basis) = self.view(std::slice::from_ref(&at)).await?;
        let command = RangeCommand::Split {
            version: view.descriptor().version,
            at,
            right,
        };
        self.propose(basis, command).await
    }

    /// Raises the floor of the range that has `at`.
    pub async fn raise_floor(&self, at: Key, floor: u64) -> Result<(), KvError> {
        let (view, basis) = self.view(std::slice::from_ref(&at)).await?;
        let version = view.descriptor().version;
        self.propose(basis, RangeCommand::RaiseFloor { version, floor })
            .await
    }

    async fn propose(&self, basis: Basis, command: RangeCommand) -> Result<(), KvError> {
        self.ask(|reply| Request::Propose {
            range: basis.range,
            term: basis.term,
            command,
            reply,
        })
        .await?
    }

    /// Has the range get these members, one step at a time, if this node leads
    /// it: to be repeated until `status` shows them.
    pub fn want_members(&self, range: RangeId, members: Vec<NodeId>) {
        let input = Input::Members { range, members };
        let _ = self.requests.try_send(Request::Tell(input));
    }

    /// Lets `to` lead the range, if this node does, as soon as `to` is up to date.
    /// Given up if that takes seconds.
    pub fn hand_over(&self, range: RangeId, to: NodeId) {
        let input = Input::Transfer { range, to };
        let _ = self.requests.try_send(Request::Tell(input));
    }

    /// Merges the range into the one on its left, if this node leads it and both
    /// have the same members.
    pub fn merge_left(&self, range: RangeId) {
        let _ = self
            .requests
            .try_send(Request::Tell(Input::MergeLeft { range }));
    }

    pub async fn status(&self) -> Result<Vec<RangeStatus>, KvError> {
        self.ask(Request::Status).await
    }
}

/// The range a view is of, and the leadership it was given in.
#[derive(Debug, Clone, Copy)]
pub struct Basis {
    range: RangeId,
    term: u64,
    version: u64,
}

impl Kv for MultiNode {
    type View = DiskView;
    type Basis = Basis;

    async fn view(&self, keys: &[Key]) -> Result<(DiskView, Basis), KvError> {
        let keys = keys.to_vec();
        let (view, term) = self.ask(|reply| Request::View { keys, reply }).await??;
        let basis = Basis {
            range: view.descriptor().range,
            term,
            version: view.descriptor().version,
        };
        Ok((view, basis))
    }

    async fn write(&self, basis: Basis, batch: WriteBatch) -> Result<(), KvError> {
        let version = basis.version;
        self.propose(basis, RangeCommand::Write { version, batch })
            .await
    }
}

struct Runner<T> {
    raft: MultiRaft,
    transport: T,
    next_id: u64,
    views: HashMap<u64, ViewRequest>,
    proposals: HashMap<u64, oneshot::Sender<Result<(), KvError>>>,
}

struct ViewRequest {
    range: RangeId,
    keys: Vec<Key>,
    reply: oneshot::Sender<Result<(DiskView, u64), KvError>>,
}

impl<T: Transport> Runner<T> {
    fn new(raft: MultiRaft, transport: T) -> Self {
        Self {
            raft,
            transport,
            next_id: 0,
            views: HashMap::new(),
            proposals: HashMap::new(),
        }
    }

    fn run(mut self, inbox: Receiver<Request>) -> Result<()> {
        let mut ticked = Instant::now();
        loop {
            let mut inputs = Vec::new();
            let wait = (ticked + TICK).saturating_duration_since(Instant::now());
            match inbox.recv_timeout(wait) {
                Ok(first) => {
                    for request in std::iter::once(first).chain(inbox.try_iter().take(INBOX)) {
                        if !self.take(request, &mut inputs) {
                            return Ok(());
                        }
                    }
                }
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => return Ok(()),
            }
            // After a stall (a slow disk), what arrived meanwhile is handled in
            // the round that the time passes in, before any timer.
            let ticks = (ticked.elapsed().as_millis() / TICK.as_millis()) as u64;
            ticked += TICK * ticks as u32;
            if ticks == 0 && inputs.is_empty() {
                continue;
            }
            for output in self.raft.step(ticks, inputs)? {
                self.give(output);
            }
        }
    }

    /// Whether to go on.
    fn take(&mut self, request: Request, inputs: &mut Vec<Input>) -> bool {
        match request {
            Request::Stop => return false,
            Request::Tell(input) => inputs.push(input),
            Request::Messages(messages) => {
                let here = messages.into_iter().filter(|m| m.to == self.raft.id);
                inputs.extend(here.map(Input::Message));
            }
            Request::Status(reply) => {
                let status = self.raft.ranges.iter().map(|(range, r)| {
                    let (members, settled) = self.raft.members_of(*range);
                    RangeStatus {
                        descriptor: r.disk.descriptor(),
                        leads: r.core.role == crate::raft::Role::Leader,
                        applied: r.applied,
                        members,
                        settled,
                    }
                });
                let _ = reply.send(status.collect());
            }
            Request::View { keys, reply } => match self.raft.range_of(&keys) {
                Some(range) => {
                    let id = self.id();
                    self.views.insert(id, ViewRequest { range, keys, reply });
                    inputs.push(Input::Read { id, range });
                }
                None => {
                    let _ = reply.send(Err(KvError::RangeChanged));
                }
            },
            Request::Propose {
                range,
                term,
                command,
                reply,
            } => {
                let id = self.id();
                self.proposals.insert(id, reply);
                inputs.push(Input::Propose {
                    id,
                    range,
                    term,
                    command,
                });
            }
        }
        true
    }

    fn id(&mut self) -> u64 {
        self.next_id += 1;
        self.next_id
    }

    fn give(&mut self, output: Output) {
        match output {
            Output::Send(message) => self.transport.send(message),
            Output::Read { id, result } => {
                let Some(ViewRequest { range, keys, reply }) = self.views.remove(&id) else {
                    return;
                };
                // A split can have been applied since the request came.
                let answer = result.map_err(KvError::NotLeader).and_then(|term| {
                    let view = self.raft.view_in(range, term);
                    let view = view.ok_or(KvError::NotLeader(None))?;
                    let bounds = &view.descriptor().bounds;
                    if keys.iter().all(|key| bounds.contains(key)) {
                        Ok((view, term))
                    } else {
                        Err(KvError::RangeChanged)
                    }
                });
                let _ = reply.send(answer);
            }
            Output::Proposed { id, result } => {
                if let Some(reply) = self.proposals.remove(&id) {
                    let _ = reply.send(result.map_err(|refusal| match refusal {
                        Refusal::RangeChanged => KvError::RangeChanged,
                        Refusal::Raft(Rejection::NotLeader(hint)) => KvError::NotLeader(hint),
                        Refusal::Raft(Rejection::Lost(_)) => KvError::Unknown,
                    }));
                }
            }
        }
    }
}

/// Messages over HTTP: POST `<url of the node>/raft/ranges`, with all messages
/// that wait for a node in one request, one request to a node at a time. Each
/// request says where its sender is reached, as not every node that gets
/// messages knows who sends them.
#[derive(Clone)]
pub struct HttpTransport {
    client: reqwest::Client,
    /// The URL of this node.
    own: String,
    nodes: Arc<RwLock<HashMap<NodeId, Outbox>>>,
}

struct Outbox {
    url: String,
    messages: mpsc::Sender<RangeMessage>,
}

impl HttpTransport {
    /// `client` authenticates both ends.
    pub fn new(client: reqwest::Client, own: String) -> Self {
        Self {
            client,
            own,
            nodes: Default::default(),
        }
    }

    /// A node is there now, also one that is new. Must be called in a runtime.
    pub fn set_url(&self, node: NodeId, url: String) {
        let mut nodes = self.nodes.write().expect("Lock poisoned");
        if nodes.get(&node).is_some_and(|o| o.url == url) {
            return;
        }
        let messages = self.outbox(format!("{url}/raft/ranges"));
        nodes.insert(node, Outbox { url, messages });
    }

    fn outbox(&self, url: String) -> mpsc::Sender<RangeMessage> {
        let (tx, mut rx) = mpsc::channel(OUTBOX);
        let (client, own) = (self.client.clone(), self.own.clone());
        tokio::spawn(async move {
            let mut messages = Vec::new();
            while rx.recv_many(&mut messages, BATCH).await > 0 {
                let body = match encode_messages(&own, &messages) {
                    Ok(body) => body,
                    Err(e) => {
                        tracing::error!("Raft messages cannot be encoded: {:#}", e);
                        messages.clear();
                        continue;
                    }
                };
                messages.clear();
                let request = client.post(&url).timeout(SEND_TIMEOUT).body(body);
                let sent = request.send().await.and_then(|r| r.error_for_status());
                if let Err(e) = sent {
                    tracing::debug!("Raft messages to {} are lost: {}", url, e);
                }
            }
        });
        tx
    }
}

impl Transport for HttpTransport {
    fn send(&self, message: RangeMessage) {
        let nodes = self.nodes.read().expect("Lock poisoned");
        if let Some(node) = nodes.get(&message.to) {
            let _ = node.messages.try_send(message);
        }
    }
}

fn encode_messages(own: &str, messages: &[RangeMessage]) -> Result<Vec<u8>> {
    Ok(postcard::to_stdvec(&(own, messages))?)
}

/// The URL of the sender and the messages in the body of a POST to
/// `/raft/ranges`.
pub fn decode_messages(body: &[u8]) -> Result<(String, Vec<RangeMessage>)> {
    postcard::from_bytes(body).context("Raft messages")
}

#[cfg(test)]
mod tests;
