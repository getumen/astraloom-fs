//! Steps: the work that is about one path (or reads one range), and so is done
//! by one leader, wherever the request came in.
//!
//! What takes several steps, such as a rename between two ranges, is written
//! against `Steps`, and so works from every node. `Local` does the steps whose
//! range this node leads. `Router` finds the leader.
//!
//! **Every step can be repeated.** If the outcome is unknown, because the
//! leader was replaced or the network failed, the same step is sent again:
//! the requests of clients have a record of their answer, and the others look
//! at the state first and do nothing if it is done. Two of them lose something
//! when they are repeated, which is harmless: `Change::Copied` then does not
//! say which copy was replaced, which stays on its server, and `Change::Read`
//! counts twice. A step by whose answer something is deleted has a record, or
//! deletes it in the same write (`Op::Encode`).

use super::bucket::{close, end, is_open, occupied, visit, Closed, Closing};
use super::change::{change, Change, Changed};
use super::contacts::Contacts;
use super::placement::{alive, drain, forget, nodes, Node, Nodes, NODES};
use super::rename::{
    decided, drop_decision, finish, moving, place, prepare, Moving, Placed, Prepared,
};
use super::*;
use raftstore::multi::NodeId;
use std::future::Future;
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Step {
    /// An attempt of a client's request.
    Request {
        path: String,
        id: RequestId,
        op: Op,
    },
    Get {
        path: String,
    },
    /// A staged write.
    Staged {
        path: String,
        writer_id: String,
    },
    /// The staged writes whose paths and ids begin with these, from the key
    /// `from` on, that are in its range.
    ListStaged {
        prefix: String,
        writer_prefix: String,
        from: Key,
    },
    /// The files with `prefix`, after `after`, from the key `from` on, that
    /// are in the range of `from`.
    List {
        prefix: String,
        after: String,
        from: Key,
        limit: usize,
    },
    Change {
        path: String,
        change: Change,
    },
    /// The steps of a rename (rename.rs).
    Prepare {
        from: String,
        to: String,
        id: RequestId,
    },
    Moving {
        from: String,
        id: RequestId,
    },
    Place {
        from: String,
        id: RequestId,
        moving: Box<Moving>,
        undecided: Option<RequestId>,
    },
    Decided {
        to: String,
        id: RequestId,
    },
    Finish {
        from: String,
        id: RequestId,
        decided: Answer,
    },
    DropDecision {
        path: String,
        id: RequestId,
    },
    /// The steps of deleting a bucket (bucket.rs).
    IsOpen {
        marker: String,
    },
    Close {
        marker: String,
        prefix: String,
        with: Vec<String>,
        id: RequestId,
    },
    Occupied {
        prefix: String,
        except: Vec<String>,
        from: Key,
    },
    Visit {
        path: String,
    },
    /// Deletes a file that belongs to a closing bucket.
    Remove {
        path: String,
    },
    End {
        marker: String,
        id: RequestId,
        object: Option<String>,
    },
    /// Aborts a write that was staged or sealed before `before_ms`. With
    /// `prefix`, all whose ids begin with `writer_id`, if each of them was.
    AbortOld {
        path: String,
        writer_id: String,
        prefix: bool,
        before_ms: u64,
    },
    Expire {
        path: String,
    },
    /// The old versions of a path that are kept, and since when.
    Versions {
        path: String,
    },
    /// The old version is kept no longer: its blocks are garbage.
    Forget {
        path: String,
        generation: u64,
    },
    /// What a node says of itself (placement.rs).
    Alive(Node),
    Nodes,
    Drain {
        node: NodeId,
        draining: bool,
    },
    /// Takes a node off the list of the Masters, if it has said nothing for
    /// `dead_ms`.
    ForgetNode {
        node: NodeId,
        dead_ms: u64,
    },
}

/// What came of a step, by kind of step.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Done {
    Nothing,
    Answer(Answer),
    /// `Get`: this rename holds the file, which may be at the other path
    /// already.
    Locked(RequestId),
    /// `List`: this rename holds this file. To be ended first.
    Held(String, RequestId),
    File(Option<Box<FileMetadata>>),
    /// And where the range ends, if others follow.
    Files(Vec<FileMetadata>, Option<Key>),
    Yes(bool),
    Changed(Changed),
    Nodes(Option<Nodes>),
    Versions(Vec<Old>),
    Prepared(Prepared),
    Placed(Placed),
    Decided(Option<Answer>),
    Moving(Option<Box<Moving>>),
    Closed(Closed),
    /// And where the range ends, if others follow.
    Path(Option<String>, Option<Key>),
}

/// The end of a range is where a scan has to go on only if more keys with the
/// prefix can follow.
fn next(view: &impl View, prefix: &str) -> Option<Key> {
    view.end().filter(|end| end.starts_with(prefix.as_bytes()))
}

impl Step {
    /// The key whose range does this step. A step that writes holds its latch.
    pub fn key(&self) -> Key {
        match self {
            Step::List { from, .. }
            | Step::ListStaged { from, .. }
            | Step::Occupied { from, .. } => from.clone(),
            Step::Request { path, .. }
            | Step::Get { path }
            | Step::Change { path, .. }
            | Step::DropDecision { path, .. }
            | Step::Visit { path }
            | Step::Remove { path }
            | Step::Staged { path, .. }
            | Step::AbortOld { path, .. }
            | Step::Versions { path }
            | Step::Forget { path, .. }
            | Step::Expire { path } => path_key(path),
            Step::Prepare { from, .. } | Step::Moving { from, .. } | Step::Finish { from, .. } => {
                path_key(from)
            }
            Step::Place { moving, .. } => path_key(&moving.to),
            Step::Decided { to, .. } => path_key(to),
            Step::Alive(_) | Step::Nodes | Step::Drain { .. } | Step::ForgetNode { .. } => {
                path_key(NODES)
            }
            Step::IsOpen { marker } | Step::Close { marker, .. } | Step::End { marker, .. } => {
                path_key(marker)
            }
        }
    }

    fn reads_only(&self) -> bool {
        matches!(
            self,
            Step::Get { .. }
                | Step::Staged { .. }
                | Step::List { .. }
                | Step::ListStaged { .. }
                | Step::Moving { .. }
                | Step::Decided { .. }
                | Step::IsOpen { .. }
                | Step::Nodes
                | Step::Versions { .. }
                | Step::Occupied { .. }
        )
    }

    /// Does the step on a view of its range: the writes, and what came of it.
    pub fn evaluate(self, view: &impl View, now_ms: u64) -> Result<(WriteBatch, Done)> {
        let read = |done| Ok((WriteBatch::default(), done));
        let reader = Reader(view);
        match self {
            Step::Request { path, id, op } => {
                let (batch, answer) = evaluate(view, &path, &id, op, now_ms)?;
                Ok((batch, Done::Answer(answer)))
            }
            Step::Get { path } => read(match reader.lock(&path)? {
                Some(rename) => Done::Locked(rename),
                None => Done::File(reader.file(&path)?.map(Box::new)),
            }),
            Step::List {
                prefix,
                after,
                from,
                limit,
            } => {
                let files = reader.list_from(from, &prefix, &after, limit)?;
                for file in &files {
                    // It may show at the other path already.
                    if let Some(rename) = reader.lock(&file.path)? {
                        return read(Done::Held(file.path.clone(), rename));
                    }
                }
                read(Done::Files(files, next(view, &prefix)))
            }
            Step::Staged { path, writer_id } => {
                let write = reader.staged(&path, &writer_id)?;
                read(Done::File(write.map(Box::new)))
            }
            Step::ListStaged {
                prefix,
                writer_prefix,
                from,
            } => {
                let writes = reader.list_staged(from, &prefix, &writer_prefix)?;
                read(Done::Files(writes, next(view, &prefix)))
            }
            Step::Change { path, change: own } => {
                let (batch, done) = change(view, &path, own)?;
                Ok((batch, Done::Changed(done)))
            }
            Step::Prepare { from, to, id } => {
                let (batch, prepared) = prepare(view, &from, &to, &id)?;
                Ok((batch, Done::Prepared(prepared)))
            }
            Step::Moving { from, id } => {
                read(Done::Moving(moving(view, &from, &id)?.map(Box::new)))
            }
            Step::Place {
                from,
                id,
                moving,
                undecided,
            } => {
                let undecided = undecided.as_ref();
                let (batch, placed) = place(view, &from, &id, &moving, undecided, now_ms)?;
                Ok((batch, Done::Placed(placed)))
            }
            Step::Decided { to, id } => read(Done::Decided(decided(view, &to, &id)?)),
            Step::Finish { from, id, decided } => {
                let (batch, answer) = finish(view, &from, &id, &decided)?;
                Ok((batch, Done::Answer(answer)))
            }
            Step::DropDecision { path, id } => Ok((drop_decision(&path, &id), Done::Nothing)),
            Step::IsOpen { marker } => read(Done::Yes(is_open(view, &marker)?)),
            Step::Close {
                marker,
                prefix,
                with,
                id,
            } => {
                let (batch, closed) = close(view, &marker, &Closing { prefix, with }, &id)?;
                Ok((batch, Done::Closed(closed)))
            }
            Step::Occupied {
                prefix,
                except,
                from,
            } => {
                let found = occupied(view, &prefix, &except, &from)?;
                read(Done::Path(found, next(view, &prefix)))
            }
            Step::Visit { path } => {
                let (batch, object) = visit(view, &path, now_ms)?;
                Ok((batch, Done::Yes(object)))
            }
            Step::Remove { path } => {
                let (mut batch, object) = visit(view, &path, now_ms)?;
                if let (true, Some(file)) = (object, reader.file(&path)?) {
                    remove(&mut batch, &file)?;
                    keep(&mut batch, &file, now_ms)?;
                }
                Ok((batch, Done::Nothing))
            }
            Step::End { marker, id, object } => {
                let (batch, answer) = end(view, &marker, &id, object.as_deref(), now_ms)?;
                Ok((batch, Done::Answer(answer)))
            }
            Step::AbortOld {
                path,
                writer_id,
                prefix,
                before_ms,
            } => {
                let mut batch = WriteBatch::default();
                let writes = if prefix {
                    reader.all_staged(&path, &writer_id)?
                } else {
                    reader.staged(&path, &writer_id)?.into_iter().collect()
                };
                if writes.iter().all(|w| w.created_at_ms < before_ms) {
                    for write in writes {
                        batch.delete(staged_key(&write));
                        discard(&mut batch, &write, None, now_ms)?;
                    }
                }
                Ok((batch, Done::Nothing))
            }
            Step::Expire { path } => Ok((expire(view, &path)?, Done::Nothing)),
            Step::Versions { path } => read(Done::Versions(reader.old(&path)?)),
            Step::Forget { path, generation } => {
                let mut batch = WriteBatch::default();
                let at = old_key(&path, generation);
                if let Some(old) = reader.record::<Old>(&at)? {
                    batch.delete(at);
                    // Nobody has read it since then.
                    discard(&mut batch, &old.version, None, old.since_ms)?;
                }
                Ok((batch, Done::Nothing))
            }
            Step::Alive(node) => {
                let (batch, taken) = alive(view, node, now_ms)?;
                Ok((batch, Done::Yes(taken)))
            }
            Step::Nodes => read(Done::Nodes(nodes(view)?)),
            Step::Drain { node, draining } => {
                let (batch, known) = drain(view, node, draining)?;
                Ok((batch, Done::Yes(known)))
            }
            Step::ForgetNode { node, dead_ms } => {
                let (batch, done) = forget(view, node, dead_ms, now_ms)?;
                Ok((batch, Done::Yes(done)))
            }
        }
    }
}

/// Does steps, somewhere.
pub trait Steps: Send + Sync {
    fn run(&self, step: Step) -> impl Future<Output = std::result::Result<Done, KvError>> + Send;
}

/// Which keys the steps of this node are about: a sample since the last look.
#[derive(Default)]
pub struct Load(std::sync::Mutex<Sample>);

#[derive(Default)]
pub struct Sample {
    pub steps: usize,
    /// Of all steps, each with the same chance.
    pub keys: Vec<Key>,
}

impl Load {
    const KEYS: usize = 1_000;

    fn note(&self, key: &Key) {
        let mut sample = self.0.lock().expect("Mutex poisoned");
        sample.steps += 1;
        if sample.keys.len() < Self::KEYS {
            sample.keys.push(key.clone());
        } else {
            let at = rand::random::<usize>() % sample.steps;
            if at < Self::KEYS {
                sample.keys[at] = key.clone();
            }
        }
    }

    /// The sample, which begins again.
    pub fn take(&self) -> Sample {
        std::mem::take(&mut self.0.lock().expect("Mutex poisoned"))
    }
}

/// Does the steps whose range this node leads.
pub struct Local<S> {
    pub kv: Arc<S>,
    pub latches: Latches,
    pub load: Arc<Load>,
}

impl<S> Clone for Local<S> {
    fn clone(&self) -> Self {
        Local {
            kv: self.kv.clone(),
            latches: self.latches.clone(),
            load: self.load.clone(),
        }
    }
}

impl<S: Kv> Local<S> {
    pub fn new(kv: Arc<S>) -> Self {
        Local {
            kv,
            latches: Latches::default(),
            load: Default::default(),
        }
    }
}

impl<S: Kv> Steps for Local<S> {
    async fn run(&self, step: Step) -> std::result::Result<Done, KvError> {
        let key = step.key();
        self.load.note(&key);
        if step.reads_only() {
            let (view, _) = self.kv.view(&[key]).await?;
            let (_, done) = step.evaluate(&view, 0).map_err(failed)?;
            return Ok(done);
        }
        update(&self.kv, &self.latches, vec![key], move |view: &S::View| {
            step.evaluate(view, now_ms()?)
        })
        .await
    }
}

/// Hands a step to another node, which does it with its `Local`.
pub trait Peers: Send + Sync {
    fn send(
        &self,
        to: NodeId,
        step: &Step,
    ) -> impl Future<Output = std::result::Result<Done, KvError>> + Send;
}

/// Does a step at whichever node leads its range.
pub struct Router<S, P> {
    pub local: Local<S>,
    pub me: NodeId,
    pub contacts: Arc<Contacts>,
    pub peers: P,
    /// How long to look for a leader.
    pub patience: Duration,
}

/// The node that leads, if the error says so.
fn leads(error: &KvError) -> Option<NodeId> {
    match error {
        KvError::NotLeader(Some(hint)) => hint.parse().ok(),
        _ => None,
    }
}

impl<S: Kv, P: Peers> Steps for Router<S, P> {
    async fn run(&self, step: Step) -> std::result::Result<Done, KvError> {
        let deadline = Instant::now() + self.patience;
        let mut to = self.me;
        let mut asked = 0;
        loop {
            let done = if to == self.me {
                self.local.run(step.clone()).await
            } else {
                self.peers.send(to, &step).await
            };
            let error = match done {
                Err(e) => e,
                done => return done,
            };
            if Instant::now() >= deadline {
                return Err(error);
            }
            // Where the node says that the leader is, or the next one.
            let hint = leads(&error).filter(|leader| {
                *leader != to && (*leader == self.me || self.contacts.url(*leader).is_some())
            });
            let others = self.contacts.listed();
            asked += 1;
            to = hint.unwrap_or_else(|| match asked % (others.len() + 1) {
                0 => self.me,
                i => others[i - 1],
            });
            if hint.is_none() || asked > 2 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    }
}

/// The answer of a step that has one.
pub(super) fn answer(done: Done) -> std::result::Result<Answer, KvError> {
    match done {
        Done::Answer(answer) => Ok(answer),
        other => Err(unexpected(other)),
    }
}

pub(super) fn unexpected(done: Done) -> KvError {
    KvError::Other(format!("a step gave {done:?}"))
}

pub mod http;
#[cfg(test)]
mod tests;
