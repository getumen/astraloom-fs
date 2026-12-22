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
//! counts twice.

use super::bucket::{close, end, is_open, occupied, visit, Closed};
use super::change::{change, Change, Changed};
use super::rename::{drop_decision, finish, moving, place, prepare, Moving, Prepared};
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
        id: RequestId,
    },
    Occupied {
        prefix: String,
        marker: String,
        from: Key,
    },
    Visit {
        path: String,
    },
    End {
        marker: String,
        id: RequestId,
        object: Option<String>,
    },
    /// Aborts a write that was staged before `before_ms`.
    AbortOld {
        path: String,
        writer_id: String,
        before_ms: u64,
    },
    Expire {
        path: String,
    },
}

/// What came of a step, by kind of step.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Done {
    Nothing,
    Answer(Answer),
    /// `Get`: a rename holds the file, which may be at the other path already.
    Locked,
    File(Option<Box<FileMetadata>>),
    /// And where the range ends, if others follow.
    Files(Vec<FileMetadata>, Option<Key>),
    Yes(bool),
    Changed(Changed),
    Prepared(Prepared),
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
            Step::List { from, .. } | Step::Occupied { from, .. } => from.clone(),
            Step::Request { path, .. }
            | Step::Get { path }
            | Step::Change { path, .. }
            | Step::DropDecision { path, .. }
            | Step::Visit { path }
            | Step::AbortOld { path, .. }
            | Step::Expire { path } => path_key(path),
            Step::Prepare { from, .. } | Step::Moving { from, .. } | Step::Finish { from, .. } => {
                path_key(from)
            }
            Step::Place { moving, .. } => path_key(&moving.to),
            Step::IsOpen { marker } | Step::Close { marker, .. } | Step::End { marker, .. } => {
                path_key(marker)
            }
        }
    }

    fn reads_only(&self) -> bool {
        matches!(
            self,
            Step::Get { .. }
                | Step::List { .. }
                | Step::Moving { .. }
                | Step::IsOpen { .. }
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
            Step::Get { path } if reader.locked(&path)? => read(Done::Locked),
            Step::Get { path } => read(Done::File(reader.file(&path)?.map(Box::new))),
            Step::List {
                prefix,
                after,
                limit,
                ..
            } => {
                let files = reader.list(&prefix, &after, limit)?;
                read(Done::Files(files, next(view, &prefix)))
            }
            Step::Change { path, change: own } => {
                let (batch, done) = change(view, &path, own, now_ms)?;
                Ok((batch, Done::Changed(done)))
            }
            Step::Prepare { from, to, id } => {
                let (batch, prepared) = prepare(view, &from, &to, &id)?;
                Ok((batch, Done::Prepared(prepared)))
            }
            Step::Moving { from, id } => {
                read(Done::Moving(moving(view, &from, &id)?.map(Box::new)))
            }
            Step::Place { from, id, moving } => {
                let (batch, decided) = place(view, &from, &id, &moving, now_ms)?;
                Ok((batch, Done::Answer(decided)))
            }
            Step::Finish { from, id, decided } => {
                let (batch, answer) = finish(view, &from, &id, &decided)?;
                Ok((batch, Done::Answer(answer)))
            }
            Step::DropDecision { path, id } => Ok((drop_decision(&path, &id), Done::Nothing)),
            Step::IsOpen { marker } => read(Done::Yes(is_open(view, &marker)?)),
            Step::Close { marker, prefix, id } => {
                let (batch, closed) = close(view, &marker, &prefix, &id)?;
                Ok((batch, Done::Closed(closed)))
            }
            Step::Occupied {
                prefix,
                marker,
                from,
            } => {
                let found = occupied(view, &prefix, &marker, &from)?;
                read(Done::Path(found, next(view, &prefix)))
            }
            Step::Visit { path } => {
                let (batch, object) = visit(view, &path, now_ms)?;
                Ok((batch, Done::Yes(object)))
            }
            Step::End { marker, id, object } => {
                let (batch, answer) = end(view, &marker, &id, object.as_deref(), now_ms)?;
                Ok((batch, Done::Answer(answer)))
            }
            Step::AbortOld {
                path,
                writer_id,
                before_ms,
            } => {
                let mut batch = WriteBatch::default();
                if let Some(write) = reader.staged(&path, &writer_id)? {
                    if write.created_at_ms < before_ms {
                        batch.delete(staged_key(&write));
                        discard(&mut batch, &write, None, now_ms)?;
                    }
                }
                Ok((batch, Done::Nothing))
            }
            Step::Expire { path } => Ok((expire(view, &path)?, Done::Nothing)),
        }
    }
}

/// Does steps, somewhere.
pub trait Steps: Send + Sync {
    fn run(&self, step: Step) -> impl Future<Output = std::result::Result<Done, KvError>> + Send;
}

/// Does the steps whose range this node leads.
pub struct Local<S> {
    pub kv: Arc<S>,
    pub latches: Latches,
}

impl<S> Clone for Local<S> {
    fn clone(&self) -> Self {
        Local {
            kv: self.kv.clone(),
            latches: self.latches.clone(),
        }
    }
}

impl<S: Kv> Local<S> {
    pub fn new(kv: Arc<S>) -> Self {
        Local {
            kv,
            latches: Latches::default(),
        }
    }
}

impl<S: Kv> Steps for Local<S> {
    async fn run(&self, step: Step) -> std::result::Result<Done, KvError> {
        let key = step.key();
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
    /// The other nodes.
    pub others: Vec<NodeId>,
    pub peers: P,
    /// How long to look for a leader.
    pub patience: Duration,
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
            let known = self.others.iter().chain([&self.me]);
            let hint = match &error {
                KvError::NotLeader(Some(hint)) => hint.parse().ok(),
                _ => None,
            };
            let hint = known.copied().find(|n| Some(*n) == hint && *n != to);
            asked += 1;
            to = hint.unwrap_or_else(|| match asked % (self.others.len() + 1) {
                0 => self.me,
                i => self.others[i - 1],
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

#[cfg(test)]
mod tests;
