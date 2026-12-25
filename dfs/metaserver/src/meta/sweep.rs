//! What the leader of a range does for its files from time to time, a few
//! paths at a time:
//!
//! - it ends renames and deletions of buckets that were left half way;
//! - it deletes records that the floor has reached (`expire`), and decisions
//!   of renames whose source is unlocked;
//! - it aborts writes that nobody finished, and uploads in parts that nobody
//!   goes on with (formal/tla/UploadExpiry.tla);
//! - it discards old versions that need not be kept any longer;
//! - it gives back the garbage whose grace period is over, to be deleted from
//!   the ChunkServers and then reported as `Change::Collected`.
//!
//! All of it is safe to do at any time and by several nodes at once, as every
//! step is evaluated under the latch of its path. A step that fails, because
//! the range or its leader has changed, is left for the next time.

use super::checks::upload_of;
use super::step::{Done, Step, Steps};
use super::*;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy)]
pub struct Limits {
    /// How long a write, also a part of an upload, may take until it is finished.
    pub staged_ms: u64,
    /// How long an upload in parts stays after it was begun or got its last part.
    pub upload_ms: u64,
    /// How long versions that were replaced or deleted can be restored.
    pub keep_ms: u64,
    /// How long readers may still use the blocks of a version that is gone.
    pub garbage_ms: u64,
    /// Keys read at a time.
    pub keys: usize,
}

#[derive(Debug, Default, PartialEq)]
pub struct Swept {
    /// Discarded blocks whose copies can be deleted.
    pub garbage: Vec<Discarded>,
    /// Where to go on, or None at the end of the range.
    pub next: Option<Key>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Discarded {
    pub path: String,
    pub block_id: String,
    pub locations: Vec<String>,
}

/// What there is to do at one path.
#[derive(Default)]
pub(super) struct Todo {
    renames: Vec<RequestId>,
    closing: Option<(RequestId, bucket::Closing)>,
    decisions: Vec<(RequestId, String)>,
    /// `Step::AbortOld` of writes and uploads.
    pub(super) aborts: Vec<Step>,
    old: Vec<u64>,
    expire: bool,
}

/// Sweeps the paths whose keys come first from `from` on, in the range that
/// has `from`.
///
/// This node must lead that range. What there is to do can lead to others.
pub async fn sweep<S: Kv>(
    kv: &S,
    steps: &impl Steps,
    from: &[u8],
    limits: Limits,
) -> std::result::Result<Swept, KvError> {
    let now = now_ms().map_err(failed)?;
    let (view, _) = kv.view(&[from.to_vec()]).await?;
    let (paths, next) = paths(&view, from, limits.keys).map_err(failed)?;
    let mut swept = Swept {
        next,
        ..Default::default()
    };
    let mut todo = Vec::new();
    for path in paths {
        let found = look(&view, &path, now, limits, &mut swept.garbage).map_err(failed)?;
        todo.push((path, found));
    }
    // A view holds a snapshot of the database: not while waiting for others.
    drop(view);
    for (path, todo) in todo {
        if let Err(e) = work(steps, &path, todo).await {
            tracing::info!("Sweeping {path} is left for the next time: {e:?}");
        }
    }
    Ok(swept)
}

/// The paths of the first `limit` keys from `from` on, and where to go on:
/// after the last of them.
fn paths(view: &impl View, from: &[u8], limit: usize) -> Result<(Vec<String>, Option<Key>)> {
    let pairs = view.scan(from, None, limit)?;
    let more = pairs.len() == limit;
    let mut paths: Vec<String> = Vec::new();
    for (key, _) in pairs {
        let zero = key.iter().position(|b| *b == 0).context("a bad key")?;
        let path = std::str::from_utf8(&key[..zero]).context("a bad path")?;
        if paths.last().is_none_or(|last| last != path) {
            paths.push(path.to_string());
        }
    }
    let next = paths.last().filter(|_| more);
    let next = next.map(|last| end_of(&path_key(last)));
    Ok((paths, next))
}

pub(super) fn look(
    view: &impl View,
    path: &str,
    now: u64,
    limits: Limits,
    garbage: &mut Vec<Discarded>,
) -> Result<Todo> {
    let old = |since: u64, limit: u64| now.saturating_sub(since) > limit;
    let first = key(path, kind::GARBAGE, b"");
    for (at, value) in view.scan(&first, Some(&end_of(&first)), usize::MAX)? {
        let found: Garbage = postcard::from_bytes(&value).context("Bad garbage")?;
        if old(found.since_ms, limits.garbage_ms) {
            garbage.push(Discarded {
                path: path.to_string(),
                block_id: String::from_utf8(at[first.len()..].to_vec())?,
                locations: found.locations,
            });
        }
    }
    let first = key(path, kind::LOCK, b"");
    let locks = view.scan(&first, Some(&end_of(&first)), usize::MAX)?;
    let renames = locks
        .iter()
        .map(|(at, _)| RequestId::of(&at[first.len()..]));
    let kept = Reader(view).old(path)?.into_iter();
    let kept = kept.filter(|v| old(v.since_ms, limits.keep_ms));
    let decisions = rename::old_decisions(view, path)?.into_iter();
    Ok(Todo {
        renames: renames.collect::<Result<_>>()?,
        closing: bucket::closing(view, path)?,
        decisions: decisions.map(|(id, d)| (id, d.from)).collect(),
        aborts: aborts(view, path, now, limits)?,
        old: kept.map(|v| v.version.generation).collect(),
        expire: !expire(view, path)?.is_empty(),
    })
}

/// The writes of `path` that nobody finished in time, and the uploads that got
/// nothing for long. The parts of an upload that are finished stay with it,
/// however old: the client has been told that they are there.
fn aborts(view: &impl View, path: &str, now: u64, limits: Limits) -> Result<Vec<Step>> {
    let abort = |writer_id: &str, prefix: bool, limit: u64| Step::AbortOld {
        path: path.to_string(),
        writer_id: writer_id.to_string(),
        prefix,
        before_ms: now.saturating_sub(limit),
    };
    let old = |since: u64, limit: u64| now.saturating_sub(since) > limit;
    let writes = Reader(view).all_staged(path, "")?;
    let mut aborts = Vec::new();
    let mut uploads: BTreeMap<&str, u64> = BTreeMap::new();
    for write in &writes {
        let upload = upload_of(&write.writer_id);
        if let Some(upload) = upload {
            let last = uploads.entry(upload).or_default();
            *last = write.created_at_ms.max(*last);
        }
        let stays = upload.is_some() && write.sealed;
        if !stays && old(write.created_at_ms, limits.staged_ms) {
            aborts.push(abort(&write.writer_id, false, limits.staged_ms));
        }
    }
    for (upload, last) in uploads {
        if old(last, limits.upload_ms) {
            aborts.push(abort(upload, true, limits.upload_ms));
        }
    }
    Ok(aborts)
}

async fn work(steps: &impl Steps, path: &str, todo: Todo) -> std::result::Result<(), KvError> {
    let path = path.to_string();
    for id in todo.renames {
        if let Some(moving) = moving(steps, &path, &id).await? {
            let _ = rename::resolve(steps, &path, &id, moving).await?;
        }
    }
    if let Some((id, closing)) = todo.closing {
        let (prefix, with) = (&closing.prefix, &closing.with);
        let _ = bucket::resume(steps, &path, prefix, with, id).await?;
    }
    for (id, from) in todo.decisions {
        if moving(steps, &from, &id).await?.is_none() {
            let path = path.clone();
            steps.run(Step::DropDecision { path, id }).await?;
        }
    }
    for abort in todo.aborts {
        steps.run(abort).await?;
    }
    for generation in todo.old {
        let path = path.clone();
        steps.run(Step::Forget { path, generation }).await?;
    }
    if todo.expire {
        steps.run(Step::Expire { path }).await?;
    }
    Ok(())
}

async fn moving(
    steps: &impl Steps,
    from: &str,
    id: &RequestId,
) -> std::result::Result<Option<Box<rename::Moving>>, KvError> {
    let (from, id) = (from.to_string(), id.clone());
    match steps.run(Step::Moving { from, id }).await? {
        Done::Moving(moving) => Ok(moving),
        other => Err(step::unexpected(other)),
    }
}
