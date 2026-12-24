//! Deleting a bucket whose objects are in many ranges
//! (formal/tla/BucketClose.tla). A bucket is there while the file that is its
//! marker is. Every step is about one path:
//!
//! 1. `close` marks the bucket as closing, or joins a deletion that has begun;
//! 2. `visit` aborts the staged writes of a path, or finds an object there;
//! 3. `end` deletes the marker if no path had an object, or opens the bucket.
//!
//! For this to be safe, a writer must ask whether the bucket is open
//! (`is_open`) **after** it has staged its write and before it publishes it.
//! If it was open, the deletion began later, and its visit finds the write.
//!
//! A deletion that stops half way leaves the bucket closing, which refuses
//! writes, until `delete` is called again or the marker is swept (sweep.rs).

use super::checks::NOT_EMPTY;
use super::step::{Done, Step, Steps};
use super::*;

pub const NO_SUCH_BUCKET: &str = "File not found";

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Closed {
    /// There is nothing to do.
    Answered(Answer),
    /// The bucket is closing, by the request with this id.
    Closing(RequestId),
}

/// Whether a write to the bucket may be published.
pub fn is_open(view: &impl View, marker: &str) -> Result<bool> {
    Ok(Reader(view).file(marker)?.is_some() && closing(view, marker)?.is_none())
}

/// What a deletion that is under way has to know to be ended.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Closing {
    pub prefix: String,
    pub with: Vec<String>,
}

/// The request that is deleting the bucket, and what it deletes.
pub fn closing(view: &impl View, marker: &str) -> Result<Option<(RequestId, Closing)>> {
    let first = key(marker, kind::CLOSING, b"");
    let Some((at, value)) = view.scan(&first, Some(&end_of(&first)), 1)?.pop() else {
        return Ok(None);
    };
    let id = RequestId::of(&at[first.len()..])?;
    let closing = postcard::from_bytes(&value).context("Corrupted closing")?;
    Ok(Some((id, closing)))
}

pub fn close(
    view: &impl View,
    marker: &str,
    closing_as: &Closing,
    id: &RequestId,
) -> Result<(WriteBatch, Closed)> {
    let reader = Reader(view);
    let mut batch = WriteBatch::default();
    if let Some(answer) = reader.record::<Answer>(&id.key(marker))? {
        return Ok((batch, Closed::Answered(answer)));
    }
    if let Some((other, _)) = closing(view, marker)? {
        return Ok((batch, Closed::Closing(other)));
    }
    if let Some(refusal) = below_floor(view, id) {
        return Ok((batch, Closed::Answered(Err(refusal))));
    }
    let refusal = if reader.file(marker)?.is_none() {
        NO_SUCH_BUCKET
    } else if reader.held(marker)? {
        PATH_LOCKED_ERROR
    } else {
        put_record(&mut batch, id.key_as(marker, kind::CLOSING), closing_as)?;
        return Ok((batch, Closed::Closing(id.clone())));
    };
    let answer = Err(refusal.to_string());
    put_record(&mut batch, id.key(marker), &answer)?;
    Ok((batch, Closed::Answered(answer)))
}

/// Aborts what is staged at `path` of a closing bucket. Or, if an object is
/// there, does nothing and gives true.
pub fn visit(view: &impl View, path: &str, now_ms: u64) -> Result<(WriteBatch, bool)> {
    let reader = Reader(view);
    let mut batch = WriteBatch::default();
    if reader.file(path)?.is_some() {
        return Ok((batch, true));
    }
    for write in reader.all_staged(path, "")? {
        batch.delete(staged_key(&write));
        discard(&mut batch, &write, None, now_ms)?;
    }
    Ok((batch, false))
}

/// Ends the deletion `id`: deletes the marker, or opens the bucket again if an
/// object was found. If it has ended before, the answer is the one it had.
pub fn end(
    view: &impl View,
    marker: &str,
    id: &RequestId,
    object: Option<&str>,
    now_ms: u64,
) -> Result<(WriteBatch, Answer)> {
    let reader = Reader(view);
    let mut batch = WriteBatch::default();
    if closing(view, marker)?.is_none_or(|(current, _)| current != *id) {
        let recorded = reader.record::<Answer>(&id.key(marker))?;
        let unknown = || Err(format!("{STALE_REQUEST}: the deletion has ended before"));
        return Ok((batch, recorded.unwrap_or_else(unknown)));
    }
    let answer = match object {
        Some(object) => Err(format!("{NOT_EMPTY}: {object} exists")),
        None => {
            let file = reader.file(marker)?.context("a closing bucket")?;
            remove(&mut batch, &file)?;
            keep(&mut batch, &file, now_ms)?;
            Ok(Reply::Done)
        }
    };
    batch.delete(id.key_as(marker, kind::CLOSING));
    put_record(&mut batch, id.key(marker), &answer)?;
    Ok((batch, answer))
}

/// The first path of the view that begins with `prefix`, is none of `except`, is
/// at or after the key `from`, and has an object or a staged write.
pub fn occupied(
    view: &impl View,
    prefix: &str,
    except: &[String],
    from: &[u8],
) -> Result<Option<String>> {
    let mut from = from.to_vec();
    while let Some((found, _)) = view.scan(&from, None, 1)?.pop() {
        if !found.starts_with(prefix.as_bytes()) {
            break;
        }
        let zero = found.iter().position(|b| *b == 0).context("a bad key")?;
        let path = std::str::from_utf8(&found[..zero]).context("a bad path")?;
        let there = Reader(view).file(path)?.is_some() || Reader(view).has(path, kind::STAGED)?;
        if there && !except.iter().any(|e| e == path) {
            return Ok(Some(path.to_string()));
        }
        from = end_of(&path_key(path));
    }
    Ok(None)
}

/// Deletes the bucket with the marker `marker`, whose objects' paths begin with
/// `prefix`, if there are none. Ends a deletion that was left half way.
///
/// The files `with` belong to the bucket and are no objects. They are deleted
/// before the marker, so that a new bucket never has those of an old one. Only
/// if the bucket is opened again at that very moment, by another deletion that
/// had found an object, can it lose them.
pub async fn delete(
    steps: &impl Steps,
    marker: &str,
    prefix: &str,
    with: &[String],
    id: RequestId,
) -> std::result::Result<Answer, KvError> {
    let close = Step::Close {
        marker: marker.to_string(),
        prefix: prefix.to_string(),
        with: with.to_vec(),
        id,
    };
    match steps.run(close).await? {
        Done::Closed(Closed::Answered(answer)) => Ok(answer),
        Done::Closed(Closed::Closing(id)) => resume(steps, marker, prefix, with, id).await,
        other => Err(step::unexpected(other)),
    }
}

/// Goes on with the deletion `id`, whoever began it.
pub async fn resume(
    steps: &impl Steps,
    marker: &str,
    prefix: &str,
    with: &[String],
    id: RequestId,
) -> std::result::Result<Answer, KvError> {
    let mut except = with.to_vec();
    except.push(marker.to_string());
    let mut from = prefix.as_bytes().to_vec();
    let mut object = None;
    while object.is_none() {
        let occupied = Step::Occupied {
            prefix: prefix.to_string(),
            except: except.clone(),
            from,
        };
        let path = match steps.run(occupied).await? {
            Done::Path(Some(path), _) => path,
            Done::Path(None, Some(end)) => {
                from = end;
                continue;
            }
            Done::Path(None, None) => break,
            other => return Err(step::unexpected(other)),
        };
        from = end_of(&path_key(&path));
        match steps.run(Step::Visit { path: path.clone() }).await? {
            Done::Yes(false) => {}
            Done::Yes(true) => object = Some(path),
            other => return Err(step::unexpected(other)),
        }
    }
    if object.is_none() {
        for path in with {
            // Again with every attempt, and nothing if it is gone.
            steps.run(Step::Remove { path: path.clone() }).await?;
        }
    }
    let marker = marker.to_string();
    step::answer(steps.run(Step::End { marker, id, object }).await?)
}

#[cfg(test)]
mod conformance;
