//! Renaming a file, also from one range to another
//! (formal/tla/RenameLock.tla). Every step is one batch about one path:
//!
//! 1. `prepare` locks the source, and records what moves where;
//! 2. `place` takes the file in at the destination or refuses it, and records
//!    that decision: this is the moment at which the file is renamed or not;
//! 3. `finish` does at the source what was decided, unlocks it, and records
//!    the answer to the client.
//!
//! Whoever finds a lock goes on with 2 and 3 (`resolve`), so nothing depends
//! on the node that began. A decision is kept until the source is unlocked.

use super::step::{Done, Step, Steps};
use super::*;

/// What a lock says: the version `file` moves to the path `to`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Moving {
    pub to: String,
    pub file: FileMetadata,
}

/// A decision, at the destination, and the source to ask whether it is still
/// needed.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Decision {
    pub from: String,
    pub answer: Answer,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Prepared {
    /// There is nothing to do.
    Answered(Answer),
    /// The source is locked for this request.
    Locked(Box<Moving>),
}

pub const DESTINATION_EXISTS: &str = "Destination file already exists";

/// An attempt of the request `id` to rename `from` to `to`, at `from`.
pub fn prepare(
    view: &impl View,
    from: &str,
    to: &str,
    id: &RequestId,
) -> Result<(WriteBatch, Prepared)> {
    let reader = Reader(view);
    let answered = |answer| Ok((WriteBatch::default(), Prepared::Answered(answer)));
    if let Err(e) = check_path(from).and(check_path(to)) {
        return answered(Err(e));
    }
    if let Some(answer) = reader.record::<Answer>(&id.key(from))? {
        return answered(answer);
    }
    // Before the floor: what is begun must end.
    if let Some(moving) = moving(view, from, id)? {
        return Ok((WriteBatch::default(), Prepared::Locked(Box::new(moving))));
    }
    if let Some(refusal) = below_floor(view, id) {
        return answered(Err(refusal));
    }
    let mut batch = WriteBatch::default();
    let refusal = match reader.file(from)? {
        None => format!("Source file not found: {from}"),
        Some(_) if from == to => DESTINATION_EXISTS.to_string(),
        // For now only: what holds it is ended, and the request comes again.
        Some(_) if reader.held(from)? => return answered(Err(PATH_LOCKED_ERROR.to_string())),
        Some(file) => {
            let to = to.to_string();
            let moving = Moving { to, file };
            put_record(&mut batch, id.key_as(from, kind::LOCK), &moving)?;
            return Ok((batch, Prepared::Locked(Box::new(moving))));
        }
    };
    let answer = Err(refusal);
    put_record(&mut batch, id.key(from), &answer)?;
    Ok((batch, Prepared::Answered(answer)))
}

/// What the request `id` moves away from `from`, if it holds the lock.
pub fn moving(view: &impl View, from: &str, id: &RequestId) -> Result<Option<Moving>> {
    Reader(view).record(&id.key_as(from, kind::LOCK))
}

/// Decides the rename `id`, at the destination. Repeats get the decision.
pub fn place(
    view: &impl View,
    from: &str,
    id: &RequestId,
    moving: &Moving,
    now_ms: u64,
) -> Result<(WriteBatch, Answer)> {
    let reader = Reader(view);
    let to = &moving.to;
    let at = id.key_as(to, kind::DECISION);
    if let Some(decision) = reader.record::<Decision>(&at)? {
        return Ok((WriteBatch::default(), decision.answer));
    }
    // There may have been a decision only if the source is unlocked by now,
    // and then nobody acts on this.
    if let Some(refusal) = below_floor(view, id) {
        return Ok((WriteBatch::default(), Err(refusal)));
    }
    let mut batch = WriteBatch::default();
    let answer = if reader.file(to)?.is_some() {
        Err(DESTINATION_EXISTS.to_string())
    } else {
        let mut file = moving.file.clone();
        file.path = to.clone();
        file.generation = reader.next_generation(to, now_ms)?;
        batch.put(key(to, kind::FILE, b""), file.encode_to_vec());
        Ok(Reply::Version(Box::new(file)))
    };
    let from = from.to_string();
    let decision = Decision { from, answer };
    put_record(&mut batch, at, &decision)?;
    Ok((batch, decision.answer))
}

/// Ends the rename `id` at the source as was decided, and gives the answer to
/// the client. If it has ended before, that is the answer it got then.
pub fn finish(
    view: &impl View,
    from: &str,
    id: &RequestId,
    decided: &Answer,
) -> Result<(WriteBatch, Answer)> {
    let mut batch = WriteBatch::default();
    let Some(moving) = moving(view, from, id)? else {
        let recorded = Reader(view).record(&id.key(from))?;
        return Ok((batch, recorded.unwrap_or_else(|| decided.clone())));
    };
    if decided.is_ok() {
        remove(&mut batch, &moving.file)?;
    }
    batch.delete(id.key_as(from, kind::LOCK));
    put_record(&mut batch, id.key(from), decided)?;
    Ok((batch, decided.clone()))
}

/// The decisions at `path` that the floor has reached. Each may go once its
/// rename does not hold the lock of the source any more (`moving`), which
/// then never comes back.
pub fn old_decisions(view: &impl View, path: &str) -> Result<Vec<(RequestId, Decision)>> {
    let first = key(path, kind::DECISION, b"");
    let mut old = Vec::new();
    for (at, value) in view.scan(&first, Some(&end_of(&first)), usize::MAX)? {
        let id = RequestId::of(&at[first.len()..])?;
        if id.stamp <= view.floor() {
            let decision = postcard::from_bytes(&value).context("Corrupted decision")?;
            old.push((id, decision));
        }
    }
    Ok(old)
}

pub fn drop_decision(path: &str, id: &RequestId) -> WriteBatch {
    let mut batch = WriteBatch::default();
    batch.delete(id.key_as(path, kind::DECISION));
    batch
}

/// Runs an attempt of a client's rename.
pub async fn rename(
    steps: &impl Steps,
    from: &str,
    to: &str,
    id: &RequestId,
) -> std::result::Result<Answer, KvError> {
    let prepare = Step::Prepare {
        from: from.to_string(),
        to: to.to_string(),
        id: id.clone(),
    };
    let prepared = free(steps, prepare, |done| match done {
        Done::Prepared(Prepared::Answered(Err(e))) => Ok(Err(e)),
        Done::Prepared(prepared) => Ok(Ok(prepared)),
        other => Err(step::unexpected(other)),
    });
    match prepared.await? {
        Err(e) => Ok(Err(e)),
        Ok(Prepared::Answered(answer)) => Ok(answer),
        Ok(Prepared::Locked(moving)) => resolve(steps, from, id, moving).await,
    }
}

/// Ends a rename whose lock was found at `from`, whoever began it.
pub async fn resolve(
    steps: &impl Steps,
    from: &str,
    id: &RequestId,
    moving: Box<Moving>,
) -> std::result::Result<Answer, KvError> {
    let (from, id) = (from.to_string(), id.clone());
    let place = Step::Place {
        from: from.clone(),
        id: id.clone(),
        moving,
    };
    let decided = step::answer(steps.run(place).await?)?;
    step::answer(steps.run(Step::Finish { from, id, decided }).await?)
}

#[cfg(test)]
mod conformance;
