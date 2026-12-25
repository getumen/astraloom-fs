//! The metadata of files on a key-value store (docs/multi_raft.md).
//!
//! Here are staging a write, allocating its blocks, publishing
//! it, also as one version of several parts, aborting it, changing a file's
//! attributes, deleting it, and renaming it (rename.rs), deleting a bucket
//! (bucket.rs), what a leader changes by itself (change.rs), and what it does
//! from time to time (sweep.rs). Each of these is made of steps about one path
//! (step.rs), which are done by the node that leads its range.
//!
//! Everything about a path is under keys that begin with the path, so it
//! stays in one range. A request names one path, holds the latch of all its
//! keys, and is evaluated by the leader of the range: a function of a view
//! gives the writes and the answer. The answer is stored with the writes, and
//! an attempt that comes later gets it. Answers go when the floor of the range
//! reaches the stamps of their requests, and an attempt that is not above the
//! floor and has no answer is refused. No clock needs to be right for this
//! (formal/tla/RequestRecord.tla).

use crate::dfs::{BlockInfo, BlockReport, ComposeFileRequest, FileMetadata, WritePrecondition};
use anyhow::{Context as _, Result};
use checks::{
    check_precondition, fill_reports, reports_every_block, BAD_BLOCK_REPORTS, INVALID_PART,
    MAX_BLOCKS, NO_SUCH_UPLOAD, PATH_LOCKED_ERROR, PRECONDITION_FAILED, STALE_REQUEST,
    TOO_MANY_BLOCKS,
};
use prost::Message;
use raftstore::kv::{update, Key, Kv, KvError, Latches, View, WriteBatch};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// What a key under a path is.
mod kind {
    pub const CLOSING: u8 = b'b';
    pub const DECISION: u8 = b'c';
    pub const DONE: u8 = b'd';
    pub const FILE: u8 = b'f';
    pub const GARBAGE: u8 = b'g';
    pub const LOCK: u8 = b't';
    pub const MASTERS: u8 = b'm';
    pub const NODE: u8 = b'n';
    pub const OLD: u8 = b'o';
    pub const PUBLISHED: u8 = b'p';
    pub const STAGED: u8 = b'w';
    pub const GRAVE: u8 = b'x';
}

/// The prefix of all keys of `path`, which is also the name of their latch.
pub fn path_key(path: &str) -> Key {
    [path.as_bytes(), &[0]].concat()
}

fn key(path: &str, kind: u8, rest: &[u8]) -> Key {
    [path.as_bytes(), &[0, kind], rest].concat()
}

/// The end of the keys that begin with `prefix`, whose last byte is not 255.
fn end_of(prefix: &[u8]) -> Key {
    let mut end = prefix.to_vec();
    *end.last_mut().expect("a prefix is not empty") += 1;
    end
}

/// One request of a client: every attempt of it has the same.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestId {
    pub client: String,
    /// Higher than those of the client's earlier requests, and otherwise the
    /// time in milliseconds by the client's clock.
    pub stamp: u64,
}

impl RequestId {
    fn key(&self, path: &str) -> Key {
        self.key_as(path, kind::DONE)
    }

    /// The request in the end of a key (`key_as`).
    fn of(rest: &[u8]) -> Result<Self> {
        let (stamp, client) = rest.split_first_chunk::<8>().context("a bad key")?;
        Ok(RequestId {
            client: String::from_utf8(client.to_vec())?,
            stamp: u64::from_be_bytes(*stamp),
        })
    }

    /// The key of what this request has at `path`, sorted by stamp.
    fn key_as(&self, path: &str, kind: u8) -> Key {
        let rest = [&self.stamp.to_be_bytes()[..], self.client.as_bytes()].concat();
        key(path, kind, &rest)
    }
}

pub type Answer = std::result::Result<Reply, String>;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Reply {
    Done,
    /// The block that was allocated.
    Block {
        block_id: String,
        locations: Vec<String>,
    },
    /// The version that was published.
    Version(Box<FileMetadata>),
    /// Whether the encoded block was taken into the version.
    Encoded(bool),
}

/// A block whose copies are to be deleted.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Garbage {
    pub since_ms: u64,
    pub locations: Vec<String>,
}

/// Files, old versions, and where to go on.
pub type Versions = (Vec<FileMetadata>, Vec<Old>, Option<Key>);

/// Discarded blocks, each with its key.
pub type GarbageList = Vec<(Key, Garbage)>;

/// A version that was replaced or deleted, and when. It is kept for a while, so
/// that it can be restored (`Op::Restore`), and is then garbage.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Old {
    pub since_ms: u64,
    pub version: FileMetadata,
}

/// That a write was published, for a client that completes it again in another
/// request (S3 allows this for uploads in parts).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Published {
    stamp: u64,
    version: FileMetadata,
}

/// What to do with a path.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Op {
    /// Stage a write, invisible to readers. The precondition is checked here to
    /// fail early, and again when the write is published.
    Create {
        writer_id: String,
        ec: (i32, i32),
        precondition: Option<WritePrecondition>,
    },
    Allocate {
        writer_id: String,
        block_id: String,
        locations: Vec<String>,
    },
    /// Publish a staged write in place of the current version.
    Complete {
        writer_id: String,
        size: u64,
        etag_md5: String,
        created_at_ms: u64,
        blocks: Vec<BlockReport>,
        precondition: Option<WritePrecondition>,
        attributes: HashMap<String, String>,
    },
    /// Finish a staged write without publishing it: it can become a part of a
    /// composed version. With `part_of`, only while the write with this id is
    /// there. Its time is then that of the leader, by which the sweep tells
    /// whether an upload is abandoned.
    Seal {
        writer_id: String,
        size: u64,
        etag_md5: String,
        blocks: Vec<BlockReport>,
        attributes: HashMap<String, String>,
        part_of: String,
    },
    /// Publish the blocks of sealed writes as one version. The request's path
    /// must be the path.
    Compose(Box<ComposeFileRequest>),
    /// Discard the staged write, or all whose ids begin with `writer_id`.
    Abort {
        writer_id: String,
        prefix: bool,
    },
    /// Replace the attributes of the current version whose names begin with
    /// `prefix`, if it has the generation `if_generation`, or in any (0).
    SetAttributes {
        prefix: String,
        attributes: HashMap<String, String>,
        if_generation: u64,
    },
    Delete,
    /// Publish an old version again, in place of the current one, if any.
    Restore {
        generation: u64,
    },
    /// The replicated block `block_id` of the version `generation` was encoded
    /// as `ec_block`, which takes its place. If it cannot, the shards are
    /// garbage. A leader asks for this, not a client. The record of the answer
    /// is what tells a repetition whether the shards belong to a version, which
    /// may be an old one or at another path by then (formal/tla/EcConvert.tla).
    Encode {
        generation: u64,
        block_id: String,
        ec_block: Box<BlockInfo>,
    },
}

/// Checks a path as it enters the metadata: the byte 0 ends it in a key.
pub fn check_path(path: &str) -> std::result::Result<(), String> {
    if path.is_empty() || path.starts_with('\u{1}') || path.bytes().any(|b| b == 0) {
        return Err(
            "a path must not be empty, begin with a byte 1 or contain a byte 0".to_string(),
        );
    }
    Ok(())
}

/// Reads the metadata of paths from a view.
pub struct Reader<'a, V>(pub &'a V);

impl<V: View> Reader<'_, V> {
    pub fn file(&self, path: &str) -> Result<Option<FileMetadata>> {
        self.message(&key(path, kind::FILE, b""))
    }

    pub fn staged(&self, path: &str, writer_id: &str) -> Result<Option<FileMetadata>> {
        self.message(&key(path, kind::STAGED, writer_id.as_bytes()))
    }

    /// The old versions of `path` that are kept, by generation.
    pub fn old(&self, path: &str) -> Result<Vec<Old>> {
        let first = key(path, kind::OLD, b"");
        let found = self.0.scan(&first, Some(&end_of(&first)), usize::MAX)?;
        let old = |(_, value): (Key, Vec<u8>)| postcard::from_bytes(&value);
        let old: std::result::Result<_, _> = found.into_iter().map(old).collect();
        old.context("Corrupted old version")
    }

    /// The staged writes of `path` whose ids begin with `prefix`, by id.
    pub fn all_staged(&self, path: &str, prefix: &str) -> Result<Vec<FileMetadata>> {
        let first = key(path, kind::STAGED, prefix.as_bytes());
        let mut writes = Vec::new();
        for (_, value) in self.0.scan(&first, Some(&end_of(&first)), usize::MAX)? {
            writes.push(FileMetadata::decode(&value[..]).context("Corrupted metadata")?);
        }
        Ok(writes)
    }

    /// The staged writes of the view whose paths and ids begin with these, not
    /// before the key `from`.
    pub fn list_staged(
        &self,
        from: Key,
        prefix: &str,
        writer_prefix: &str,
    ) -> Result<Vec<FileMetadata>> {
        let mut writes = Vec::new();
        let mut start = from.max(prefix.as_bytes().to_vec());
        while let Some((found, _)) = self.0.scan(&start, None, 1)?.pop() {
            if !found.starts_with(prefix.as_bytes()) {
                break;
            }
            let zero = found.iter().position(|b| *b == 0).context("a bad key")?;
            let path = std::str::from_utf8(&found[..zero]).context("a bad path")?;
            writes.extend(self.all_staged(path, writer_prefix)?);
            start = end_of(&path_key(path));
        }
        Ok(writes)
    }

    fn message(&self, key: &[u8]) -> Result<Option<FileMetadata>> {
        let bytes = self.0.get(key)?;
        let message = bytes.map(|b| FileMetadata::decode(&b[..])).transpose();
        message.context("Corrupted metadata")
    }

    fn record<T: serde::de::DeserializeOwned>(&self, key: &[u8]) -> Result<Option<T>> {
        let bytes = self.0.get(key)?;
        let record = bytes.map(|b| postcard::from_bytes(&b)).transpose();
        record.context("Corrupted record")
    }

    /// Whether a rename holds the path. Its file may show at the destination
    /// already, so a reader must wait, too.
    pub fn locked(&self, path: &str) -> Result<bool> {
        self.has(path, kind::LOCK)
    }

    /// The rename that holds the path.
    pub fn lock(&self, path: &str) -> Result<Option<RequestId>> {
        let first = key(path, kind::LOCK, b"");
        let found = self.0.scan(&first, Some(&end_of(&first)), 1)?.pop();
        let id = found.map(|(at, _)| RequestId::of(&at[first.len()..]));
        id.transpose()
    }

    /// Whether a change of the file at `path` is refused: a rename holds it, or
    /// it is the marker of a bucket that is being deleted.
    fn held(&self, path: &str) -> Result<bool> {
        Ok(self.locked(path)? || self.has(path, kind::CLOSING)?)
    }

    fn has(&self, path: &str, kind: u8) -> Result<bool> {
        let first = key(path, kind, b"");
        Ok(!self.0.scan(&first, Some(&end_of(&first)), 1)?.is_empty())
    }

    /// The version that the write `writer_id` was published as, whatever has
    /// become of it since.
    fn published(&self, path: &str, writer_id: &str) -> Result<Option<Reply>> {
        let at = key(path, kind::PUBLISHED, writer_id.as_bytes());
        let published: Option<Published> = self.record(&at)?;
        Ok(published.map(|p| Reply::Version(Box::new(p.version))))
    }

    /// The generation of a version that is published at `path` now.
    fn next_generation(&self, path: &str, now_ms: u64) -> Result<u64> {
        let grave: Option<u64> = self.record(&key(path, kind::GRAVE, b""))?;
        let last = self.file(path)?.map_or(0, |f| f.generation);
        // A deleted version whose record is gone was not above the floor.
        let last = last.max(grave.unwrap_or(0)).max(self.0.floor());
        Ok(now_ms.max(last + 1))
    }

    /// The first `limit` files whose path begins with `prefix` and is after
    /// `after`, in order, of those in the view (`list`).
    pub fn list(&self, prefix: &str, after: &str, limit: usize) -> Result<Vec<FileMetadata>> {
        self.list_from(prefix.as_bytes().to_vec(), prefix, after, limit)
    }

    /// Like `list`, but not before the key `from`.
    pub fn list_from(
        &self,
        from: Key,
        prefix: &str,
        after: &str,
        limit: usize,
    ) -> Result<Vec<FileMetadata>> {
        let mut files = Vec::new();
        let mut start = from.max(prefix.as_bytes().to_vec());
        if !after.is_empty() {
            start = start.max(end_of(&path_key(after)));
        }
        while files.len() < limit {
            // From one path to the next, whatever else each has.
            let Some((found, value)) = self.0.scan(&start, None, 1)?.pop() else {
                break;
            };
            if !found.starts_with(prefix.as_bytes()) {
                break;
            }
            let zero = found.iter().position(|b| *b == 0).context("a bad key")?;
            let path = std::str::from_utf8(&found[..zero]).context("a bad path")?;
            if found[zero + 1..] == [kind::FILE] {
                files.push(FileMetadata::decode(&value[..]).context("Corrupted metadata")?);
            } else if let Some(file) = self.file(path)? {
                files.push(file);
            }
            start = end_of(&path_key(path));
        }
        Ok(files)
    }

    /// The files and the old versions among the first `limit` paths from the key
    /// `from` on, and where to go on if there may be more.
    pub fn versions_from(&self, from: Key, limit: usize) -> Result<Versions> {
        let (mut files, mut old) = (Vec::new(), Vec::new());
        let mut start = from;
        for _ in 0..limit {
            let Some((found, _)) = self.0.scan(&start, None, 1)?.pop() else {
                return Ok((files, old, None));
            };
            let zero = found.iter().position(|b| *b == 0).context("a bad key")?;
            let path = std::str::from_utf8(&found[..zero]).context("a bad path")?;
            files.extend(self.file(path)?);
            old.extend(self.old(path)?);
            start = end_of(&path_key(path));
        }
        Ok((files, old, Some(start)))
    }

    /// The garbage among the first `limit` keys from `start` on: for each block
    /// its key and what it is. Also where to go on, if there may be more.
    pub fn garbage(&self, start: &[u8], limit: usize) -> Result<(GarbageList, Option<Key>)> {
        let pairs = self.0.scan(start, None, limit)?;
        let next = match pairs.last() {
            Some((last, _)) if pairs.len() == limit => Some([&last[..], &[0]].concat()),
            _ => None,
        };
        let mut out = Vec::new();
        for (key, value) in pairs {
            let zero = key.iter().position(|b| *b == 0).context("a bad key")?;
            if key.get(zero + 1) == Some(&kind::GARBAGE) {
                out.push((key, postcard::from_bytes(&value).context("Bad garbage")?));
            }
        }
        Ok((out, next))
    }
}

fn put_record<T: Serialize>(batch: &mut WriteBatch, key: Key, record: &T) -> Result<()> {
    batch.put(key, postcard::to_stdvec(record)?);
    Ok(())
}

/// Evaluates one attempt of a request on `path`: the writes, and the answer.
/// `now_ms` is the leader's clock.
pub fn evaluate(
    view: &impl View,
    path: &str,
    id: &RequestId,
    op: Op,
    now_ms: u64,
) -> Result<(WriteBatch, Answer)> {
    if let Err(e) = check_path(path) {
        return Ok((WriteBatch::default(), Err(e)));
    }
    let reader = Reader(view);
    if let Some(answer) = reader.record::<Answer>(&id.key(path))? {
        return Ok((WriteBatch::default(), answer));
    }
    if let Some(refusal) = below_floor(view, id) {
        return Ok((WriteBatch::default(), Err(refusal)));
    }
    let (mut batch, answer) = match execute(&reader, path, op, now_ms)? {
        Ok((mut batch, reply)) => {
            if let Reply::Version(version) = &reply {
                let at = key(path, kind::PUBLISHED, version.writer_id.as_bytes());
                let version = (**version).clone();
                let stamp = id.stamp;
                put_record(&mut batch, at, &Published { stamp, version })?;
            }
            (batch, Ok(reply))
        }
        // For now only: whoever holds the path is ended, and the request comes
        // again (`request`).
        Err(e) if e == PATH_LOCKED_ERROR => return Ok((WriteBatch::default(), Err(e))),
        // A refusal writes nothing but itself.
        Err(e) => (WriteBatch::default(), Err(e)),
    };
    put_record(&mut batch, id.key(path), &answer)?;
    Ok((batch, answer))
}

/// The refusal of a request that the floor has reached and that has no
/// record: it may have had one. It is not recorded, and stays, because floors
/// only rise.
fn below_floor(view: &impl View, id: &RequestId) -> Option<String> {
    let floor = view.floor();
    (id.stamp <= floor).then(|| {
        format!(
            "{STALE_REQUEST}: request {} of {} is not above {floor}; it was not executed now, and \
             if it was sent before, its outcome is unknown",
            id.stamp, id.client
        )
    })
}

type Executed = Result<std::result::Result<(WriteBatch, Reply), String>>;

fn execute(reader: &Reader<impl View>, path: &str, op: Op, now_ms: u64) -> Executed {
    let mut batch = WriteBatch::default();
    let no_write = |writer_id: &str| Ok(Err(format!("No write {} of {}", writer_id, path)));
    match op {
        Op::Create {
            writer_id,
            ec,
            precondition,
        } => {
            if reader.staged(path, &writer_id)?.is_some() {
                return Ok(Ok((batch, Reply::Done)));
            }
            if reader.held(path)? {
                return Ok(Err(PATH_LOCKED_ERROR.to_string()));
            }
            let current = reader.file(path)?;
            if let Err(e) = check_precondition(current.as_ref(), precondition.as_ref()) {
                return Ok(Err(e));
            }
            let write = FileMetadata {
                path: path.to_string(),
                ec_data_shards: ec.0,
                ec_parity_shards: ec.1,
                writer_id,
                created_at_ms: now_ms,
                ..Default::default()
            };
            put_staged(&mut batch, &write);
            Ok(Ok((batch, Reply::Done)))
        }
        Op::Allocate {
            writer_id,
            block_id,
            locations,
        } => {
            let Some(mut write) = reader.staged(path, &writer_id)? else {
                return no_write(&writer_id);
            };
            if write.blocks.len() >= MAX_BLOCKS {
                return Ok(Err(too_many_blocks()));
            }
            write.blocks.push(BlockInfo {
                block_id: block_id.clone(),
                locations: locations.clone(),
                ec_data_shards: write.ec_data_shards,
                ec_parity_shards: write.ec_parity_shards,
                ..Default::default()
            });
            put_staged(&mut batch, &write);
            let reply = Reply::Block {
                block_id,
                locations,
            };
            Ok(Ok((batch, reply)))
        }
        Op::Complete {
            writer_id,
            size,
            etag_md5,
            created_at_ms,
            blocks,
            precondition,
            attributes,
        } => {
            let Some(write) = reader.staged(path, &writer_id)? else {
                return match reader.published(path, &writer_id)? {
                    Some(version) => Ok(Ok((batch, version))),
                    None => no_write(&writer_id),
                };
            };
            if !reports_every_block(&write, &blocks) {
                return Ok(Err(BAD_BLOCK_REPORTS.to_string()));
            }
            let mut version = write.clone();
            fill_reports(&mut version, &blocks);
            version.size = size;
            version.etag_md5 = etag_md5;
            version.created_at_ms = created_at_ms;
            version.attributes = attributes;
            publish(reader, version, precondition.as_ref(), &[write], now_ms)
        }
        Op::Seal {
            writer_id,
            size,
            etag_md5,
            blocks,
            attributes,
            part_of,
        } => {
            if !part_of.is_empty() && reader.staged(path, &part_of)?.is_none() {
                return Ok(Err(format!(
                    "{}: upload {} was completed or aborted",
                    NO_SUCH_UPLOAD, part_of
                )));
            }
            let Some(mut write) = reader.staged(path, &writer_id)? else {
                return no_write(&writer_id);
            };
            if !reports_every_block(&write, &blocks) {
                return Ok(Err(BAD_BLOCK_REPORTS.to_string()));
            }
            fill_reports(&mut write, &blocks);
            write.size = size;
            write.etag_md5 = etag_md5;
            write.created_at_ms = now_ms;
            write.attributes = attributes;
            write.sealed = true;
            put_staged(&mut batch, &write);
            Ok(Ok((batch, Reply::Done)))
        }
        Op::Compose(request) => compose(reader, path, *request, now_ms),
        Op::Abort { writer_id, prefix } => {
            for write in reader.all_staged(path, &writer_id)? {
                if prefix || write.writer_id == writer_id {
                    batch.delete(staged_key(&write));
                    discard(&mut batch, &write, None, now_ms)?;
                }
            }
            Ok(Ok((batch, Reply::Done)))
        }
        Op::SetAttributes {
            prefix,
            attributes,
            if_generation,
        } => {
            if prefix.is_empty() || attributes.keys().any(|k| !k.starts_with(&prefix)) {
                let e = format!("Attribute names must start with {:?}", prefix);
                return Ok(Err(e));
            }
            if reader.held(path)? {
                return Ok(Err(PATH_LOCKED_ERROR.to_string()));
            }
            let Some(mut file) = reader.file(path)? else {
                return Ok(Err("File not found".to_string()));
            };
            if if_generation != 0 && file.generation != if_generation {
                return Ok(Err(format!(
                    "{}: generation is {}, not {}",
                    PRECONDITION_FAILED, file.generation, if_generation
                )));
            }
            file.attributes.retain(|k, _| !k.starts_with(&prefix));
            file.attributes.extend(attributes);
            batch.put(key(path, kind::FILE, b""), file.encode_to_vec());
            Ok(Ok((batch, Reply::Done)))
        }
        Op::Delete => {
            let Some(file) = reader.file(path)? else {
                return Ok(Err("File not found".to_string()));
            };
            if reader.held(path)? {
                return Ok(Err(PATH_LOCKED_ERROR.to_string()));
            }
            remove(&mut batch, &file)?;
            keep(&mut batch, &file, now_ms)?;
            Ok(Ok((batch, Reply::Done)))
        }
        Op::Restore { generation } => {
            let at = old_key(path, generation);
            let Some(old) = reader.record::<Old>(&at)? else {
                let e = format!("No version {generation} of {path} is kept");
                return Ok(Err(e));
            };
            let restored = publish(reader, old.version, None, &[], now_ms)?;
            Ok(restored.map(|(mut batch, reply)| {
                batch.delete(at);
                (batch, reply)
            }))
        }
        Op::Encode {
            generation,
            block_id,
            ec_block,
        } => encode(reader, path, generation, &block_id, *ec_block, now_ms),
    }
}

fn old_key(path: &str, generation: u64) -> Key {
    key(path, kind::OLD, &generation.to_be_bytes())
}

/// Keeps a version that is not the current one any more.
fn keep(batch: &mut WriteBatch, version: &FileMetadata, now_ms: u64) -> Result<()> {
    let old = Old {
        since_ms: now_ms,
        version: version.clone(),
    };
    put_record(batch, old_key(&version.path, version.generation), &old)
}

fn staged_key(write: &FileMetadata) -> Key {
    key(&write.path, kind::STAGED, write.writer_id.as_bytes())
}

fn put_staged(batch: &mut WriteBatch, write: &FileMetadata) {
    batch.put(staged_key(write), write.encode_to_vec());
}

/// Puts `version` in place of the current one, if the path may change and the
/// precondition holds, and ends the staged writes that it is made of
/// (formal/tla/ObjectPut.tla).
fn publish(
    reader: &Reader<impl View>,
    mut version: FileMetadata,
    precondition: Option<&WritePrecondition>,
    consumed: &[FileMetadata],
    now_ms: u64,
) -> Executed {
    let mut batch = WriteBatch::default();
    let path = version.path.clone();
    if reader.held(&path)? {
        return Ok(Err(PATH_LOCKED_ERROR.to_string()));
    }
    let current = reader.file(&path)?;
    if let Err(e) = check_precondition(current.as_ref(), precondition) {
        return Ok(Err(e));
    }
    version.sealed = false;
    version.generation = reader.next_generation(&path, now_ms)?;
    for write in consumed {
        batch.delete(staged_key(write));
        discard(&mut batch, write, Some(&version), now_ms)?;
    }
    if let Some(current) = &current {
        keep(&mut batch, current, now_ms)?;
    }
    batch.put(key(&path, kind::FILE, b""), version.encode_to_vec());
    Ok(Ok((batch, Reply::Version(Box::new(version)))))
}

/// The attributes of the sealed write `writer_id`, which stands for an upload
/// in parts; none if there is no id.
fn upload(
    reader: &Reader<impl View>,
    path: &str,
    writer_id: &str,
) -> Result<std::result::Result<HashMap<String, String>, String>> {
    if writer_id.is_empty() {
        return Ok(Ok(HashMap::new()));
    }
    Ok(match reader.staged(path, writer_id)? {
        Some(write) if write.sealed => Ok(write.attributes),
        _ => Err(format!(
            "{}: no write {} of {}",
            NO_SUCH_UPLOAD, writer_id, path
        )),
    })
}

/// Publishes the blocks of the parts, in order, with the attributes of the
/// upload, the request's own over them, and the arrays of the parts joined.
fn compose(
    reader: &Reader<impl View>,
    path: &str,
    request: ComposeFileRequest,
    now_ms: u64,
) -> Executed {
    if request.path != path {
        return Ok(Err("a composition of another path".to_string()));
    }
    if let Some(version) = reader.published(path, &request.writer_id)? {
        return Ok(Ok((WriteBatch::default(), version)));
    }
    let mut attributes = match upload(reader, path, &request.attributes_from)? {
        Ok(attributes) => attributes,
        Err(e) => return Ok(Err(e)),
    };
    attributes.extend(request.attributes);
    if request.parts.is_empty() {
        return Ok(Err("No parts".to_string()));
    }
    let mut parts = Vec::new();
    for part in &request.parts {
        let mut writes = reader.all_staged(path, &part.writer_id_prefix)?.into_iter();
        match writes.find(|w| w.sealed && w.etag_md5 == part.etag_md5) {
            Some(write) => parts.push(write),
            None => {
                return Ok(Err(format!(
                    "{}: no part {} with etag {}",
                    INVALID_PART, part.writer_id_prefix, part.etag_md5
                )))
            }
        }
    }
    for name in &request.concat_attributes {
        let mut items = Vec::new();
        for part in &parts {
            let array = part
                .attributes
                .get(name)
                .map_or("[]", String::as_str)
                .trim();
            let inner = array.strip_prefix('[').and_then(|a| a.strip_suffix(']'));
            let Some(inner) = inner.map(str::trim) else {
                let e = format!("attribute {} of a part is not a JSON array", name);
                return Ok(Err(e));
            };
            if !inner.is_empty() {
                items.push(inner);
            }
        }
        attributes.insert(name.clone(), format!("[{}]", items.join(",")));
    }
    if parts.iter().map(|p| p.blocks.len()).sum::<usize>() > MAX_BLOCKS {
        return Ok(Err(too_many_blocks()));
    }
    let version = FileMetadata {
        path: path.to_string(),
        writer_id: request.writer_id,
        size: parts.iter().map(|p| p.size).sum(),
        blocks: parts.iter().flat_map(|p| p.blocks.clone()).collect(),
        etag_md5: request.etag_md5,
        created_at_ms: request.created_at_ms,
        attributes,
        ..Default::default()
    };
    let mut consumed = parts;
    if !request.discard_prefix.is_empty() {
        consumed.extend(reader.all_staged(path, &request.discard_prefix)?);
    }
    publish(
        reader,
        version,
        request.precondition.as_ref(),
        &consumed,
        now_ms,
    )
}

fn too_many_blocks() -> String {
    format!("{TOO_MANY_BLOCKS}: a file has at most {MAX_BLOCKS} blocks")
}

/// Puts `ec_block` in place of the replicated block `block_id`, if the version
/// is still the current one and nothing holds it. The one of the two that no
/// version has then is garbage.
fn encode(
    reader: &Reader<impl View>,
    path: &str,
    generation: u64,
    block_id: &str,
    ec_block: BlockInfo,
    now_ms: u64,
) -> Executed {
    let mut batch = WriteBatch::default();
    let mut file = match reader.file(path)? {
        // A rename would move the version without the change
        // (formal/tla/MovingBlocks.tla).
        Some(file) if !reader.held(path)? => file,
        _ => FileMetadata::default(),
    };
    let policy = (ec_block.ec_data_shards, ec_block.ec_parity_shards);
    let current = file.generation == generation;
    let mut blocks = file.blocks.iter_mut().filter(|_| current);
    let block = blocks.find(|b| b.block_id == block_id && b.ec_data_shards == 0);
    let taken = block.is_some();
    let dropped = match block {
        Some(block) => std::mem::replace(block, ec_block),
        None => ec_block,
    };
    if taken {
        if file.blocks.iter().all(|b| b.ec_data_shards > 0) {
            (file.ec_data_shards, file.ec_parity_shards) = policy;
        }
        batch.put(key(path, kind::FILE, b""), file.encode_to_vec());
    }
    let dropped = FileMetadata {
        path: path.to_string(),
        blocks: vec![dropped],
        ..Default::default()
    };
    discard(&mut batch, &dropped, None, now_ms)?;
    Ok(Ok((batch, Reply::Encoded(taken))))
}

/// Deletes the published version `file`, but not its blocks.
fn remove(batch: &mut WriteBatch, file: &FileMetadata) -> Result<()> {
    batch.delete(key(&file.path, kind::FILE, b""));
    // A file that is created here again needs a higher generation.
    let grave = key(&file.path, kind::GRAVE, b"");
    put_record(batch, grave, &file.generation)
}

/// Records the blocks of `dropped` as garbage, but for those of `kept`.
fn discard(
    batch: &mut WriteBatch,
    dropped: &FileMetadata,
    kept: Option<&FileMetadata>,
    now_ms: u64,
) -> Result<()> {
    let kept: HashSet<&str> = kept
        .iter()
        .flat_map(|f| &f.blocks)
        .map(|b| b.block_id.as_str())
        .collect();
    for block in &dropped.blocks {
        if !kept.contains(block.block_id.as_str()) {
            let garbage = Garbage {
                since_ms: now_ms,
                locations: block.locations.clone(),
            };
            let at = key(&dropped.path, kind::GARBAGE, block.block_id.as_bytes());
            put_record(batch, at, &garbage)?;
        }
    }
    Ok(())
}

/// The records of `path` that the floor has reached, to be deleted under its
/// latch: answers, published writes, and the generation of a deleted version.
pub fn expire(view: &impl View, path: &str) -> Result<WriteBatch> {
    let mut batch = WriteBatch::default();
    let floor = view.floor();
    let done = key(path, kind::DONE, b"");
    let end = match floor.checked_add(1) {
        Some(above) => key(path, kind::DONE, &above.to_be_bytes()),
        None => end_of(&done),
    };
    for (key, _) in view.scan(&done, Some(&end), usize::MAX)? {
        batch.delete(key);
    }
    let first = key(path, kind::PUBLISHED, b"");
    for (key, value) in view.scan(&first, Some(&end_of(&first)), usize::MAX)? {
        let published: Published = postcard::from_bytes(&value).context("Corrupted record")?;
        if published.stamp <= floor {
            batch.delete(key);
        }
    }
    let at = key(path, kind::GRAVE, b"");
    let grave: Option<u64> = Reader(view).record(&at)?;
    if grave.is_some_and(|generation| generation <= floor) {
        batch.delete(at);
    }
    Ok(batch)
}

fn now_ms() -> Result<u64> {
    let since_epoch = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?;
    Ok(since_epoch.as_millis() as u64)
}

/// Runs an attempt of a client's request on `path`.
pub async fn request(
    steps: &impl Steps,
    path: &str,
    id: RequestId,
    op: Op,
) -> std::result::Result<Answer, KvError> {
    let path = path.to_string();
    let step = Step::Request { path, id, op };
    free(steps, step.clone(), step::answer).await
}

/// Runs a step until its path is not held any more. What holds it is ended: a
/// rename, or the deletion of a bucket by whoever began it.
async fn free<T>(
    steps: &impl Steps,
    step: Step,
    answer: impl Fn(Done) -> std::result::Result<std::result::Result<T, String>, KvError>,
) -> std::result::Result<std::result::Result<T, String>, KvError> {
    let key = step.key();
    let path = String::from_utf8_lossy(&key[..key.len() - 1]).into_owned();
    let since = std::time::Instant::now();
    loop {
        match answer(steps.run(step.clone()).await?)? {
            Err(e) if e == PATH_LOCKED_ERROR => {
                if since.elapsed() > HELD_FOR {
                    return Err(KvError::Other(e));
                }
                let _ = get(steps, &path).await?;
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            done => return Ok(done),
        }
    }
}

/// How long a request waits for a path that is held.
const HELD_FOR: std::time::Duration = std::time::Duration::from_secs(5);

/// Reads the file at `path`. If a rename holds it, that is ended first.
pub async fn get(
    steps: &impl Steps,
    path: &str,
) -> std::result::Result<Option<FileMetadata>, KvError> {
    let path = path.to_string();
    loop {
        match steps.run(Step::Get { path: path.clone() }).await? {
            Done::File(file) => return Ok(file.map(|f| *f)),
            Done::Locked(id) => end_rename(steps, &path, id).await?,
            other => return Err(step::unexpected(other)),
        }
    }
}

/// Ends a rename whose lock was found at `from`, if it is still there.
async fn end_rename(
    steps: &impl Steps,
    from: &str,
    id: RequestId,
) -> std::result::Result<(), KvError> {
    let (path, rename) = (from.to_string(), id.clone());
    if let Done::Moving(Some(moving)) = steps.run(Step::Moving { from: path, id }).await? {
        let _ = rename::resolve(steps, from, &rename, moving).await?;
    }
    Ok(())
}

/// Runs a `Step::List`, and ends the renames that it meets: a file would show
/// at both of its paths.
async fn list_step(
    steps: &impl Steps,
    list: Step,
) -> std::result::Result<(Vec<FileMetadata>, Option<Key>), KvError> {
    loop {
        match steps.run(list.clone()).await? {
            Done::Files(files, end) => return Ok((files, end)),
            Done::Held(from, id) => end_rename(steps, &from, id).await?,
            other => return Err(step::unexpected(other)),
        }
    }
}

/// The first `limit` files whose path begins with `prefix` and is after `after`,
/// in order, in however many ranges they are. A range is read as it is when its
/// turn comes.
pub async fn list(
    steps: &impl Steps,
    prefix: &str,
    after: &str,
    limit: usize,
) -> std::result::Result<Vec<FileMetadata>, KvError> {
    let mut files = Vec::new();
    let mut from = prefix.as_bytes().to_vec();
    if !after.is_empty() {
        from = from.max(end_of(&path_key(after)));
    }
    while files.len() < limit {
        let list = Step::List {
            prefix: prefix.to_string(),
            after: after.to_string(),
            from,
            limit: limit - files.len(),
        };
        let (found, end) = list_step(steps, list).await?;
        files.extend(found);
        match end {
            Some(end) => from = end,
            None => break,
        }
    }
    Ok(files)
}

fn failed(e: anyhow::Error) -> KvError {
    KvError::Other(format!("{e:#}"))
}

pub mod blocks;
pub mod bucket;
pub mod change;
pub mod checks;
pub mod contacts;
pub mod keeper;
pub mod placement;
pub mod rename;
pub mod server;
pub mod service;
pub mod step;
pub mod sweep;

use step::{Done, Step, Steps};

#[cfg(test)]
mod audit_conformance;
#[cfg(test)]
mod conformance;
#[cfg(test)]
mod encode_conformance;
#[cfg(test)]
mod expiry_conformance;
#[cfg(test)]
mod fork;
#[cfg(test)]
mod garbage_conformance;
#[cfg(test)]
mod heal_conformance;
#[cfg(test)]
mod moving_conformance;
#[cfg(test)]
mod put_conformance;
#[cfg(test)]
mod spread_conformance;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod write_conformance;
