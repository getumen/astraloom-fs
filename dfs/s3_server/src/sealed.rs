//! The stored form of an object's data. Each write (an object, or a part of a
//! multipart upload) is a run of encrypted segments (`dfs_common::auth::sse`)
//! of SEGMENT_LEN stored bytes, of which only the last one may be shorter; a
//! completed upload has the runs of its parts one after the other. The
//! segments are as long as the hash groups of a block and begin where these
//! do, so a range of an object is read, checked and decrypted without the
//! rest of it.
//!
//! A read is a stream of chunks of a few segments, each read when the client
//! has taken the one before, or a little earlier. The chunks of all reads
//! together take their room from one budget, so however many objects are read,
//! and however large they are, they need no more memory than that.

use bytes::Bytes;
use dfs_client::dfs::FileMetadata;
use dfs_client::Client;
use dfs_common::auth::sse::{DataKey, SseManager, NONCE_LEN, SEGMENT_OVERHEAD};
use dfs_common::auth::AuthError;
use futures_util::stream::{self, BoxStream, StreamExt};
use serde::{Deserialize, Serialize};
use std::future::Future;
use std::ops::Range;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Attribute holding the runs of the object's data, as a JSON array.
pub const RUNS_ATTR: &str = "s3:sse-runs";
/// The stored bytes of a segment.
const SEGMENT_LEN: usize = dfs_common::integrity::GROUP_LEN as usize;
/// The plaintext of a segment.
const PLAIN_LEN: usize = SEGMENT_LEN - SEGMENT_OVERHEAD;
/// Segments read at once: 1 MiB.
const CHUNK_SEGMENTS: u64 = 16;
/// The least budget: one chunk has to fit.
pub const MIN_BUDGET: usize = CHUNK_SEGMENTS as usize * SEGMENT_LEN;
/// How long a read waits for room before it is refused.
const WAIT_FOR_ROOM: Duration = Duration::from_secs(30);

/// The data of one write, as RUNS_ATTR has it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Run {
    /// The write's data key, wrapped for the object.
    key: String,
    /// The bytes of the plaintext.
    size: u64,
}

impl Run {
    /// An empty write has one segment too, which is empty.
    fn segments(&self) -> u64 {
        self.size.div_ceil(PLAIN_LEN as u64).max(1)
    }

    fn stored_len(&self) -> u64 {
        self.size + self.segments() * SEGMENT_OVERHEAD as u64
    }
}

/// The runs of a version. Every object the gateway wrote has them; one without
/// was not written by it, and is not served.
fn runs(meta: &FileMetadata) -> anyhow::Result<Vec<Run>> {
    let runs = meta.attributes.get(RUNS_ATTR);
    let runs = runs.ok_or_else(|| anyhow::anyhow!("the object is not encrypted"))?;
    let runs: Vec<Run> = serde_json::from_str(runs)?;
    let stored: u64 = runs.iter().map(Run::stored_len).sum();
    anyhow::ensure!(
        stored == meta.size,
        "the object has {} bytes stored, not {stored}",
        meta.size
    );
    Ok(runs)
}

/// The size of a version's plaintext.
pub fn plain_size(meta: &FileMetadata) -> u64 {
    runs(meta).map_or(meta.size, |runs| runs.iter().map(|r| r.size).sum())
}

/// Encrypts the data of one write as it arrives.
pub struct Sealer {
    key: DataKey,
    /// The segment being filled: NONCE_LEN reserved bytes, then plaintext.
    current: Vec<u8>,
    sealed: u64,
    size: u64,
}

impl Sealer {
    /// For a write of `object` (its path).
    pub fn new(manager: &SseManager, object: &str) -> Result<Self, AuthError> {
        Ok(Sealer {
            key: manager.data_key(object)?,
            current: vec![0; NONCE_LEN],
            sealed: 0,
            size: 0,
        })
    }

    /// The bytes of plaintext so far.
    pub fn size(&self) -> u64 {
        self.size
    }

    /// Takes `plain`, and appends the segments that are complete to `out`. A
    /// full one is kept back until there is more: it could be the last.
    pub fn write(&mut self, mut plain: &[u8], out: &mut Vec<u8>) -> Result<(), AuthError> {
        self.size += plain.len() as u64;
        while !plain.is_empty() {
            if self.current.len() == NONCE_LEN + PLAIN_LEN {
                self.seal(false, out)?;
            }
            let room = NONCE_LEN + PLAIN_LEN - self.current.len();
            let (now, rest) = plain.split_at(plain.len().min(room));
            self.current.extend_from_slice(now);
            plain = rest;
        }
        Ok(())
    }

    /// Appends the last segment to `out`, and gives the RUNS_ATTR of the write.
    pub fn finish(mut self, out: &mut Vec<u8>) -> Result<String, AuthError> {
        self.seal(true, out)?;
        let run = Run {
            key: self.key.wrapped,
            size: self.size,
        };
        serde_json::to_string(&[run]).map_err(|e| AuthError::InternalError(e.to_string()))
    }

    fn seal(&mut self, last: bool, out: &mut Vec<u8>) -> Result<(), AuthError> {
        self.key.seal(&mut self.current, self.sealed, last)?;
        out.extend_from_slice(&self.current);
        self.sealed += 1;
        self.current.clear();
        self.current.resize(NONCE_LEN, 0);
        Ok(())
    }
}

/// Some segments of one run that are read at once.
#[derive(Debug, Clone)]
struct Chunk {
    /// The wrapped key of the run.
    key: Arc<str>,
    segments: Range<u64>,
    /// Whether the last of `segments` is the last one of the run.
    ends_run: bool,
    /// Where the segments are in the stored data.
    stored: Range<u64>,
    /// What is wanted of their plaintext.
    wanted: Range<usize>,
}

/// The chunks that hold the bytes `wanted` of the plaintext of `runs`, in
/// order. A read of everything has the empty runs too, so that all of the
/// object is authenticated.
fn chunks(runs: Vec<Run>, wanted: Range<u64>) -> impl Iterator<Item = Chunk> + Send {
    let everything = 0..runs.iter().map(|r| r.size).sum();
    let whole = wanted == everything;
    let (mut plain_at, mut stored_at) = (0, 0);
    runs.into_iter().flat_map(move |run| {
        let (run_at, run_stored_at) = (plain_at, stored_at);
        plain_at += run.size;
        stored_at += run.stored_len();
        // What is wanted of this run.
        let from = wanted.start.clamp(run_at, plain_at) - run_at;
        let to = wanted.end.clamp(run_at, plain_at) - run_at;
        let plain_len = PLAIN_LEN as u64;
        let segments = if from < to {
            from / plain_len..to.div_ceil(plain_len)
        } else if whole {
            0..run.segments()
        } else {
            0..0
        };
        let key: Arc<str> = run.key.as_str().into();
        segments
            .clone()
            .step_by(CHUNK_SEGMENTS as usize)
            .map(move |first| {
                let end = (first + CHUNK_SEGMENTS).min(segments.end);
                let place = |segment: u64| (segment * SEGMENT_LEN as u64).min(run.stored_len());
                let plain = first * plain_len..(end * plain_len).min(run.size);
                Chunk {
                    key: key.clone(),
                    segments: first..end,
                    ends_run: end == run.segments(),
                    stored: run_stored_at + place(first)..run_stored_at + place(end),
                    wanted: (from.max(plain.start) - plain.start) as usize
                        ..(to.min(plain.end) - plain.start) as usize,
                }
            })
    })
}

impl Chunk {
    fn stored_len(&self) -> u32 {
        // At most CHUNK_SEGMENTS * SEGMENT_LEN.
        (self.stored.end - self.stored.start) as u32
    }

    /// Decrypts `data`, the stored bytes of the chunk, in place. It has then
    /// their plaintext.
    fn open(&self, key: &DataKey, data: &mut Vec<u8>) -> anyhow::Result<()> {
        anyhow::ensure!(
            data.len() == self.stored_len() as usize,
            "read {} bytes instead of {:?}",
            data.len(),
            self.stored
        );
        let mut plain_end = 0;
        for (i, at) in (0..data.len()).step_by(SEGMENT_LEN).enumerate() {
            let end = (at + SEGMENT_LEN).min(data.len());
            let index = self.segments.start + i as u64;
            let last = self.ends_run && index + 1 == self.segments.end;
            key.open(&mut data[at..end], index, last)
                .map_err(|e| anyhow::anyhow!("segment {index}: {e}"))?;
            let plain = at + NONCE_LEN..end + NONCE_LEN - SEGMENT_OVERHEAD;
            let len = plain.len();
            data.copy_within(plain, plain_end);
            plain_end += len;
        }
        data.truncate(plain_end);
        Ok(())
    }
}

/// Where the stored bytes of one version come from.
pub trait Source: Send + Sync + 'static {
    fn read(
        &self,
        offset: u64,
        length: u64,
    ) -> impl Future<Output = anyhow::Result<Vec<u8>>> + Send;
}

/// A version in the DFS.
pub struct Version {
    client: Client,
    meta: Mutex<Arc<FileMetadata>>,
}

impl Version {
    pub fn new(client: Client, meta: FileMetadata) -> Self {
        Version {
            client,
            meta: Mutex::new(Arc::new(meta)),
        }
    }

    fn meta(&self) -> std::sync::MutexGuard<'_, Arc<FileMetadata>> {
        self.meta.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Source for Version {
    async fn read(&self, offset: u64, length: u64) -> anyhow::Result<Vec<u8>> {
        let meta = self.meta().clone();
        let failed = match self.client.read_version_range(&meta, offset, length).await {
            Ok(data) => return Ok(data),
            Err(e) => e,
        };
        // A client may take long to read an object, and its blocks may move
        // meanwhile.
        let found = self.client.find_version(&meta.path, meta.generation).await;
        let Ok(Some(moved)) = found else {
            return Err(failed);
        };
        let moved = Arc::new(moved);
        *self.meta() = moved.clone();
        self.client.read_version_range(&moved, offset, length).await
    }
}

/// Why an object cannot be read.
#[derive(Debug)]
pub enum ReadError {
    /// The budget was used up by other reads for all of WAIT_FOR_ROOM.
    Busy,
    Failed(anyhow::Error),
}

/// Plaintext, and the room in the budget that it takes until it is dropped.
struct Held {
    data: Vec<u8>,
    _room: OwnedSemaphorePermit,
}

impl AsRef<[u8]> for Held {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

/// What reads the objects: the master key, and the budget of all reads.
#[derive(Clone)]
pub struct Reader {
    keys: Arc<SseManager>,
    /// One permit for each stored byte that is held.
    budget: Arc<Semaphore>,
}

/// A read of one object.
struct Reading<S> {
    source: S,
    keys: Arc<SseManager>,
    object: String,
}

impl<S: Source> Reading<S> {
    async fn chunk(&self, chunk: Chunk, room: OwnedSemaphorePermit) -> anyhow::Result<Bytes> {
        let key = self
            .keys
            .unwrap_key(&chunk.key, &self.object)
            .map_err(|e| anyhow::anyhow!("the data key is not one of {}: {e}", self.object))?;
        let length = chunk.stored_len().into();
        let mut data = self.source.read(chunk.stored.start, length).await?;
        chunk.open(&key, &mut data)?;
        let plain = Bytes::from_owner(Held { data, _room: room });
        Ok(plain.slice(chunk.wanted))
    }
}

/// A chunk that is being read; the read ends when this is dropped.
struct Task(tokio::task::JoinHandle<anyhow::Result<Bytes>>);

impl Task {
    async fn result(mut self) -> anyhow::Result<Bytes> {
        (&mut self.0).await?
    }
}

impl Drop for Task {
    fn drop(&mut self) {
        self.0.abort();
    }
}

pub type Plaintext = BoxStream<'static, anyhow::Result<Bytes>>;

impl Reader {
    /// All reads together hold at most `budget` bytes, which is at least
    /// MIN_BUDGET.
    pub fn new(keys: Arc<SseManager>, budget: usize) -> Self {
        let budget = budget.clamp(MIN_BUDGET, Semaphore::MAX_PERMITS);
        Reader {
            keys,
            budget: Arc::new(Semaphore::new(budget)),
        }
    }

    /// The bytes `wanted` of the plaintext of the version `meta`, which are in
    /// it. The first of them are read before this returns, so that an object
    /// that cannot be read is an error here. The stream ends after an error.
    pub async fn read<S: Source>(
        &self,
        source: S,
        meta: &FileMetadata,
        wanted: Range<u64>,
    ) -> Result<Plaintext, ReadError> {
        let runs = runs(meta).map_err(ReadError::Failed)?;
        let reading = Arc::new(Reading {
            source,
            keys: self.keys.clone(),
            object: meta.path.clone(),
        });
        let mut chunks = chunks(runs, wanted).peekable();
        let Some(first) = chunks.next() else {
            return Ok(stream::empty().boxed());
        };
        let room = tokio::time::timeout(WAIT_FOR_ROOM, self.room(&first));
        let room = room.await.map_err(|_| ReadError::Busy)?;
        let read = reading.chunk(first, room.map_err(ReadError::Failed)?).await;
        let first = stream::iter([Ok(read.map_err(ReadError::Failed)?)]);

        let state = Some((chunks, None::<Task>, reading, self.clone()));
        let rest = stream::unfold(state, |state| async move {
            let (mut chunks, ahead, reading, reader) = state?;
            let result = match ahead {
                Some(task) => task.result().await,
                None => {
                    let chunk = chunks.next()?;
                    match reader.room(&chunk).await {
                        Ok(room) => reading.chunk(chunk, room).await,
                        Err(e) => Err(e),
                    }
                }
            };
            if result.is_err() {
                return Some((result, None));
            }
            // Reads the next chunk while the client takes this one, if there
            // is room at once. To wait for room here could be forever: others
            // that wait too may hold all of it.
            let mut ahead = None;
            if let Some(room) = chunks.peek().and_then(|chunk| reader.room_now(chunk)) {
                if let Some(chunk) = chunks.next() {
                    let reading = reading.clone();
                    let read = async move { reading.chunk(chunk, room).await };
                    ahead = Some(Task(tokio::spawn(read)));
                }
            }
            Some((result, Some((chunks, ahead, reading, reader))))
        });
        let some = |piece: &anyhow::Result<Bytes>| {
            std::future::ready(!piece.as_ref().is_ok_and(Bytes::is_empty))
        };
        Ok(first.chain(rest).filter(some).boxed())
    }

    async fn room(&self, chunk: &Chunk) -> anyhow::Result<OwnedSemaphorePermit> {
        let budget = self.budget.clone();
        Ok(budget.acquire_many_owned(chunk.stored_len()).await?)
    }

    fn room_now(&self, chunk: &Chunk) -> Option<OwnedSemaphorePermit> {
        let budget = self.budget.clone();
        budget.try_acquire_many_owned(chunk.stored_len()).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

    const OBJECT: &str = "/bucket/key";
    const PLAIN: usize = PLAIN_LEN;
    const CHUNK: usize = MIN_BUDGET;

    fn data(len: usize, seed: usize) -> Vec<u8> {
        (0..len).map(|i| ((i + seed) * 31 % 251) as u8).collect()
    }

    fn manager() -> Arc<SseManager> {
        Arc::new(SseManager::new([7; 32]))
    }

    /// What the gateway stores for the writes `parts` of `object`, which come
    /// in pieces, and the version it makes of them.
    fn store(object: &str, parts: &[&[u8]]) -> (Vec<u8>, FileMetadata) {
        let (mut stored, mut runs) = (Vec::new(), Vec::<serde_json::Value>::new());
        for part in parts {
            let mut sealer = Sealer::new(&manager(), object).unwrap();
            for piece in part.chunks(100_003) {
                sealer.write(piece, &mut stored).unwrap();
            }
            assert_eq!(sealer.size(), part.len() as u64);
            // As the Master joins the attributes of parts.
            let attribute = sealer.finish(&mut stored).unwrap();
            runs.extend(serde_json::from_str::<Vec<_>>(&attribute).unwrap());
        }
        let meta = FileMetadata {
            path: object.into(),
            size: stored.len() as u64,
            attributes: HashMap::from([(
                RUNS_ATTR.to_string(),
                serde_json::to_string(&runs).unwrap(),
            )]),
            ..Default::default()
        };
        (stored, meta)
    }

    /// Stored bytes, and how many of them were read.
    #[derive(Clone)]
    struct Memory {
        stored: Arc<Vec<u8>>,
        read: Arc<AtomicUsize>,
    }

    impl Memory {
        fn new(stored: Vec<u8>) -> Self {
            Memory {
                stored: Arc::new(stored),
                read: Default::default(),
            }
        }
    }

    impl Source for Memory {
        async fn read(&self, offset: u64, length: u64) -> anyhow::Result<Vec<u8>> {
            tokio::task::yield_now().await;
            self.read.fetch_add(length as usize, SeqCst);
            let range = offset as usize..(offset + length) as usize;
            let bytes = self.stored.get(range);
            Ok(bytes
                .ok_or_else(|| anyhow::anyhow!("no such bytes"))?
                .to_vec())
        }
    }

    /// The bytes of a stream, and the error that ended it.
    async fn drain(mut stream: Plaintext) -> (Vec<u8>, Option<anyhow::Error>) {
        let mut data = Vec::new();
        while let Some(piece) = stream.next().await {
            match piece {
                Ok(piece) => data.extend_from_slice(&piece),
                Err(e) => {
                    assert!(stream.next().await.is_none(), "nothing follows an error");
                    return (data, Some(e));
                }
            }
        }
        (data, None)
    }

    /// Reads `wanted`: all of it, or an error.
    async fn read(
        stored: &[u8],
        meta: &FileMetadata,
        wanted: Range<u64>,
    ) -> anyhow::Result<Vec<u8>> {
        let source = Memory::new(stored.to_vec());
        let reader = Reader::new(manager(), 4 * CHUNK);
        match reader.read(source, meta, wanted).await {
            Ok(stream) => match drain(stream).await {
                (data, None) => Ok(data),
                (_, Some(e)) => Err(e),
            },
            Err(ReadError::Failed(e)) => Err(e),
            Err(ReadError::Busy) => anyhow::bail!("busy"),
        }
    }

    #[tokio::test]
    async fn test_every_size_reads_back() {
        for len in [
            0,
            1,
            PLAIN - 1,
            PLAIN,
            PLAIN + 1,
            16 * PLAIN,
            16 * PLAIN + 1,
        ] {
            let plain = data(len, 0);
            let (stored, meta) = store(OBJECT, &[&plain]);
            assert_eq!(plain_size(&meta), len as u64);
            assert!(!stored.windows(16).any(|w| plain.get(..16) == Some(w)));
            let got = read(&stored, &meta, 0..len as u64).await.unwrap();
            assert!(got == plain, "{len} bytes");
        }
    }

    /// The chunks of every range between the edges of segments, chunks and
    /// parts, compared with a list of all segments.
    #[test]
    fn test_chunks_have_the_segments_of_a_range_and_no_others() {
        // Parts of several chunks, of one byte, of none, and of whole segments.
        let sizes = [0, 20 * PLAIN + 5, 1, 0, 33 * PLAIN, PLAIN, 9, 0];
        let runs: Vec<Run> = sizes
            .iter()
            .enumerate()
            .map(|(i, &size)| Run {
                key: i.to_string(),
                size: size as u64,
            })
            .collect();
        // (run, number, last, plaintext, stored) of each segment.
        let mut all = Vec::new();
        let (mut plain_at, mut stored_at) = (0u64, 0u64);
        for (run, &size) in sizes.iter().enumerate() {
            let mut left = size;
            for index in 0.. {
                let len = left.min(PLAIN);
                left -= len;
                let (plain, stored) = (len as u64, (len + SEGMENT_OVERHEAD) as u64);
                all.push((
                    run.to_string(),
                    index,
                    left == 0,
                    plain_at..plain_at + plain,
                    stored_at..stored_at + stored,
                ));
                plain_at += plain;
                stored_at += stored;
                if left == 0 {
                    break;
                }
            }
        }
        let mut edges: Vec<u64> = all
            .iter()
            .flat_map(|(_, _, _, plain, _)| {
                [plain.start.saturating_sub(1), plain.start, plain.start + 1]
            })
            .chain([plain_at - 1, plain_at])
            .filter(|&e| e <= plain_at)
            .collect();
        edges.sort();
        edges.dedup();
        for &from in &edges {
            for &to in edges.iter().filter(|&&to| to > from) {
                let whole = from == 0 && to == plain_at;
                let mut needed = all.iter().filter(|(_, _, _, plain, _)| {
                    whole || plain.start.max(from) < plain.end.min(to)
                });
                let mut at = from;
                for chunk in chunks(runs.clone(), from..to) {
                    assert!((1..=MIN_BUDGET as u32).contains(&chunk.stored_len()));
                    let mut plain: Option<Range<u64>> = None;
                    let mut stored = chunk.stored.start;
                    for index in chunk.segments.clone() {
                        let segment = needed.next().expect("a segment that is needed");
                        let last = chunk.ends_run && index + 1 == chunk.segments.end;
                        assert_eq!((&segment.0[..], segment.1), (&chunk.key[..], index));
                        assert_eq!(segment.2, last);
                        assert_eq!(segment.4.start, stored);
                        stored = segment.4.end;
                        let start = plain.map_or(segment.3.start, |p| p.start);
                        plain = Some(start..segment.3.end);
                    }
                    assert_eq!(chunk.stored.end, stored);
                    let plain = plain.expect("a segment");
                    assert_eq!(plain.start + chunk.wanted.start as u64, at);
                    at = plain.start + chunk.wanted.end as u64;
                    assert!(at <= plain.end);
                }
                assert_eq!(at, to, "from {from}");
                assert!(needed.next().is_none(), "{from}..{to}");
            }
        }
    }

    #[tokio::test]
    async fn test_ranges_across_parts_read_back() {
        let parts = [data(18 * PLAIN + 5, 1), data(1, 2), vec![], data(PLAIN, 3)];
        let parts: Vec<&[u8]> = parts.iter().map(Vec::as_slice).collect();
        let (stored, meta) = store(OBJECT, &parts);
        let whole = parts.concat();
        let end = whole.len();
        for wanted in [
            0..end,
            0..1,
            end - 1..end,
            PLAIN - 1..PLAIN + 1,
            16 * PLAIN - 3..16 * PLAIN + 3,
            18 * PLAIN + 4..18 * PLAIN + 7,
        ] {
            let range = wanted.start as u64..wanted.end as u64;
            let got = read(&stored, &meta, range).await.unwrap();
            assert!(got == whole[wanted.clone()], "{wanted:?}");
        }
    }

    #[tokio::test]
    async fn test_data_is_read_only_as_what_it_was_written_as() {
        let (a, b) = (data(3 * PLAIN + 5, 1), data(3 * PLAIN + 5, 2));
        let all = 0..a.len() as u64;
        let (stored, meta) = store(OBJECT, &[&a]);
        assert_eq!(read(&stored, &meta, all.clone()).await.unwrap(), a);

        // Another object's data and attributes under this name.
        let (other, mut other_meta) = store("/bucket/other", &[&b]);
        assert!(read(&other, &other_meta, all.clone()).await.is_ok());
        other_meta.path = OBJECT.into();
        assert!(read(&other, &other_meta, all.clone()).await.is_err());
        assert!(read(&other, &meta, all.clone()).await.is_err());

        // Segments in another order.
        let mut swapped = stored[SEGMENT_LEN..2 * SEGMENT_LEN].to_vec();
        swapped.extend_from_slice(&stored[..SEGMENT_LEN]);
        swapped.extend_from_slice(&stored[2 * SEGMENT_LEN..]);
        assert!(read(&swapped, &meta, all).await.is_err());

        // Whole segments cut off at the end, also with the size to match.
        for segments in 1..4 {
            let cut = &stored[..segments * SEGMENT_LEN];
            let size = (segments * PLAIN) as u64;
            let mut runs = runs(&meta).unwrap();
            runs[0].size = size;
            let mut shorter = meta.clone();
            shorter.size = cut.len() as u64;
            assert!(read(cut, &shorter, 0..size).await.is_err());
            let attribute = serde_json::to_string(&runs).unwrap();
            shorter.attributes.insert(RUNS_ATTR.into(), attribute);
            assert!(read(cut, &shorter, 0..size).await.is_err(), "{segments}");
        }

        // Another master key, and an object that the gateway did not write.
        let reader = Reader::new(Arc::new(SseManager::new([8; 32])), CHUNK);
        let read = reader.read(Memory::new(stored), &meta, 0..1).await;
        assert!(matches!(read, Err(ReadError::Failed(_))));
        let plain = FileMetadata {
            size: 5,
            ..Default::default()
        };
        let read = reader.read(Memory::new(vec![0; 5]), &plain, 0..5).await;
        assert!(matches!(read, Err(ReadError::Failed(_))));
    }

    #[tokio::test]
    async fn test_a_failure_later_on_ends_the_stream_with_an_error() {
        let plain = data(40 * PLAIN, 0);
        let (mut stored, meta) = store(OBJECT, &[&plain]);
        stored[2 * CHUNK + 100] ^= 1;
        let reader = Reader::new(manager(), 4 * CHUNK);
        let source = Memory::new(stored);
        let stream = reader.read(source, &meta, 0..plain.len() as u64).await;
        let (got, error) = drain(stream.ok().unwrap()).await;
        assert!(got == plain[..32 * PLAIN], "{} bytes", got.len());
        assert!(error.is_some());
        assert_eq!(reader.budget.available_permits(), 4 * CHUNK);
    }

    /// More reads than have room at once all come to their end, and what they
    /// hold together stays within the budget.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_reads_share_the_budget() {
        let plain = data(3 * CHUNK, 0);
        let (stored, meta) = store(OBJECT, &[&plain]);
        let source = Memory::new(stored);
        for chunks in [1, 2] {
            let reader = Reader::new(manager(), chunks * CHUNK);
            let held = Arc::new(AtomicUsize::new(0));
            let reads = (0..5).map(|_| {
                let (reader, source, held) = (reader.clone(), source.clone(), held.clone());
                let (meta, plain) = (meta.clone(), plain.clone());
                tokio::spawn(async move {
                    let all = 0..plain.len() as u64;
                    let mut stream = reader.read(source, &meta, all).await.ok().unwrap();
                    let mut got = 0;
                    while let Some(piece) = stream.next().await {
                        let piece = piece.unwrap();
                        let now = held.fetch_add(piece.len(), SeqCst) + piece.len();
                        assert!(now <= chunks * CHUNK, "{now} bytes held");
                        tokio::time::sleep(Duration::from_millis(1)).await;
                        assert!(piece == plain[got..got + piece.len()]);
                        got += piece.len();
                        held.fetch_sub(piece.len(), SeqCst);
                    }
                    assert_eq!(got, plain.len());
                })
            });
            let all = futures_util::future::join_all(reads);
            let all = tokio::time::timeout(Duration::from_secs(60), all).await;
            for read in all.expect("no read waits forever") {
                read.unwrap();
            }
            assert_eq!(reader.budget.available_permits(), chunks * CHUNK);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_a_client_that_takes_nothing_holds_little() {
        let plain = data(4 * CHUNK, 0);
        let (stored, meta) = store(OBJECT, &[&plain]);
        let source = Memory::new(stored);
        let reader = Reader::new(manager(), 2 * CHUNK);
        let all = 0..plain.len() as u64;
        let mut stream = reader
            .read(source.clone(), &meta, all.clone())
            .await
            .ok()
            .unwrap();
        let first = stream.next().await.unwrap().unwrap();
        let second = stream.next().await.unwrap().unwrap();
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(source.read.load(SeqCst) <= 2 * CHUNK);
        // There is no room for another read until this one gives it back.
        let busy = reader.read(source.clone(), &meta, all.clone()).await;
        assert!(matches!(busy, Err(ReadError::Busy)));
        drop((first, second, stream));
        assert!(reader.read(source, &meta, all).await.is_ok());
    }
}
