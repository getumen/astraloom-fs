//! The read and write interface of the metadata store, separate from how it
//! is replicated (docs/multi_raft.md): ordered keys, consistent views and
//! atomic batches.
//!
//! A request is evaluated once, where it is served: `update` reads a view,
//! decides, and writes the outcome. The rules that make this safe are those
//! of formal/tla/KvPropose.tla. `update` keeps two of them (a request holds
//! the latches of its keys, and until its batch is applied, not only until it
//! is proposed). The other two are the store's: see `Kv::view` and
//! `Kv::write`.

use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::collections::hash_map::DefaultHasher;
use std::collections::BTreeMap;
use std::future::Future;
use std::hash::{Hash, Hasher};
use std::ops::Bound;
use std::sync::{Arc, Mutex};
use tokio::sync::OwnedMutexGuard;

pub type Key = Vec<u8>;
pub type Value = Vec<u8>;

/// Puts and deletes that take effect together, in the order given.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct WriteBatch {
    /// Key and new value; None deletes the key.
    pub ops: Vec<(Key, Option<Value>)>,
}

impl WriteBatch {
    pub fn put(&mut self, key: impl Into<Key>, value: impl Into<Value>) {
        self.ops.push((key.into(), Some(value.into())));
    }

    pub fn delete(&mut self, key: impl Into<Key>) {
        self.ops.push((key.into(), None));
    }

    pub fn is_empty(&self) -> bool {
        self.ops.is_empty()
    }

    pub(crate) fn apply_to(self, map: &mut BTreeMap<Key, Value>) {
        for (key, value) in self.ops {
            match value {
                Some(value) => map.insert(key, value),
                None => map.remove(&key),
            };
        }
    }
}

/// The store at one moment: later writes do not show in it.
pub trait View: Send {
    fn get(&self, key: &[u8]) -> Result<Option<Value>>;

    /// The first `limit` pairs with `start <= key` and, if given, `key < end`,
    /// in key order, as far as the view goes (`end`).
    fn scan(&self, start: &[u8], end: Option<&[u8]>, limit: usize) -> Result<Vec<(Key, Value)>>;

    /// Where the view ends: the first key after it, or None. A scan stops here,
    /// and goes on in another view, of that key.
    fn end(&self) -> Option<Key>;

    /// The floor of the range: a number that only rises, is part of the
    /// replicated state, and goes to both ranges of a split. What has a number
    /// up to it is over (formal/tla/RequestRecord.tla).
    fn floor(&self) -> u64;
}

/// Why a store did not do what was asked.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum KvError {
    /// This replica cannot serve the keys now, and has done nothing. Holds
    /// where to ask instead, if known.
    NotLeader(Option<String>),
    /// Leadership was lost with the batch in the log: it may still be
    /// applied, or never.
    Unknown,
    /// The range of the keys has changed since the view, or they are not all
    /// in one range. Nothing was written.
    RangeChanged,
    Other(String),
}

impl std::fmt::Display for KvError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            KvError::NotLeader(hint) => write!(f, "not the leader (leader: {:?})", hint),
            KvError::Unknown => write!(f, "leadership lost: the write may or may not apply"),
            KvError::RangeChanged => write!(f, "the keys are not in one range, or it has changed"),
            KvError::Other(e) => write!(f, "{}", e),
        }
    }
}

impl std::error::Error for KvError {}

pub trait Kv: Send + Sync + 'static {
    type View: View;

    /// The leadership a view was given in.
    type Basis: Send;

    /// A view with every write to `keys` that completed before the call. The
    /// keys must be in one range of the store, and the view may show no more
    /// than that range. A replicated
    /// store must not give one before it has applied the first entry of its
    /// own term as leader: entries of former leaders before it may still
    /// commit, and no latch is held for them.
    fn view(
        &self,
        keys: &[Key],
    ) -> impl Future<Output = Result<(Self::View, Self::Basis), KvError>> + Send;

    /// Writes a batch that was decided on a view given with `basis`; returns
    /// once it is applied, so that later views have it. A replicated store
    /// must refuse it in any other term of leadership than the view's: other
    /// leaders may have written the keys in between. So must one whose range
    /// has changed since.
    fn write(
        &self,
        basis: Self::Basis,
        batch: WriteBatch,
    ) -> impl Future<Output = Result<(), KvError>> + Send;
}

/// Latches of keys. Keys share a fixed number of slots, so unrelated keys may
/// wait for each other, but never for good.
#[derive(Clone)]
pub struct Latches {
    slots: Arc<Vec<Arc<tokio::sync::Mutex<()>>>>,
}

/// The latches of one request, released when dropped.
pub struct LatchGuard {
    _held: Vec<OwnedMutexGuard<()>>,
}

impl Default for Latches {
    fn default() -> Self {
        Self::new(4096)
    }
}

impl Latches {
    pub fn new(slots: usize) -> Self {
        assert!(slots > 0);
        Self {
            slots: Arc::new((0..slots).map(|_| Default::default()).collect()),
        }
    }

    /// Waits until no other request holds a latch of `keys`. Slots are taken
    /// in one order by every request, so requests cannot wait in a circle.
    pub async fn acquire<K: AsRef<[u8]>>(&self, keys: &[K]) -> LatchGuard {
        let mut slots: Vec<usize> = keys
            .iter()
            .map(|key| {
                let mut hasher = DefaultHasher::new();
                key.as_ref().hash(&mut hasher);
                (hasher.finish() % self.slots.len() as u64) as usize
            })
            .collect();
        slots.sort_unstable();
        slots.dedup();
        let mut held = Vec::with_capacity(slots.len());
        for slot in slots {
            held.push(self.slots[slot].clone().lock_owned().await);
        }
        LatchGuard { _held: held }
    }
}

/// Evaluates a request and writes its outcome. `keys` must name every key
/// that `evaluate` reads to decide and every key it writes: no other request
/// changes them between the evaluation and the write. A name can stand for all
/// keys that begin with it, if every request on one of them uses the same. An
/// empty batch is not written.
///
/// It runs to its end even if the caller stops waiting: a latch released
/// with the batch still in the log would let the next request read the
/// state without it.
pub async fn update<S, T, F>(
    kv: &Arc<S>,
    latches: &Latches,
    keys: Vec<Key>,
    evaluate: F,
) -> Result<T, KvError>
where
    S: Kv,
    T: Send + 'static,
    F: FnOnce(&S::View) -> Result<(WriteBatch, T)> + Send + 'static,
{
    let (kv, latches) = (kv.clone(), latches.clone());
    tokio::spawn(async move {
        let _latched = latches.acquire(&keys).await;
        let (view, basis) = kv.view(&keys).await?;
        let (batch, answer) = evaluate(&view).map_err(|e| KvError::Other(format!("{:#}", e)))?;
        drop(view);
        debug_assert!(
            batch
                .ops
                .iter()
                .all(|(key, _)| keys.iter().any(|name| key.starts_with(name))),
            "a write to a key without its latch"
        );
        if !batch.is_empty() {
            kv.write(basis, batch).await?;
        }
        Ok(answer)
    })
    .await
    .map_err(|e| KvError::Other(format!("evaluating a request: {}", e)))?
}

/// A store in memory, on this node only: for tests, and for the conformance
/// tests of the metadata models.
#[derive(Default)]
pub struct MemKv {
    state: Mutex<(Arc<BTreeMap<Key, Value>>, u64)>,
}

pub struct MemView {
    pub(crate) map: Arc<BTreeMap<Key, Value>>,
    pub(crate) floor: u64,
}

impl MemKv {
    /// The state now, without waiting.
    pub fn now(&self) -> MemView {
        let (map, floor) = self.state.lock().expect("Mutex poisoned").clone();
        MemView { map, floor }
    }

    /// Applies a batch at once.
    pub fn apply(&self, batch: WriteBatch) {
        let mut state = self.state.lock().expect("Mutex poisoned");
        batch.apply_to(Arc::make_mut(&mut state.0));
    }

    pub fn raise_floor(&self, floor: u64) {
        let mut state = self.state.lock().expect("Mutex poisoned");
        state.1 = state.1.max(floor);
    }
}

impl View for MemView {
    fn get(&self, key: &[u8]) -> Result<Option<Value>> {
        Ok(self.map.get(key).cloned())
    }

    fn end(&self) -> Option<Key> {
        None
    }

    fn floor(&self) -> u64 {
        self.floor
    }

    fn scan(&self, start: &[u8], end: Option<&[u8]>, limit: usize) -> Result<Vec<(Key, Value)>> {
        if end.is_some_and(|end| end <= start) {
            return Ok(vec![]);
        }
        let end = end.map_or(Bound::Unbounded, Bound::Excluded);
        Ok(self
            .map
            .range::<[u8], _>((Bound::Included(start), end))
            .take(limit)
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect())
    }
}

impl Kv for MemKv {
    type View = MemView;
    type Basis = ();

    async fn view(&self, _: &[Key]) -> Result<(MemView, ()), KvError> {
        Ok((self.now(), ()))
    }

    async fn write(&self, _: (), batch: WriteBatch) -> Result<(), KvError> {
        self.apply(batch);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn pairs(view: &MemView, start: &str, end: Option<&str>, limit: usize) -> Vec<String> {
        view.scan(start.as_bytes(), end.map(str::as_bytes), limit)
            .unwrap()
            .into_iter()
            .map(|(k, v)| {
                format!(
                    "{}={}",
                    String::from_utf8(k).unwrap(),
                    String::from_utf8(v).unwrap()
                )
            })
            .collect()
    }

    #[test]
    fn a_batch_is_atomic_and_ordered_and_a_view_does_not_change() {
        let kv = MemKv::default();
        let mut batch = WriteBatch::default();
        for k in ["a", "b", "c", "d"] {
            batch.put(k, "1");
        }
        kv.apply(batch);
        let before = kv.now();
        let mut batch = WriteBatch::default();
        batch.delete("a");
        batch.put("a", "2"); // the later one wins
        batch.put("b", "2");
        batch.delete("b");
        kv.apply(batch);
        let after = kv.now();
        assert_eq!(pairs(&before, "", None, 9), ["a=1", "b=1", "c=1", "d=1"]);
        assert_eq!(pairs(&after, "", None, 9), ["a=2", "c=1", "d=1"]);
        assert_eq!(pairs(&after, "b", Some("d"), 9), ["c=1"]);
        assert_eq!(pairs(&after, "", None, 2), ["a=2", "c=1"]);
        assert_eq!(pairs(&after, "d", Some("a"), 9), [""; 0]);
        assert_eq!(after.get(b"b").unwrap(), None);
    }

    /// A store that applies a write some time after it takes it, as a
    /// replicated one does.
    #[derive(Default)]
    struct Delayed(MemKv);

    impl Kv for Delayed {
        type View = MemView;
        type Basis = ();

        async fn view(&self, keys: &[Key]) -> Result<(MemView, ()), KvError> {
            self.0.view(keys).await
        }

        async fn write(&self, _: (), batch: WriteBatch) -> Result<(), KvError> {
            tokio::time::sleep(Duration::from_millis(5)).await;
            self.0.write((), batch).await
        }
    }

    fn add_one(view: &MemView) -> Result<(WriteBatch, u64)> {
        let n = view.get(b"n")?.map_or(0, |v| v[0] as u64) + 1;
        let mut batch = WriteBatch::default();
        batch.put("n", vec![n as u8]);
        Ok((batch, n))
    }

    #[tokio::test(start_paused = true)]
    async fn no_update_of_one_key_is_lost() {
        let kv = Arc::new(Delayed::default());
        let latches = Latches::new(8);
        let requests: Vec<_> = (0..50)
            .map(|_| {
                let (kv, latches) = (kv.clone(), latches.clone());
                tokio::spawn(
                    async move { update(&kv, &latches, vec![b"n".to_vec()], add_one).await },
                )
            })
            .collect();
        let mut answers = Vec::new();
        for request in requests {
            answers.push(request.await.unwrap().unwrap());
        }
        answers.sort_unstable();
        assert_eq!(answers, (1..=50).collect::<Vec<_>>());
        assert_eq!(kv.0.now().get(b"n").unwrap(), Some(vec![50]));
    }

    /// A caller that gives up does not release the latch of a write that is
    /// still on its way.
    #[tokio::test(start_paused = true)]
    async fn an_abandoned_update_keeps_its_latch_until_it_is_applied() {
        let kv = Arc::new(Delayed::default());
        let latches = Latches::default();
        let key = || vec![b"n".to_vec()];
        let first = update(&kv, &latches, key(), add_one);
        let given_up = tokio::time::timeout(Duration::from_millis(1), first).await;
        assert!(given_up.is_err());
        assert_eq!(update(&kv, &latches, key(), add_one).await, Ok(2));
    }

    /// Requests that name the same keys in opposite orders do not wait for
    /// each other for good.
    #[tokio::test(start_paused = true)]
    async fn latches_do_not_deadlock() {
        let latches = Latches::new(64);
        let tasks: Vec<_> = (0..20)
            .map(|i| {
                let latches = latches.clone();
                let keys = if i % 2 == 0 { ["a", "b"] } else { ["b", "a"] };
                tokio::spawn(async move {
                    let _held = latches.acquire(&keys).await;
                    tokio::time::sleep(Duration::from_millis(1)).await;
                })
            })
            .collect();
        for task in tasks {
            tokio::time::timeout(Duration::from_secs(5), task)
                .await
                .expect("deadlock")
                .unwrap();
        }
    }
}
