use vstd::atomic_ghost::*;
use vstd::prelude::*;

verus! {
#[derive(PartialEq, Eq, Debug)]
pub(crate) enum Admission {
    /// The request carries a term this ChunkServer has not learned from a
    /// Master yet. A data RPC never raises the epoch: the caller may be any
    /// client, so it waits for the term from a Master or is refused.
    Ahead,
    Stale,
    Accept,
}

/// Classify a request against the term observed while holding the read gate.
/// Raft terms start at 1, so a request without a term (0) is always stale.
pub(crate) fn classify(known: u64, term: u64) -> (decision: Admission)
    ensures
        (decision == Admission::Ahead) == (term > known),
        (decision == Admission::Stale) == (term == 0 || term < known),
        (decision == Admission::Accept) == (term != 0 && term == known),
{
    if term > known {
        Admission::Ahead
    } else if term == 0 || term < known {
        Admission::Stale
    } else {
        Admission::Accept
    }
}

// All mutation goes through observe, which proves that each atomic update
// preserves the previous term and records at least the incoming term.
struct EpochInvariant;
impl AtomicInvariantPredicate<(), u64, ()> for EpochInvariant {
    open spec fn atomic_inv(_key: (), _value: u64, _ghost: ()) -> bool { true }
}

pub(crate) struct Epoch {
    value: AtomicU64<(), (), EpochInvariant>,
}

impl Epoch {
    pub(crate) closed spec fn well_formed(&self) -> bool {
        self.value.well_formed()
    }

    /// An epoch that has already seen `term` (the term stored before a
    /// restart, or 0).
    pub(crate) fn starting_at(term: u64) -> (epoch: Self)
        ensures epoch.well_formed()
    {
        let tracked state: () = ();
        Self { value: AtomicU64::new(Ghost(()), term, Tracked(state)) }
    }

    pub(crate) fn observe(&self, term: u64) -> (old: u64)
        requires self.well_formed()
    {
        atomic_with_ghost!(&self.value => fetch_max(term);
            update previous -> next;
            returning result;
            ghost state => {
                assert(next >= previous);
                assert(next >= term);
                assert(result == previous);
            })
    }

    pub(crate) fn load(&self) -> u64
        requires self.well_formed()
    {
        self.value.load()
    }
}
}

impl std::fmt::Debug for Epoch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Epoch")
            .field("value", &self.load())
            .finish()
    }
}
