//! Exactly-once execution of client requests (Raft dissertation 6.3).
//!
//! A client gives each mutating request a sequence number, unique among its
//! requests, and sends every attempt of it with the same (client id, seq).
//! A leader that steps down fails the requests it has not answered, and the
//! client retries them, but such an entry may still commit under the next
//! leader: without this table the retry was applied a second time (a
//! DeleteFile then deleted a newer version, a Rename ran twice).
//!
//! The table is part of the replicated state machine, and so of snapshots.
//! Applying a request entry asks it first (`admit`): a repeat gets the
//! response recorded for the first application, and is not applied again.
//!
//! Expiry follows the dissertation. A session not used for
//! `SESSION_TTL_MS` of the table's clock expires: its responses are
//! dropped, and a mark that it expired is kept for `TOMBSTONE_TTL_MS` more.
//! Every request of an expired session is refused with SESSION_EXPIRED, and
//! the client starts a new session under a new client id. Accepting a new
//! request in the expired session could not be told apart from accepting a
//! retry of a request applied before the expiry, whose response is gone:
//! that request would be applied twice.
//!
//! A request of a client this shard does not know starts a session. Such a
//! request cannot have been applied here (the shard would know the client),
//! unless the client's mark was dropped too, which takes
//! `SESSION_TTL_MS + TOMBSTONE_TTL_MS` (25 hours) without a request of that
//! client: the assumption is that no attempt of a request arrives that long
//! after the client's previous one. A client gives up on a request after a
//! few minutes of retries. Sessions need no registration entry this way.
//!
//! The clock is deterministic, and no leader's wall clock can move it far:
//! each request entry carries its leader's `Stamp`, a reading of a
//! monotonic clock of the leader's process, and the table's clock moves by
//! the time between two consecutive entries stamped by the same process.
//! Entries of different processes (a leader change) do not move it. A
//! leader's clock running fast or set far ahead expires nothing early; the
//! clock only stands still over leader changes, which delays expiry.

use crate::dfs::FileMetadata;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// How long a session lives without a request, by the leaders' clocks.
pub const SESSION_TTL_MS: u64 = 60 * 60 * 1000;
/// How long the mark of an expired session is kept.
pub const TOMBSTONE_TTL_MS: u64 = 24 * 60 * 60 * 1000;
/// How often (by the table's clock) expired sessions are dropped.
const SWEEP_EVERY_MS: u64 = 60 * 1000;

/// The error of a request refused because its client's session expired.
pub const SESSION_EXPIRED: &str = "SESSION_EXPIRED";
/// The error of a request older than every one the client still waits for:
/// a delayed copy of a request the client already had the response of.
pub const STALE_REQUEST: &str = "STALE_REQUEST";

/// A request's identity, as the client sent it (proto ClientSession).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionKey {
    pub client_id: String,
    pub seq: u64,
    pub acked_below: u64,
}

impl SessionKey {
    /// The key under which a request's refusal is recorded for the handler
    /// (op_outcomes), when no response is stored.
    pub fn outcome_key(&self) -> String {
        format!("session:{}:{}", self.client_id, self.seq)
    }
}

impl From<&crate::dfs::ClientSession> for SessionKey {
    fn from(s: &crate::dfs::ClientSession) -> Self {
        SessionKey {
            client_id: s.client_id.clone(),
            seq: s.seq,
            acked_below: s.acked_below,
        }
    }
}

/// A block AllocateBlock added to a write.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AllocatedBlock {
    pub block_id: String,
    pub locations: Vec<String>,
    pub ec_data_shards: i32,
    pub ec_parity_shards: i32,
}

/// What the first application of a request answered.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SessionResponse {
    pub outcome: Result<(), String>,
    /// AllocateBlock: the block it allocated.
    pub block: Option<AllocatedBlock>,
    /// CompleteFile and ComposeFile: the version they published.
    pub metadata: Option<FileMetadata>,
    /// A cross-shard rename: its transaction, whose end sets `outcome`.
    pub tx_id: Option<String>,
    /// The transaction has not ended yet: `outcome` is not final.
    pub pending: bool,
}

impl SessionResponse {
    pub fn of(outcome: Result<(), String>) -> Self {
        SessionResponse {
            outcome,
            block: None,
            metadata: None,
            tx_id: None,
            pending: false,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Session {
    /// Responses below this seq were forgotten; a request below it is stale.
    pub acked_below: u64,
    pub last_active_ms: u64,
    pub responses: BTreeMap<u64, SessionResponse>,
    /// The session expired: its responses are gone.
    pub expired: bool,
}

/// A leader's clock reading for a request entry: its process, and the
/// milliseconds since that process started (monotonic).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stamp {
    pub process: u64,
    pub ms: u64,
}

impl Stamp {
    /// This process's reading now.
    pub fn now() -> Stamp {
        static START: std::sync::OnceLock<(u64, std::time::Instant)> = std::sync::OnceLock::new();
        let (process, start) =
            START.get_or_init(|| (rand::random::<u64>(), std::time::Instant::now()));
        Stamp {
            process: *process,
            ms: start.elapsed().as_millis() as u64,
        }
    }
}

/// What applying a request entry does.
#[derive(Debug, Clone, PartialEq)]
pub enum Admission {
    /// Apply it, and record its response.
    Apply,
    /// It was applied before: its response is recorded.
    Repeat,
    /// Do not apply it: answer this error.
    Refuse(String),
}

/// The client sessions of a shard, by client id.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ClientSessions {
    clients: BTreeMap<String, Session>,
    /// The time the sessions have seen pass (see the module comment).
    clock_ms: u64,
    /// The stamp of the last request entry applied.
    last_stamp: Option<Stamp>,
    next_sweep_ms: u64,
}

impl ClientSessions {
    /// Moves the clock by a request entry's stamp.
    fn tick(&mut self, stamp: Stamp) {
        match self.last_stamp {
            Some(last) if last.process == stamp.process => {
                self.clock_ms += stamp.ms.saturating_sub(last.ms);
                // Entries of one leader may be stamped out of order.
                self.last_stamp = Some(Stamp {
                    process: stamp.process,
                    ms: last.ms.max(stamp.ms),
                });
            }
            _ => self.last_stamp = Some(stamp),
        }
    }

    /// Decides on a request entry stamped `stamp` by its leader. Also moves
    /// the clock, expires sessions, and forgets the responses the client
    /// acknowledged.
    pub fn admit(&mut self, key: &SessionKey, stamp: Stamp) -> Admission {
        self.tick(stamp);
        if self.clock_ms >= self.next_sweep_ms {
            let now = self.clock_ms;
            self.clients.retain(|_, s| {
                let idle = now.saturating_sub(s.last_active_ms);
                if idle > SESSION_TTL_MS {
                    s.expired = true;
                    s.responses.clear();
                }
                idle <= SESSION_TTL_MS + TOMBSTONE_TTL_MS
            });
            self.next_sweep_ms = now + SWEEP_EVERY_MS;
        }
        let session = self
            .clients
            .entry(key.client_id.clone())
            .or_insert_with(|| Session {
                acked_below: key.acked_below,
                ..Session::default()
            });
        if session.expired {
            return Admission::Refuse(format!(
                "{}: the session of client {} expired; request {} was not applied now, and \
                 if it was sent before, its outcome is unknown",
                SESSION_EXPIRED, key.client_id, key.seq
            ));
        }
        session.last_active_ms = self.clock_ms;
        if key.acked_below > session.acked_below {
            session.acked_below = key.acked_below;
            session.responses = session.responses.split_off(&key.acked_below);
        }
        if key.seq < session.acked_below {
            return Admission::Refuse(format!(
                "{}: request {} of client {} was answered before",
                STALE_REQUEST, key.seq, key.client_id
            ));
        }
        match session.responses.get(&key.seq) {
            Some(_) => Admission::Repeat,
            None => Admission::Apply,
        }
    }

    /// Records the response of a request `admit` let apply.
    pub fn record(&mut self, key: &SessionKey, response: SessionResponse) {
        if let Some(session) = self.clients.get_mut(&key.client_id) {
            session.responses.insert(key.seq, response);
        }
    }

    /// The response recorded for a request, if any.
    pub fn response(&self, client_id: &str, seq: u64) -> Option<&SessionResponse> {
        self.clients.get(client_id)?.responses.get(&seq)
    }

    /// The transaction `tx_id` ended with `outcome`: the request that
    /// started it is answered with that.
    pub fn finish_tx(&mut self, tx_id: &str, outcome: Result<(), String>) {
        for session in self.clients.values_mut() {
            for response in session.responses.values_mut() {
                if response.pending && response.tx_id.as_deref() == Some(tx_id) {
                    response.outcome = outcome.clone();
                    response.pending = false;
                }
            }
        }
    }

    /// Takes in the sessions of another shard (a range moving here): for a
    /// client known to both, the responses of both and the larger
    /// acknowledgement; a session expired at either is expired here. The
    /// other shard's clock is not this one's: its sessions count as used now.
    pub fn merge(&mut self, other: ClientSessions) {
        for (client, mut theirs) in other.clients {
            theirs.last_active_ms = self.clock_ms;
            let Some(ours) = self.clients.get_mut(&client) else {
                self.clients.insert(client, theirs);
                continue;
            };
            ours.expired = ours.expired || theirs.expired;
            if ours.expired {
                ours.responses.clear();
            }
            ours.acked_below = ours.acked_below.max(theirs.acked_below);
            ours.last_active_ms = self.clock_ms;
            if !ours.expired {
                for (seq, response) in theirs.responses {
                    ours.responses.entry(seq).or_insert(response);
                }
            }
            let acked = ours.acked_below;
            ours.responses = ours.responses.split_off(&acked);
        }
    }

    pub fn len(&self) -> usize {
        self.clients.len()
    }

    pub fn is_empty(&self) -> bool {
        self.clients.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A stamp of one leader process.
    fn at(ms: u64) -> Stamp {
        Stamp { process: 1, ms }
    }

    fn key(client: &str, seq: u64, acked_below: u64) -> SessionKey {
        SessionKey {
            client_id: client.into(),
            seq,
            acked_below,
        }
    }

    #[test]
    fn test_a_repeat_gets_the_first_response() {
        let mut t = ClientSessions::default();
        let k = key("c", 1, 1);
        assert_eq!(t.admit(&k, at(10)), Admission::Apply);
        t.record(&k, SessionResponse::of(Err("not found".into())));
        let retry = key("c", 1, 1);
        assert_eq!(t.admit(&retry, at(20)), Admission::Repeat);
        assert_eq!(
            t.response("c", 1),
            Some(&SessionResponse::of(Err("not found".into())))
        );
        // Requests in parallel: each has its own response.
        let k2 = key("c", 2, 1);
        assert_eq!(t.admit(&k2, at(20)), Admission::Apply);
        t.record(&k2, SessionResponse::of(Ok(())));
        assert!(matches!(
            t.admit(&key("c", 1, 1), at(20)),
            Admission::Repeat
        ));
    }

    #[test]
    fn test_acknowledged_responses_are_forgotten_and_their_repeats_refused() {
        let mut t = ClientSessions::default();
        for seq in 1..=3 {
            let k = key("c", seq, 1);
            assert_eq!(t.admit(&k, at(10)), Admission::Apply);
            t.record(&k, SessionResponse::of(Ok(())));
        }
        assert_eq!(t.admit(&key("c", 4, 3), at(10)), Admission::Apply);
        assert!(t.response("c", 2).is_none());
        assert!(t.response("c", 3).is_some());
        match t.admit(&key("c", 2, 1), at(10)) {
            Admission::Refuse(e) => assert!(e.starts_with(STALE_REQUEST)),
            other => panic!("{:?}", other),
        }
    }

    fn expired(a: Admission) -> bool {
        matches!(a, Admission::Refuse(e) if e.starts_with(SESSION_EXPIRED))
    }

    #[test]
    fn test_an_expired_session_refuses_every_request() {
        let mut t = ClientSessions::default();
        let k = key("c", 1, 1);
        assert_eq!(t.admit(&k, at(0)), Admission::Apply);
        t.record(&k, SessionResponse::of(Ok(())));
        // The session expires by the clock of later entries of others.
        assert_eq!(
            t.admit(&key("d", 1, 1), at(SESSION_TTL_MS + 1)),
            Admission::Apply
        );
        assert!(t.response("c", 1).is_none(), "expired");
        assert!(expired(t.admit(&key("c", 1, 1), at(SESSION_TTL_MS + 2))));
        assert!(expired(t.admit(&key("c", 2, 2), at(SESSION_TTL_MS + 3))));
        // The client goes on under a new id.
        assert_eq!(
            t.admit(&key("c2", 3, 3), at(SESSION_TTL_MS + 4)),
            Admission::Apply
        );
        // The mark of an expired session goes after TOMBSTONE_TTL_MS more.
        let late = 2 * SESSION_TTL_MS + TOMBSTONE_TTL_MS + 10;
        t.admit(&key("d", 2, 2), at(late));
        assert_eq!(t.len(), 1, "only d is left");
    }

    /// The review's case: request 5 is applied and its reply lost; the
    /// session expires; request 6 (acknowledging below 5) comes, then the
    /// retry of 5. Re-creating the session for 6 applied 5 again.
    #[test]
    fn test_a_retry_after_expiry_is_not_applied_again() {
        let mut t = ClientSessions::default();
        let k5 = key("c", 5, 5);
        assert_eq!(t.admit(&k5, at(0)), Admission::Apply);
        t.record(&k5, SessionResponse::of(Ok(())));
        t.admit(&key("d", 1, 1), at(SESSION_TTL_MS + 1));
        let six = t.admit(&key("c", 6, 5), at(SESSION_TTL_MS + 2));
        let retry = t.admit(&key("c", 5, 5), at(SESSION_TTL_MS + 3));
        assert_ne!(retry, Admission::Apply, "request 5 applied twice");
        assert!(expired(six) && expired(retry));
    }

    /// A client whose first request here was lost by a leader that stepped
    /// down, and never applied, retries it: it is applied.
    #[test]
    fn test_a_retry_of_a_client_never_seen_is_applied() {
        let mut t = ClientSessions::default();
        assert_eq!(t.admit(&key("c", 7, 5), at(0)), Admission::Apply);
    }

    /// The clock moves by the time between entries of one leader process;
    /// another leader's clock, however far ahead, does not move it.
    #[test]
    fn test_a_leader_clock_far_ahead_expires_nothing() {
        let mut t = ClientSessions::default();
        let k = key("c", 1, 1);
        t.admit(&k, at(1_000));
        t.record(&k, SessionResponse::of(Ok(())));
        let skewed = Stamp {
            process: 2,
            ms: 1_000 * SESSION_TTL_MS,
        };
        t.admit(&key("d", 1, 1), skewed);
        t.admit(&key("d", 2, 2), at(2_000));
        assert_eq!(t.clock_ms, 0, "leader changes do not move the clock");
        assert!(t.response("c", 1).is_some());
        t.admit(&key("d", 3, 3), at(2_500));
        t.admit(&key("d", 4, 4), at(2_400));
        assert_eq!(t.clock_ms, 500, "nor stamps out of order");
        t.admit(&key("d", 5, 5), at(2_500 + SESSION_TTL_MS + 1));
        assert!(t.response("c", 1).is_none(), "an hour of one leader's time");
    }

    #[test]
    fn test_a_transaction_end_answers_its_request() {
        let mut t = ClientSessions::default();
        let k = key("c", 1, 1);
        t.admit(&k, at(0));
        t.record(
            &k,
            SessionResponse {
                tx_id: Some("tx".into()),
                pending: true,
                ..SessionResponse::of(Ok(()))
            },
        );
        t.finish_tx("tx", Err("aborted".into()));
        let r = t.response("c", 1).unwrap();
        assert!(!r.pending);
        assert_eq!(r.outcome, Err("aborted".into()));
    }

    #[test]
    fn test_merging_keeps_both_shards_responses() {
        let mut a = ClientSessions::default();
        let mut b = ClientSessions::default();
        let k1 = key("c", 1, 1);
        a.admit(&k1, at(5));
        a.record(&k1, SessionResponse::of(Ok(())));
        let k2 = key("c", 2, 1);
        b.admit(&k2, at(7));
        b.record(&k2, SessionResponse::of(Err("x".into())));
        b.merge(a);
        assert!(b.response("c", 1).is_some());
        assert!(b.response("c", 2).is_some());
        assert!(matches!(b.admit(&key("c", 1, 1), at(8)), Admission::Repeat));
    }

    /// A session expired at either shard is expired after the merge: the
    /// other's responses may be gone.
    #[test]
    fn test_merging_keeps_an_expiry() {
        let mut a = ClientSessions::default();
        let k = key("c", 1, 1);
        a.admit(&k, at(0));
        a.record(&k, SessionResponse::of(Ok(())));
        a.admit(&key("d", 1, 1), at(SESSION_TTL_MS + 1));
        let mut b = ClientSessions::default();
        let k2 = key("c", 2, 1);
        b.admit(&k2, at(0));
        b.record(&k2, SessionResponse::of(Ok(())));
        b.merge(a);
        assert!(expired(b.admit(&key("c", 1, 1), at(1))));
    }
}
