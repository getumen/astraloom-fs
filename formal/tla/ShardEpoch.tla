---------------------------- MODULE ShardEpoch ----------------------------
(***************************************************************************)
(* ChunkServer epoch fencing with several Master shards.                   *)
(*                                                                         *)
(* Each shard is its own Raft group, so its terms advance independently    *)
(* and are comparable only within that shard. One ChunkServer learns       *)
(* terms from the Masters' heartbeat responses (Heartbeat) and admits a    *)
(* data write only if its term equals the fence term it knows (Write):     *)
(* below is stale (refused), above is ahead (the request waits for a       *)
(* heartbeat; not modelled as a refusal).                                  *)
(*                                                                         *)
(* Mode:                                                                   *)
(*   "perShard" - one fence per shard (ShardFences, the code since #226)   *)
(*   "shared"   - one fence for all shards (the code before #226)          *)
(*   "unfenced" - admits any term: shows that NoStaleAdmit can fail        *)
(*                                                                         *)
(* The fence update itself is atomic here; Epoch.tla checks that.          *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS Shards, MaxTerm, Mode

ASSUME Mode \in {"perShard", "shared", "unfenced"}

VARIABLES
    term,      \* term[s]: the term of shard s's current leader (0: none yet)
    fence,     \* fence[k]: the ChunkServer's fence term for fence key k
    own,       \* own[s]: highest term of shard s the ChunkServer observed (ghost)
    last       \* the outcome of the latest write, as a record (ghost)

vars == <<term, fence, own, last>>

Terms == 0..MaxTerm
Keys == IF Mode = "shared" THEN {"all"} ELSE Shards
Key(s) == IF Mode = "shared" THEN "all" ELSE s
Max(a, b) == IF a > b THEN a ELSE b

Init == /\ term = [s \in Shards |-> 0]
        /\ fence = [k \in Keys |-> 0]
        /\ own = [s \in Shards |-> 0]
        /\ last = [outcome |-> "none"]

\* A new leader of shard s is elected (its Raft term rises).
Elect(s) == /\ term[s] < MaxTerm
            /\ term' = [term EXCEPT ![s] = @ + 1]
            /\ UNCHANGED <<fence, own, last>>

\* A heartbeat response from a leader of shard s at term t (t may be old:
\* a response delayed in flight, or a deposed leader still answering).
Heartbeat(s, t) == /\ t \in 1..term[s]
                   /\ fence' = [fence EXCEPT ![Key(s)] = Max(@, t)]
                   /\ own' = [own EXCEPT ![s] = Max(@, t)]
                   /\ UNCHANGED <<term, last>>

\* A write from a leader of shard s at term t: the current leader
\* (t = term[s]) or a deposed one (t < term[s]).
Write(s, t) ==
    /\ t \in 1..term[s]
    /\ LET k == fence[Key(s)]
       IN last' = [outcome |-> IF Mode = "unfenced" \/ t = k THEN "admitted"
                               ELSE IF t < k THEN "stale"
                               ELSE "ahead",   \* waits for a heartbeat
                   shard |-> s, term |-> t, leader |-> term[s], own |-> own[s]]
    /\ UNCHANGED <<term, fence, own>>

Next == \E s \in Shards:
          \/ Elect(s)
          \/ \E t \in 1..MaxTerm: Heartbeat(s, t) \/ Write(s, t)

Spec == Init /\ [][Next]_vars

TypeOK == /\ term \in [Shards -> Terms]
          /\ fence \in [Keys -> Terms]
          /\ own \in [Shards -> Terms]
          /\ last.outcome \in {"none", "admitted", "stale", "ahead"}

\* A current leader's write is never refused as stale: a refusal is never
\* caused by another shard's term.
LeaderNotFencedByOtherShard ==
    last.outcome = "stale" => last.term < last.leader /\ last.term < last.own

\* Per-shard safety: no write of a shard's leader is admitted after the
\* ChunkServer observed a newer term of that same shard.
NoStaleAdmit == last.outcome = "admitted" => last.term >= last.own
=============================================================================
