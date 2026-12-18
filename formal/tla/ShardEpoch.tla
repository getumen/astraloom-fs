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
(* A node of a shard can reach a term no leader has: a partitioned        *)
(* candidate's term rises with every election it starts (Campaign), and    *)
(* the majority may elect a leader of a lower term (Elect).                *)
(*                                                                         *)
(* Mode:                                                                   *)
(*   "perShard" - one fence per shard (ShardFences, the code since #226)   *)
(*   "shared"   - one fence for all shards (the code before #226)          *)
(*   "unfenced" - admits any term: shows that NoStaleAdmit can fail        *)
(*                                                                         *)
(* Sender, the Masters whose heartbeat response raises the fence:          *)
(*   "leader" - only a leader answers with success and its term            *)
(*   "any"    - every Master answers with its current term, followers and  *)
(*              candidates too (the code before the fix of ESCAPES 48)     *)
(*                                                                         *)
(* The fence update itself is atomic here; Epoch.tla checks that.          *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS Shards, MaxTerm, Mode, Sender

ASSUME Mode \in {"perShard", "shared", "unfenced"}
ASSUME Sender \in {"leader", "any"}

VARIABLES
    term,      \* term[s]: the term of shard s's current leader (0: none yet)
    reached,   \* reached[s]: the highest term a node of shard s reached
    fence,     \* fence[k]: the ChunkServer's fence term for fence key k
    own,       \* own[s]: highest term of shard s the ChunkServer observed (ghost)
    last       \* the outcome of the latest write, as a record (ghost)

vars == <<term, reached, fence, own, last>>

Terms == 0..MaxTerm
Keys == IF Mode = "shared" THEN {"all"} ELSE Shards
Key(s) == IF Mode = "shared" THEN "all" ELSE s
Max(a, b) == IF a > b THEN a ELSE b

Init == /\ term = [s \in Shards |-> 0]
        /\ reached = [s \in Shards |-> 0]
        /\ fence = [k \in Keys |-> 0]
        /\ own = [s \in Shards |-> 0]
        /\ last = [outcome |-> "none"]

\* A new leader of shard s is elected at term t, above its last leader's
\* term. A node outside the majority may have reached a higher term.
Elect(s, t) == /\ term[s] < t
               /\ term' = [term EXCEPT ![s] = t]
               /\ reached' = [reached EXCEPT ![s] = Max(@, t)]
               /\ UNCHANGED <<fence, own, last>>

\* A node of shard s starts an election it does not win.
Campaign(s) == /\ reached[s] < MaxTerm
               /\ reached' = [reached EXCEPT ![s] = @ + 1]
               /\ UNCHANGED <<term, fence, own, last>>

\* The terms a successful heartbeat response of shard s can carry: a
\* leader's, current or deposed (t may be old: a response delayed in
\* flight, or a deposed leader still answering), or any node's.
SentTerms(s) == IF Sender = "leader" THEN 1..term[s] ELSE 1..reached[s]

\* A heartbeat response of shard s at term t.
Heartbeat(s, t) == /\ t \in SentTerms(s)
                   /\ fence' = [fence EXCEPT ![Key(s)] = Max(@, t)]
                   /\ own' = [own EXCEPT ![s] = Max(@, t)]
                   /\ UNCHANGED <<term, reached, last>>

\* A write from a leader of shard s at term t: the current leader
\* (t = term[s]) or a deposed one (t < term[s]).
Write(s, t) ==
    /\ t \in 1..term[s]
    /\ LET k == fence[Key(s)]
       IN last' = [outcome |-> IF Mode = "unfenced" \/ t = k THEN "admitted"
                               ELSE IF t < k THEN "stale"
                               ELSE "ahead",   \* waits for a heartbeat
                   shard |-> s, term |-> t, leader |-> term[s], own |-> own[s]]
    /\ UNCHANGED <<term, reached, fence, own>>

Next == \E s \in Shards:
          \/ Campaign(s)
          \/ \E t \in 1..MaxTerm: Elect(s, t) \/ Heartbeat(s, t) \/ Write(s, t)

Spec == Init /\ [][Next]_vars

TypeOK == /\ term \in [Shards -> Terms]
          /\ reached \in [Shards -> Terms]
          /\ \A s \in Shards: term[s] <= reached[s]
          /\ fence \in [Keys -> Terms]
          /\ own \in [Shards -> Terms]
          /\ last.outcome \in {"none", "admitted", "stale", "ahead"}

\* A write refused as stale is refused for a term its own shard reached:
\* a refusal is never caused by another shard's term.
LeaderNotFencedByOtherShard ==
    last.outcome = "stale" => last.term < last.own

\* A current leader's write is never refused as stale: the fence holds no
\* term above its leader's, such as a term only a candidate reached.
LeaderNotFencedByNonLeader ==
    last.outcome = "stale" => last.term < last.leader

\* Per-shard safety: no write of a shard's leader is admitted after the
\* ChunkServer observed a newer term of that same shard.
NoStaleAdmit == last.outcome = "admitted" => last.term >= last.own
=============================================================================
