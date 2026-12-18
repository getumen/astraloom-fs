------------------------------ MODULE ShardSplit ------------------------------
(* Moving one key range from a source shard S to a new shard N.

   Protocol (Mode = "safe"):
   1. While S keeps serving the range, it sends N a snapshot of the range
      with the index of S's last change in it; N ingests it through its Raft
      log and records that index as its base (bulk copy, may be repeated).
   2. S freezes the range in its Raft log: it stops serving reads and writes
      for it (clients get a retryable error and retry).
   3. N reports its base; S sends the changes to keys modified after that
      base, deletions included (catch-up). N applies a catch-up only if it
      starts at its base.
   4. Once N has caught up after the freeze, the Config Server decides: it
      commits either the new owner (N) or an abort, whichever comes first.
      It may abort at any time before committing N (e.g. S gave up).
   5. S learns the decision: on N it deletes the range, on abort it unfreezes.
      N serves the range once it learns that it owns it.

   Every step is a Raft commit or a read of committed state, so crashes,
   restarts, lost or repeated messages and an unavailable Config Server only
   delay steps: any interleaving of the steps covers them.

   The Masters run the protocol without the bulk copy: S freezes the range,
   then sends all of it as the catch-up from base 0 (N starts empty). Those
   are the behaviours in which BulkCopy never happens.

   Broken variants (each must violate an invariant):
   - "deleteFirst": the code before the redesign; the split deleted the
     range at S and the copy read the state after that.
   - "noFreeze": the catch-up runs while S still serves the range.
   - "noTombstones": the catch-up sends changed keys that exist, not deletions.
   - "lastSentBase": the catch-up starts at the last snapshot S sent, which N
     may not have ingested (lost), instead of the base N reports. *)
EXTENDS Naturals

CONSTANTS Keys, MaxWrites, Mode

VARIABLES
    s,         \* S's content per key (0 = absent)
    mod,       \* S's index of the last change per key
    idx,       \* S's index of its last change in the range
    sent,      \* index of the last snapshot S sent
    sPhase,    \* S's range: "owner", "frozen", "moved"
    n,         \* N's content per key
    base,      \* index N has caught up to
    caughtUp,  \* N has applied a catch-up after the freeze
    decision,  \* Config Server: "pending", "N" or "aborted"
    nOwns,     \* N has learned that it owns the range
    acked      \* per key: content of the last acknowledged write (0 = deleted)

vars == <<s, mod, idx, sent, sPhase, n, base, caughtUp, decision, nOwns, acked>>

Zero == [k \in Keys |-> 0]

Init ==
    /\ s = Zero /\ mod = Zero /\ idx = 0 /\ sent = 0 /\ sPhase = "owner"
    /\ n = Zero /\ base = 0 /\ caughtUp = FALSE
    /\ decision = "pending" /\ nOwns = FALSE
    /\ acked = Zero

SServes == sPhase = "owner"
NServes == nOwns

\* A write (v > 0) or delete (v = 0) of key k; idx + 1 doubles as a fresh value.
WriteS ==
    /\ SServes /\ idx < MaxWrites
    /\ \E k \in Keys, del \in BOOLEAN :
         LET v == IF del THEN 0 ELSE idx + 1 IN
         /\ s' = [s EXCEPT ![k] = v]
         /\ mod' = [mod EXCEPT ![k] = idx + 1]
         /\ acked' = [acked EXCEPT ![k] = v]
    /\ idx' = idx + 1
    /\ UNCHANGED <<sent, sPhase, n, base, caughtUp, decision, nOwns>>

WriteN ==
    /\ NServes /\ idx < MaxWrites
    /\ \E k \in Keys, del \in BOOLEAN :
         LET v == IF del THEN 0 ELSE idx + 1 IN
         /\ n' = [n EXCEPT ![k] = v]
         /\ acked' = [acked EXCEPT ![k] = v]
    /\ idx' = idx + 1   \* only used to make fresh values
    /\ UNCHANGED <<s, mod, sent, sPhase, base, caughtUp, decision, nOwns>>

Freeze ==
    /\ sPhase = "owner" /\ decision = "pending"
    /\ Mode # "noFreeze"
    /\ sPhase' = "frozen"
    /\ s' = IF Mode = "deleteFirst" THEN Zero ELSE s
    /\ UNCHANGED <<mod, idx, sent, n, base, caughtUp, decision, nOwns, acked>>

\* S sends a snapshot; N may or may not ingest it (the message can be lost).
BulkCopy ==
    /\ decision = "pending" /\ ~nOwns /\ sPhase = "owner"
    /\ sent' = idx
    /\ \/ n' = s /\ base' = idx
       \/ UNCHANGED <<n, base>>
    /\ UNCHANGED <<s, mod, idx, sPhase, caughtUp, decision, nOwns, acked>>

CatchUp ==
    /\ decision = "pending" /\ ~nOwns
    /\ IF Mode = "noFreeze" THEN sPhase = "owner" ELSE sPhase = "frozen"
    /\ LET from == IF Mode = "lastSentBase" THEN sent ELSE base
           changed == {k \in Keys : mod[k] > from /\ (Mode = "noTombstones" => s[k] # 0)}
       IN /\ Mode # "lastSentBase" => from = base   \* N checks the start
          /\ n' = [k \in Keys |-> IF k \in changed THEN s[k] ELSE n[k]]
          /\ base' = idx
          /\ caughtUp' = TRUE
    /\ UNCHANGED <<s, mod, idx, sent, sPhase, decision, nOwns, acked>>

CommitN ==
    /\ decision = "pending" /\ caughtUp
    /\ decision' = "N"
    /\ UNCHANGED <<s, mod, idx, sent, sPhase, n, base, caughtUp, nOwns, acked>>

Abort ==
    /\ decision = "pending"
    /\ decision' = "aborted"
    /\ UNCHANGED <<s, mod, idx, sent, sPhase, n, base, caughtUp, nOwns, acked>>

FinishS ==
    /\ sPhase # "moved"
    /\ \/ decision = "N" /\ sPhase' = "moved" /\ s' = Zero
       \/ decision = "aborted" /\ sPhase = "frozen" /\ sPhase' = "owner" /\ UNCHANGED s
    /\ UNCHANGED <<mod, idx, sent, n, base, caughtUp, decision, nOwns, acked>>

LearnN ==
    /\ decision = "N" /\ ~nOwns
    /\ nOwns' = TRUE
    /\ UNCHANGED <<s, mod, idx, sent, sPhase, n, base, caughtUp, decision, acked>>

Next ==
    \/ WriteS \/ WriteN \/ Freeze \/ BulkCopy \/ CatchUp
    \/ CommitN \/ Abort \/ FinishS \/ LearnN

Spec == Init /\ [][Next]_vars

\* At most one shard serves the range.
SingleOwner == ~(SServes /\ NServes)

\* Whoever serves the range has every acknowledged write and delete.
ServesLatest == (SServes => s = acked) /\ (NServes => n = acked)

\* Acknowledged writes and deletes survive at the shard that owns or will own
\* the range: N once the Config Server chose it, S otherwise.
NoLostWrite == IF decision = "N" THEN n = acked ELSE s = acked
=============================================================================
