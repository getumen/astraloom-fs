------------------------------ MODULE KvPropose -------------------------------
(* Evaluating a request at the leader before proposing it (docs/multi_raft.md).

   Requests are read-modify-writes of one key: each reads the value, adds 1
   and proposes the result. The leader reads its applied state, not its log,
   so a request must not be evaluated while an earlier one on the key is in
   the log and not yet applied. Four rules ensure it:

   - Latch: a request holds the key's latch from its evaluation until its
     entry is applied;
   - HoldUntilApplied: not only until it is proposed;
   - WaitForTerm: a new leader evaluates nothing before it has applied the
     first entry (NoOp) of its own term. Latches are lost with the leader,
     and entries of former leaders may still commit;
   - SameTerm: a request is proposed only in the term it was evaluated in. The
     node may have lost its leadership and won it again in between, and
     another leader may have written the key.

   The log is the current leader's. Raft is abstracted to its guarantees: an
   election keeps the committed entries, may cut or keep the others, and
   entries commit in order, only once the leader's NoOp does. The new leader
   may have applied less than what is committed.

   Not modelled: range epochs, several keys, and exactly-once execution of
   retried requests (ClientDedup). *)
EXTENDS Naturals, Sequences

CONSTANTS Requests, MaxTerm, Latch, HoldUntilApplied, WaitForTerm, SameTerm

VARIABLES
    log,      \* the leader's entries: [req, val], req "noop" for a NoOp
    commit,   \* entries committed
    applied,  \* entries the leader has applied
    noop,     \* index of the leader's NoOp
    term,
    latch,    \* the request that holds the key's latch, or "free"
    pend,     \* evaluated, not yet proposed: [req, val]
    done      \* requests evaluated so far

vars == <<log, commit, applied, noop, term, latch, pend, done>>

\* The value after the first n entries of the log.
RECURSIVE Value(_)
Value(n) == IF n = 0 THEN 0
            ELSE IF log[n].req = "noop" THEN Value(n - 1) ELSE log[n].val

NoOp == [req |-> "noop", val |-> 0]

Init ==
    /\ log = <<NoOp>>
    /\ commit = 0
    /\ applied = 0
    /\ noop = 1
    /\ term = 1
    /\ latch = "free"
    /\ pend = {}
    /\ done = {}

Elect ==
    /\ term < MaxTerm
    /\ \E keep \in commit..Len(log), a \in 0..commit :
         /\ log' = Append(SubSeq(log, 1, keep), NoOp)
         /\ noop' = keep + 1
         /\ applied' = a
    /\ term' = term + 1
    /\ latch' = "free"
    /\ pend' = IF SameTerm THEN {} ELSE pend
    /\ UNCHANGED <<commit, done>>

Evaluate(r) ==
    /\ r \notin done
    /\ Latch => latch = "free"
    /\ WaitForTerm => applied >= noop
    /\ latch' = IF Latch THEN r ELSE latch
    /\ pend' = pend \cup {[req |-> r, val |-> Value(applied) + 1]}
    /\ done' = done \cup {r}
    /\ UNCHANGED <<log, commit, applied, noop, term>>

Propose ==
    /\ \E p \in pend :
         /\ log' = Append(log, p)
         /\ pend' = pend \ {p}
         /\ latch' = IF ~HoldUntilApplied /\ latch = p.req THEN "free" ELSE latch
    /\ UNCHANGED <<commit, applied, noop, term, done>>

Commit ==
    /\ \E n \in (commit + 1)..Len(log) : n >= noop /\ commit' = n
    /\ UNCHANGED <<log, applied, noop, term, latch, pend, done>>

Apply ==
    /\ applied < commit
    /\ applied' = applied + 1
    /\ latch' = IF log[applied + 1].req = latch THEN "free" ELSE latch
    /\ UNCHANGED <<log, commit, noop, term, pend, done>>

Next == Elect \/ Propose \/ Commit \/ Apply \/ \E r \in Requests : Evaluate(r)

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ applied <= commit
    /\ commit <= Len(log)
    /\ noop <= Len(log)
    /\ latch \in Requests \cup {"free"}

\* Every committed request saw the one before it: no update is lost.
NoLostUpdate ==
    \A i \in 1..commit : log[i].req # "noop" => log[i].val = Value(i - 1) + 1
=============================================================================
