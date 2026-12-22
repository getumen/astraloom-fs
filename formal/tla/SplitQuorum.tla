----------------------------- MODULE SplitQuorum ------------------------------
(* The data a split moves to a new range must stay on a majority (dfs/raftstore
   multi.rs).

   A split commits once a majority has its entry in the log. Applying it makes
   the replica of the new range. A replica that installs a snapshot from after
   the split jumps over the entry: its copy of the moved keys is gone, and it
   makes no replica. If enough members of the majority do that, the new range
   is left on one node, which cannot even elect a leader.

   So a snapshot lists the splits that made the range what it is. A replica
   that has one of them in its log, not applied, knows by Raft's Log Matching
   that its log up to there is committed, and applies it before it installs
   anything.

   - ApplyFirst = FALSE: it installs the snapshot at once.
   - AllSplits = FALSE: the snapshot names the last split only.

   A replica may still jump over a split that is not in its log: it was not in
   the majority. The new range's leader sends it a snapshot (RangeSplit.tla).
   Entries are the same on all nodes: conflicting ones are Raft.tla's. *)
EXTENDS Naturals, FiniteSets

CONSTANTS Nodes, MaxIndex, Splits, ApplyFirst, AllSplits

VARIABLES
    holds,    \* per node: the last entry in its log (or snapshot)
    applied,  \* per node: the last entry applied
    commit,   \* the last committed entry
    made      \* per split: the nodes that made the new range's replica

vars == <<holds, applied, commit, made>>

Majority(S) == 2 * Cardinality(S) > Cardinality(Nodes)

Init ==
    /\ holds = [n \in Nodes |-> 0]
    /\ applied = [n \in Nodes |-> 0]
    /\ commit = 0
    /\ made = [s \in Splits |-> {}]

Append(n) ==
    /\ holds[n] < MaxIndex
    /\ holds' = [holds EXCEPT ![n] = @ + 1]
    /\ UNCHANGED <<applied, commit, made>>

Commit ==
    /\ commit < MaxIndex
    /\ Majority({n \in Nodes : holds[n] > commit})
    /\ commit' = commit + 1
    /\ UNCHANGED <<holds, applied, made>>

\* Node n applies its log up to i.
ApplyTo(n, i) ==
    /\ applied' = [applied EXCEPT ![n] = i]
    /\ made' = [s \in Splits |->
                  IF s > applied[n] /\ s <= i THEN made[s] \cup {n} ELSE made[s]]

Apply(n) ==
    /\ applied[n] < holds[n]
    /\ applied[n] < commit
    /\ ApplyTo(n, applied[n] + 1)
    /\ UNCHANGED <<holds, commit>>

\* A snapshot of what m has applied, which n's log does not reach.
Snapshot(n) ==
    \E m \in Nodes :
        LET j == applied[m]
            past == {s \in Splits : s <= j}
            named == IF AllSplits THEN past ELSE {s \in past : \A t \in past : t <= s}
            waiting == {s \in named : s > applied[n] /\ s <= holds[n]}
        IN /\ j > holds[n]
           /\ IF ApplyFirst /\ waiting # {}
              THEN /\ \E s \in waiting : (\A t \in waiting : t <= s) /\ ApplyTo(n, s)
                   /\ UNCHANGED holds
              ELSE /\ holds' = [holds EXCEPT ![n] = j]
                   /\ applied' = [applied EXCEPT ![n] = j]
                   /\ UNCHANGED made
           /\ UNCHANGED commit

Next == Commit \/ \E n \in Nodes : Append(n) \/ Apply(n) \/ Snapshot(n)

Spec == Init /\ [][Next]_vars

\* Once a split is committed, a majority has the new range's replica, or its
\* log makes it.
OnAMajority ==
    \A s \in Splits :
        s <= commit =>
            Majority({n \in Nodes : n \in made[s] \/ (holds[n] >= s /\ applied[n] < s)})
=============================================================================
