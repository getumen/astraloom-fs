------------------------------ MODULE RangeSplit ------------------------------
(* Splitting a range inside its Raft group (docs/multi_raft.md, dfs/raftstore
   multi.rs), seen from one key that moves to the new range on the right.

   The split is an entry of the left range. A replica that applies it creates
   its replica of the right range over the keys that are already there, and
   from then on the left range does not touch them. The two logs are the
   committed ones: Raft is abstracted to replicas that apply a prefix, or
   jump ahead by a snapshot.

   - CheckVersion: a write carries the version of the range it was evaluated
     in, and applying it after a split refuses it. It is in the log after the
     split if it was evaluated before and proposed after.
   - WaitForSplit: a replica of the right range is not created by a snapshot
     while the node's left replica still has the keys.
   - CreateBySnapshot: but it is once the left one does not: a left replica
     that jumps over the split by a snapshot never applies the entry.

   Writes are read-modify-writes of the key, evaluated one at a time per range
   (KvPropose.tla) by a replica that has applied everything. *)
EXTENDS Integers, Sequences

CONSTANTS Nodes, MaxWrites, CheckVersion, WaitForSplit, CreateBySnapshot

VARIABLES
    left,    \* the left range's log: [op |-> "write", val, late] or "split"
    right,   \* the right range's log: values
    lapp,    \* per node: entries of the left log applied
    rapp,    \* per node: entries of the right log applied, -1 without replica
    val,     \* per node: the key's value on disk
    lpend,   \* a write evaluated in the left range: its value, or 0
    rpend,
    writes

vars == <<left, right, lapp, rapp, val, lpend, rpend, writes>>

Split == [op |-> "split", val |-> 0, late |-> FALSE]
IsSplit(e) == e.op = "split"
HasSplit == \E i \in 1..Len(left) : IsSplit(left[i])
SplitAt == CHOOSE i \in 1..Len(left) : IsSplit(left[i])
\* Whether node n's left replica still has the key.
Holds(n) == IF HasSplit THEN lapp[n] < SplitAt ELSE TRUE

RECURSIVE LeftValue(_)
\* The key's value after i entries of the left log, as far as it has the key.
LeftValue(i) ==
    IF i = 0 THEN 0
    ELSE IF IsSplit(left[i]) \/ left[i].late THEN LeftValue(i - 1) ELSE left[i].val

RightValue(i) == IF i = 0 THEN LeftValue(Len(left)) ELSE right[i]

Init ==
    /\ left = <<>>
    /\ right = <<>>
    /\ lapp = [n \in Nodes |-> 0]
    /\ rapp = [n \in Nodes |-> -1]
    /\ val = [n \in Nodes |-> 0]
    /\ lpend = 0
    /\ rpend = 0
    /\ writes = 0

EvaluateLeft ==
    /\ writes < MaxWrites
    /\ lpend = 0
    /\ \E n \in Nodes : lapp[n] = Len(left) /\ Holds(n) /\ lpend' = val[n] + 1
    /\ writes' = writes + 1
    /\ UNCHANGED <<left, right, lapp, rapp, val, rpend>>

\* The latch is held until the entry is applied: the next evaluation needs a
\* replica that has applied it.
ProposeLeft ==
    /\ lpend # 0
    /\ left' = Append(left, [op |-> "write", val |-> lpend, late |-> HasSplit])
    /\ lpend' = 0
    /\ UNCHANGED <<right, lapp, rapp, val, rpend, writes>>

ProposeSplit ==
    /\ ~HasSplit
    /\ left' = Append(left, Split)
    /\ UNCHANGED <<right, lapp, rapp, val, lpend, rpend, writes>>

ApplyLeft(n) ==
    /\ lapp[n] < Len(left)
    /\ LET e == left[lapp[n] + 1] IN
         /\ rapp' = IF IsSplit(e) THEN [rapp EXCEPT ![n] = 0] ELSE rapp
         /\ val' = IF e.op = "write" /\ ~(CheckVersion /\ e.late)
                   THEN [val EXCEPT ![n] = e.val] ELSE val
    /\ lapp' = [lapp EXCEPT ![n] = @ + 1]
    /\ UNCHANGED <<left, right, lpend, rpend, writes>>

\* A snapshot of the left range, as another replica has it.
SnapshotLeft(n) ==
    /\ \E m \in Nodes :
         /\ lapp[m] > lapp[n]
         /\ lapp' = [lapp EXCEPT ![n] = lapp[m]]
         /\ val' = IF Holds(m) THEN [val EXCEPT ![n] = val[m]]
                   ELSE IF Holds(n) THEN [val EXCEPT ![n] = 0] ELSE val
    /\ UNCHANGED <<left, right, rapp, lpend, rpend, writes>>

EvaluateRight ==
    /\ writes < MaxWrites
    /\ rpend = 0
    /\ \E n \in Nodes : rapp[n] = Len(right) /\ rpend' = val[n] + 1
    /\ writes' = writes + 1
    /\ UNCHANGED <<left, right, lapp, rapp, val, lpend>>

ProposeRight ==
    /\ rpend # 0
    /\ right' = Append(right, rpend)
    /\ rpend' = 0
    /\ UNCHANGED <<left, lapp, rapp, val, lpend, writes>>

ApplyRight(n) ==
    /\ rapp[n] >= 0
    /\ rapp[n] < Len(right)
    /\ val' = [val EXCEPT ![n] = right[rapp[n] + 1]]
    /\ rapp' = [rapp EXCEPT ![n] = @ + 1]
    /\ UNCHANGED <<left, right, lapp, lpend, rpend, writes>>

SnapshotRight(n) ==
    /\ \/ rapp[n] >= 0
       \/ CreateBySnapshot /\ (WaitForSplit => ~Holds(n))
    /\ \E m \in Nodes :
         /\ rapp[m] > rapp[n]
         /\ rapp' = [rapp EXCEPT ![n] = rapp[m]]
         /\ val' = [val EXCEPT ![n] = val[m]]
    /\ UNCHANGED <<left, right, lapp, lpend, rpend, writes>>

Next ==
    \/ EvaluateLeft \/ ProposeLeft \/ ProposeSplit \/ EvaluateRight \/ ProposeRight
    \/ \E n \in Nodes :
         ApplyLeft(n) \/ SnapshotLeft(n) \/ ApplyRight(n) \/ SnapshotRight(n)

Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ \A n \in Nodes :
         WF_vars(ApplyLeft(n)) /\ WF_vars(ApplyRight(n)) /\ WF_vars(SnapshotRight(n))

\* Every write of the right range saw the one before it, the first the last
\* one of the left range.
NoLostUpdate == \A i \in 1..Len(right) : right[i] = RightValue(i - 1) + 1

\* A key belongs to at most one replica on a node.
OneOwner == \A n \in Nodes : ~(Holds(n) /\ rapp[n] >= 0)

\* And has the value its owner's log gives it.
RightState == \A n \in Nodes : rapp[n] >= 0 => val[n] = RightValue(rapp[n])

\* After a split every node gets its replica of the right range.
AllCreated == [](HasSplit => <>(\A n \in Nodes : rapp[n] >= 0))
=============================================================================
