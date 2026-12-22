---------------------------- MODULE SplitSnapshots ----------------------------
(* Which snapshots bring a node that is behind its replicas, when ranges that
   splits have made are split again (dfs/raftstore multi.rs).

   Range 1 has the keys 1 to 3. The first split makes range 2 of 2 and 3, the
   second range 3 of 3. Every other replica has applied both sooner or later;
   one node is behind. It gets there by the split entries, while the log still
   has them, or by snapshots. A snapshot that would make a replica is refused
   while another replica on the node has one of its keys (WaitForSplit in
   RangeSplit.tla).

   A range's snapshot is the state at which its log was cut last. With
   Fresh = FALSE that is what is sent. It may be from before a split, and
   overlap the range that the split made: if that one has its replica
   already, neither ever changes. With TRUE the leader cuts its log at what it
   has applied before it sends a snapshot. *)
EXTENDS Naturals

CONSTANT Fresh

Ranges == 1..3

VARIABLES
    splits,  \* splits that have happened: 0, 1 or 2
    cut,     \* per range: the number of splits its snapshot has seen
    keys     \* per range: the keys of its replica on the node, {} without one

vars == <<splits, cut, keys>>

\* The keys of range r after s splits.
At(s, r) ==
    CASE r = 1 -> IF s = 0 THEN {1, 2, 3} ELSE {1}
      [] r = 2 -> IF s = 0 THEN {} ELSE IF s = 1 THEN {2, 3} ELSE {2}
      [] r = 3 -> IF s = 2 THEN {3} ELSE {}

Init ==
    /\ splits = 0
    /\ cut = [r \in Ranges |-> 0]
    /\ keys = [r \in Ranges |-> At(0, r)]

\* Split s + 1, of range s + 1; the new range's log starts there.
DoSplit ==
    /\ splits < 2
    /\ splits' = splits + 1
    /\ cut' = [cut EXCEPT ![splits + 2] = splits + 1]
    /\ UNCHANGED keys

CutLog(r) ==
    /\ At(splits, r) # {}
    /\ cut' = [cut EXCEPT ![r] = splits]
    /\ UNCHANGED <<splits, keys>>

\* The node's replica of range s applies split s from the log.
ApplySplit(s) ==
    /\ s <= splits
    /\ keys[s] = At(s - 1, s)
    /\ cut[s] < s
    /\ keys' = [keys EXCEPT ![s] = At(s, s), ![s + 1] = At(s, s + 1)]
    /\ UNCHANGED <<splits, cut>>

Snapshot(r) ==
    LET sent == At(IF Fresh THEN splits ELSE cut[r], r) IN
    /\ sent # {}
    /\ keys[r] # sent
    /\ \* Only a replica that needs it gets one: its next entry is cut off.
       keys[r] = {} \/ cut[r] >= r
    /\ keys[r] = {} => \A o \in Ranges \ {r} : keys[o] \cap sent = {}
    /\ keys' = [keys EXCEPT ![r] = sent]
    /\ UNCHANGED <<splits, cut>>

Next ==
    \/ DoSplit
    \/ \E s \in 1..2 : ApplySplit(s)
    \/ \E r \in Ranges : CutLog(r) \/ Snapshot(r)

Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ \A s \in 1..2 : WF_vars(ApplySplit(s))
    /\ \A r \in Ranges : WF_vars(Snapshot(r))

Disjoint == \A a, b \in Ranges : a # b => keys[a] \cap keys[b] = {}

\* In the end the node has a replica of every range.
CatchesUp == <>[](\A r \in Ranges : keys[r] = At(splits, r))
=============================================================================
