----------------------------- MODULE RangeMerge ------------------------------
(* Merging a range into its left neighbour (docs/multi_raft.md, "Merging").

   Both ranges have the same members. Each has a log of its own; Raft is
   abstracted to the committed log and how much of it each node has applied.

   1. The right range is frozen by an entry in its log: writes after it do
      nothing.
   2. When every member has applied that, the leader of the left range proposes
      Merge, for the freeze that it saw. A node
      that applies it takes its own replica of the right range as it is into the
      left one: no data is sent.
   3. Or the merge is given up: by an entry in the left log for this freeze,
      after which no Merge for it does anything, also one that is proposed
      later. Only then is the right range thawed.

   Proposals can be committed late, or never.

   - AllApplied = FALSE: a majority that has applied the freeze is enough.
   - GiveUpFirst = FALSE: the right range is thawed without the entry in the
     left log.
   - Remembered = FALSE: giving up only raises the version of the left range,
     and a Merge is for a version. One that is proposed after that for the same
     freeze is then taken. This was the first design.

   - RefuseReads = FALSE: a frozen range answers reads. Its leader can still
     have a majority when the left range takes new writes for its keys.

   Entries that would change nothing when they are applied (a write to a frozen
   range, a Merge that was given up) are left out of the logs.

   Not modelled: changes of members, which neither range takes meanwhile, and
   splits, which raise the version of a range, and after which no Merge that was
   proposed before does anything. *)
EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS Nodes, MaxWrites, MaxFreezes, AllApplied, GiveUpFirst, Remembered, RefuseReads

VARIABLES
    right,     \* its committed log: "w" (a write), "freeze", "thaw"
    left,      \* its committed log: [kind, freeze, version]
    pending,   \* Merges that were proposed and may be committed yet
    rApplied,  \* per node: entries of the right log applied
    lApplied,  \* per node
    merged,    \* per node: the writes its replica had when it took it in, or -1
    answered   \* writes that did something, so that clients were told so

vars == <<right, left, pending, rApplied, lApplied, merged, answered>>

Maj(S) == 2 * Cardinality(S) > Cardinality(Nodes)

\* The state of the right range after n entries: frozen or not, writes that did
\* something, and the index of the last freeze.
RECURSIVE Right(_)
Right(n) ==
    IF n = 0 THEN [frozen |-> FALSE, writes |-> 0, at |-> 0]
    ELSE LET s == Right(n - 1) IN
         CASE right[n] = "w"      -> IF s.frozen THEN s ELSE [s EXCEPT !.writes = @ + 1]
           [] right[n] = "freeze" -> IF s.frozen THEN s ELSE [s EXCEPT !.frozen = TRUE, !.at = n]
           [] right[n] = "thaw"   -> [s EXCEPT !.frozen = FALSE]

\* The state of the left range after n entries: its version, whether it has the
\* right one, and the last freeze for which it gave up.
RECURSIVE Left(_)
Left(n) ==
    IF n = 0 THEN [version |-> 0, has |-> FALSE, gaveUp |-> 0]
    ELSE LET s == Left(n - 1)
             e == left[n] IN
         IF s.has THEN s
         ELSE IF e.kind = "giveUp"
              THEN [s EXCEPT !.version = @ + 1, !.gaveUp = e.freeze]
         ELSE IF Remembered /\ e.freeze <= s.gaveUp THEN s
         ELSE IF ~Remembered /\ e.version # s.version THEN s
         ELSE [s EXCEPT !.has = TRUE]

RNow == Right(Len(right))
LNow == Left(Len(left))

Init ==
    /\ right = <<>>
    /\ left = <<>>
    /\ pending = {}
    /\ rApplied = [n \in Nodes |-> 0]
    /\ lApplied = [n \in Nodes |-> 0]
    /\ merged = [n \in Nodes |-> -1]
    /\ answered = 0

\* The right range still works as long as a majority has not taken it in.
RightWorks == Maj({n \in Nodes : merged[n] = -1})

Commit(e) ==
    /\ RightWorks
    /\ right' = Append(right, e)
    /\ UNCHANGED <<left, pending, rApplied, lApplied, merged>>

Count(S, x) == Cardinality({i \in 1..Len(S) : S[i] = x})

Write ==
    /\ Count(right, "w") < MaxWrites
    /\ ~RNow.frozen
    /\ Commit("w")
    /\ answered' = answered + 1

Freeze ==
    /\ Count(right, "freeze") < MaxFreezes
    /\ ~RNow.frozen
    /\ Commit("freeze")
    /\ UNCHANGED answered

\* Whether a Merge still does something, after the left log `gaveUp` and has
\* this version.
Live(p, gaveUp, version) ==
    IF Remembered THEN p.freeze > gaveUp ELSE p.version = version

\* The leader of the left range has seen the freeze on the nodes, and reads the
\* version of its own range.
Propose ==
    /\ RNow.frozen
    /\ ~LNow.has
    /\ Live([freeze |-> RNow.at, version |-> LNow.version], LNow.gaveUp, LNow.version)
    /\ LET there == {n \in Nodes : rApplied[n] >= RNow.at}
       IN IF AllApplied THEN there = Nodes ELSE Maj(there)
    /\ pending' = pending \cup {[kind |-> "merge", freeze |-> RNow.at, version |-> LNow.version]}
    /\ UNCHANGED <<right, left, rApplied, lApplied, merged, answered>>

CommitMerge ==
    \E p \in pending :
        /\ ~LNow.has
        /\ pending' = pending \ {p}
        /\ left' = Append(left, p)
        /\ UNCHANGED <<right, rApplied, lApplied, merged, answered>>

GiveUp ==
    /\ RNow.frozen
    /\ ~LNow.has
    /\ LNow.gaveUp # RNow.at \* again would change nothing
    /\ left' = Append(left, [kind |-> "giveUp", freeze |-> RNow.at, version |-> LNow.version])
    /\ pending' = {p \in pending : Live(p, RNow.at, LNow.version + 1)}
    /\ UNCHANGED <<right, rApplied, lApplied, merged, answered>>

\* Whoever thaws the right range has seen that the left one gave up after this
\* freeze, and has not merged.
Thaw ==
    /\ RNow.frozen
    /\ ~LNow.has
    /\ GiveUpFirst => \E i \in 1..Len(left) :
                         left[i].kind = "giveUp" /\ left[i].freeze = RNow.at
    /\ Commit("thaw")
    /\ UNCHANGED answered

ApplyRight(n) ==
    /\ merged[n] = -1
    /\ rApplied[n] < Len(right)
    /\ rApplied' = [rApplied EXCEPT ![n] = @ + 1]
    /\ UNCHANGED <<right, left, pending, lApplied, merged, answered>>

ApplyLeft(n) ==
    /\ lApplied[n] < Len(left)
    /\ lApplied' = [lApplied EXCEPT ![n] = @ + 1]
    /\ merged' = IF merged[n] = -1 /\ Left(lApplied[n] + 1).has
                 THEN [merged EXCEPT ![n] = Right(rApplied[n]).writes] ELSE merged
    /\ UNCHANGED <<right, left, pending, rApplied, answered>>

Next ==
    \/ Write \/ Freeze \/ Propose \/ CommitMerge \/ GiveUp \/ Thaw
    \/ \E n \in Nodes : ApplyRight(n) \/ ApplyLeft(n)

Spec == Init /\ [][Next]_vars

\* Every node takes the right range in with every write that was answered.
NothingLost == \A n \in Nodes : merged[n] # -1 => merged[n] = answered

\* What is merged takes no writes of its own any more.
OneOwner == LNow.has => RNow.frozen

\* A node that leads the right range and has applied its log, with a majority
\* that confirms it, answers reads.
Answers(n) ==
    /\ merged[n] = -1
    /\ RightWorks
    /\ rApplied[n] = Len(right)
    /\ ~(RefuseReads /\ Right(rApplied[n]).frozen)

\* It does not once a node has taken the range in, and can write to its keys.
NoOldReads ==
    (\E m \in Nodes : merged[m] # -1) => \A n \in Nodes : ~Answers(n)

\* A merge can happen: violated on purpose (RangeMerge-Happens.cfg).
NeverMerges == \E n \in Nodes : merged[n] = -1

Symmetry == Permutations(Nodes)
=============================================================================
