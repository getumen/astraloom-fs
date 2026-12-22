------------------------------ MODULE RoundSync -------------------------------
(* One node's driver of many Raft groups (docs/multi_raft.md, dfs/raftstore
   multi.rs): it lets every group decide on what has arrived, writes what all
   of them want to persist in one synced write, and only then sends their
   messages and applies what they committed.

   Raft.tla takes for granted that what a node says is on its disk. Here a
   group's decisions are numbered; a decision is a vote, or entries it says it
   has. HoldBack = FALSE sends a round's messages before the write: after a
   power failure the node has promised what it does not know. With
   SyncAll = FALSE the write leaves out a group whose turn came last.

   Not modelled: what the decisions are (Raft.tla), and applying
   (DiskState.tla). *)
EXTENDS Naturals

CONSTANTS Groups, MaxDecisions, MaxCrashes, HoldBack, SyncAll

VARIABLES
    memory,   \* decisions each group has made
    disk,     \* of those, how many are durable
    said,     \* the highest decision each group has told others of
    phase,    \* "decide" or "send"
    last,     \* the group that decided last in this round
    crashes

vars == <<memory, disk, said, phase, last, crashes>>

Init ==
    /\ memory = [g \in Groups |-> 0]
    /\ disk = [g \in Groups |-> 0]
    /\ said = [g \in Groups |-> 0]
    /\ phase = "decide"
    /\ last = "none"
    /\ crashes = 0

Decide(g) ==
    /\ phase = "decide"
    /\ memory[g] < MaxDecisions
    /\ memory' = [memory EXCEPT ![g] = @ + 1]
    /\ last' = g
    /\ said' = IF HoldBack THEN said ELSE [said EXCEPT ![g] = memory[g] + 1]
    /\ UNCHANGED <<disk, phase, crashes>>

Sync ==
    /\ phase = "decide"
    /\ last # "none"
    /\ disk' = [g \in Groups |-> IF ~SyncAll /\ g = last THEN disk[g] ELSE memory[g]]
    /\ phase' = "send"
    /\ UNCHANGED <<memory, said, last, crashes>>

Send ==
    /\ phase = "send"
    /\ said' = [g \in Groups |-> IF memory[g] > said[g] THEN memory[g] ELSE said[g]]
    /\ phase' = "decide"
    /\ last' = "none"
    /\ UNCHANGED <<memory, disk, crashes>>

Crash ==
    /\ crashes < MaxCrashes
    /\ memory' = disk
    /\ phase' = "decide"
    /\ last' = "none"
    /\ crashes' = crashes + 1
    /\ UNCHANGED <<disk, said>>

Next == Sync \/ Send \/ Crash \/ \E g \in Groups : Decide(g)

Spec == Init /\ [][Next]_vars

\* What a group has told others is on the disk.
PromisesKept == \A g \in Groups : said[g] <= disk[g]
=============================================================================
