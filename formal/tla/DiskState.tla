------------------------------ MODULE DiskState -------------------------------
(* The state machine of one replica on disk, beside its Raft log
   (dfs/raftstore: raft.rs, raft_kv.rs), over power failures.

   Raft's writes are synced. Applying an entry is not: it writes the entry's
   changes and the applied index, and after a power failure the log applies
   again what was lost. The database writes to one write-ahead log, so a
   failure loses a suffix of the unsynced writes, and a sync makes every
   earlier write durable.

   The state is the sequence of the entries applied, so that applying one
   twice or leaving one out shows.

   Three rules, and what breaks without each:
   - OneBatch: the changes and the applied index are one write;
   - OneLog: the state and the Raft log are in one database. In two, cutting
     the log could become durable before the state it was cut for;
   - AtomicInstall: installing a leader's snapshot replaces the state and the
     Raft log's start in one write.

   Not modelled: other replicas (Raft.tla), and several ranges in the
   database, whose writes only add syncs. *)
EXTENDS Naturals, Sequences

CONSTANTS MaxIndex, MaxCrashes, OneBatch, OneLog, AtomicInstall

VARIABLES
    raft,     \* durable: [first |-> entries cut, last |-> last entry in the log]
    writes,   \* unsynced writes to the state: a sequence of [state, applied]
    disk,     \* the synced state: [state, applied]
    half,     \* an apply or install between its two writes, or "no"
    crashes

vars == <<raft, writes, disk, half, crashes>>

Upto(n) == [i \in 1..n |-> i]

\* The state as the running process sees it.
Now == IF writes = <<>> THEN disk ELSE writes[Len(writes)]

Init ==
    /\ raft = [first |-> 0, last |-> 0]
    /\ writes = <<>>
    /\ disk = [state |-> <<>>, applied |-> 0]
    /\ half = "no"
    /\ crashes = 0

\* A synced write to the Raft log makes the earlier writes to the state
\* durable, if they are in the same database.
SyncRaft(r) ==
    /\ raft' = r
    /\ IF OneLog THEN disk' = Now /\ writes' = <<>> ELSE UNCHANGED <<disk, writes>>

AppendEntry ==
    /\ half = "no"
    /\ raft.last < MaxIndex
    /\ SyncRaft([raft EXCEPT !.last = @ + 1])
    /\ UNCHANGED <<half, crashes>>

\* Applies the next entry: it is in the log, and taken to be committed.
Apply ==
    /\ half = "no"
    /\ Now.applied < raft.last
    /\ LET next == Append(Now.state, Now.applied + 1) IN
         IF OneBatch
         THEN /\ writes' = Append(writes, [state |-> next, applied |-> Now.applied + 1])
              /\ half' = "no"
         ELSE /\ writes' = Append(writes, [state |-> next, applied |-> Now.applied])
              /\ half' = "apply"
    /\ UNCHANGED <<raft, disk, crashes>>

ApplyRest ==
    /\ half = "apply"
    /\ writes' = Append(writes, [Now EXCEPT !.applied = @ + 1])
    /\ half' = "no"
    /\ UNCHANGED <<raft, disk, crashes>>

\* Cuts the log up to what is applied.
Compact ==
    /\ half = "no"
    /\ Now.applied > raft.first
    /\ SyncRaft([raft EXCEPT !.first = Now.applied])
    /\ UNCHANGED <<half, crashes>>

\* A leader's snapshot at n, past this replica's log.
Install ==
    /\ half = "no"
    /\ \E n \in (raft.last + 1)..MaxIndex :
         LET new == [state |-> Upto(n), applied |-> n] IN
         /\ raft' = [first |-> n, last |-> n]
         /\ IF AtomicInstall
            THEN disk' = new /\ writes' = <<>> /\ half' = "no"
            ELSE /\ IF OneLog THEN disk' = Now /\ writes' = <<>>
                    ELSE UNCHANGED <<disk, writes>>
                 /\ half' = "install"
    /\ UNCHANGED crashes

InstallRest ==
    /\ half = "install"
    /\ disk' = [state |-> Upto(raft.first), applied |-> raft.first]
    /\ writes' = <<>>
    /\ half' = "no"
    /\ UNCHANGED <<raft, crashes>>

\* Some first k of the unsynced writes survive.
Crash ==
    /\ crashes < MaxCrashes
    /\ \E k \in 0..Len(writes) :
         disk' = IF k = 0 THEN disk ELSE writes[k]
    /\ writes' = <<>>
    /\ half' = "no"
    /\ crashes' = crashes + 1
    /\ UNCHANGED raft

Next ==
    AppendEntry \/ Apply \/ ApplyRest \/ Compact \/ Install \/ InstallRest \/ Crash

Spec == Init /\ [][Next]_vars

\* Every entry up to the applied index was applied once, in order.
AppliedOnce == half = "no" => Now.state = Upto(Now.applied)

\* What is not applied is still in the log: the replica can go on.
NothingMissing == half = "no" => Now.applied >= raft.first /\ Now.applied <= raft.last
=============================================================================
