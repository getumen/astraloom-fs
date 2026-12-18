---------------------------- MODULE RenameConcurrent ----------------------------
(* Concurrent cross-shard renames of one source file, racing with a delete of
   the source and a create of the destination.

   Models the path locks of the 2PC in dfs/metaserver/src/master.rs and
   simple_raft.rs: a transaction record is created in Raft log order, and is
   created aborted when its source is missing, its destination exists, or
   another unfinished transaction holds either path. Delete and create fail on
   a locked path. With Locked = FALSE the checks are the former ones (source
   present, destination absent, no locks); TLC finds that two renames, or a
   rename and a delete, can then both succeed.

   Each step is one Raft apply on one shard, so it is atomic. Crashes, lost
   replies and recovery are covered by Rename.tla; here every message arrives. *)
EXTENDS Naturals, FiniteSets

CONSTANTS Tx,      \* concurrent rename transactions of Src -> Dst
          Locked   \* TRUE: path locks (current design); FALSE: former checks

VARIABLES
    src,    \* content of the source path: "v1" (the original file) or "none"
    dst,    \* content of the destination: "none", "v1" (renamed) or "v2" (created)
    coord,  \* coordinator record per tx: "idle", "prepared", "committed", "aborted"
    part,   \* participant record per tx: "absent", "prepared", "committed", "aborted"
    reply,  \* reply to the client per tx: "none", "ok", "fail"
    del,    \* concurrent delete of the source: "idle", "ok", "fail"
    crt     \* concurrent create of the destination: "idle", "ok", "fail"

vars == <<src, dst, coord, part, reply, del, crt>>

Unfinished(s) == s = "prepared"
\* The source is held by another unfinished coordinator record.
SrcLockedFor(t) == \E u \in Tx \ {t} : Unfinished(coord[u])
\* The destination is held by an unfinished participant record.
DstLockedFor(t) == \E u \in Tx \ {t} : Unfinished(part[u])

Init ==
    /\ src = "v1"
    /\ dst = "none"
    /\ coord = [t \in Tx |-> "idle"]
    /\ part = [t \in Tx |-> "absent"]
    /\ reply = [t \in Tx |-> "none"]
    /\ del = "idle"
    /\ crt = "idle"

Abort(t) ==
    /\ coord' = [coord EXCEPT ![t] = "aborted"]
    /\ reply' = [reply EXCEPT ![t] = "fail"]

\* Coordinator creates its record (source shard). The rename carries the
\* source's metadata, here always "v1".
Begin(t) ==
    /\ coord[t] = "idle"
    /\ IF src = "v1" /\ (Locked => ~SrcLockedFor(t))
       THEN /\ coord' = [coord EXCEPT ![t] = "prepared"]
            /\ UNCHANGED <<reply>>
       ELSE Abort(t)
    /\ UNCHANGED <<src, dst, part, del, crt>>

\* Participant creates its record (destination shard).
Prepare(t) ==
    /\ coord[t] = "prepared"
    /\ part[t] = "absent"
    /\ IF dst = "none" /\ (Locked => ~DstLockedFor(t))
       THEN /\ part' = [part EXCEPT ![t] = "prepared"]
            /\ UNCHANGED <<coord, reply>>
       ELSE /\ part' = [part EXCEPT ![t] = "aborted"]
            /\ Abort(t)
    /\ UNCHANGED <<src, dst, del, crt>>

\* Participant applies the create; an existing destination is skipped
\* ("idempotent skip" in ApplyTransactionOperation).
Commit(t) ==
    /\ coord[t] = "prepared"
    /\ part[t] = "prepared"
    /\ part' = [part EXCEPT ![t] = "committed"]
    /\ dst' = IF dst = "none" THEN "v1" ELSE dst
    /\ UNCHANGED <<src, coord, reply, del, crt>>

\* Coordinator deletes the source after the participant committed, then replies.
Finish(t) ==
    /\ coord[t] = "prepared"
    /\ part[t] = "committed"
    /\ src' = "none"
    /\ coord' = [coord EXCEPT ![t] = "committed"]
    /\ reply' = [reply EXCEPT ![t] = "ok"]
    /\ UNCHANGED <<dst, part, del, crt>>

\* A client deletes the source (source shard).
Delete ==
    /\ del = "idle"
    /\ IF src = "v1" /\ (Locked => ~SrcLockedFor("none"))
       THEN /\ src' = "none"
            /\ del' = "ok"
       ELSE /\ del' = "fail"
            /\ UNCHANGED src
    /\ UNCHANGED <<dst, coord, part, reply, crt>>

\* A client creates the destination with other content (destination shard).
Create ==
    /\ crt = "idle"
    /\ IF dst = "none" /\ (Locked => ~DstLockedFor("none"))
       THEN /\ dst' = "v2"
            /\ crt' = "ok"
       ELSE /\ crt' = "fail"
            /\ UNCHANGED dst
    /\ UNCHANGED <<src, coord, part, reply, del>>

Next ==
    \/ \E t \in Tx : Begin(t) \/ Prepare(t) \/ Commit(t) \/ Finish(t)
    \/ Delete
    \/ Create

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ src \in {"v1", "none"}
    /\ dst \in {"none", "v1", "v2"}
    /\ coord \in [Tx -> {"idle", "prepared", "committed", "aborted"}]
    /\ part \in [Tx -> {"absent", "prepared", "committed", "aborted"}]
    /\ reply \in [Tx -> {"none", "ok", "fail"}]
    /\ del \in {"idle", "ok", "fail"}
    /\ crt \in {"idle", "ok", "fail"}

\* The original file is moved or deleted at most once: at most one of the
\* renames and the delete reports success.
AtMostOneWinner ==
    Cardinality({t \in Tx : reply[t] = "ok"}) + (IF del = "ok" THEN 1 ELSE 0) <= 1

\* The original content survives unless a delete of it succeeded.
NoDataLoss == del = "ok" \/ src = "v1" \/ dst = "v1"

\* A successful rename put the original content at the destination.
RenameMovesContent == (\E t \in Tx : reply[t] = "ok") => dst = "v1"

Quiescent == \A t \in Tx : coord[t] \in {"idle", "committed", "aborted"}

\* Once no rename is in flight, the original content is in at most one place
\* (a deleted file is not resurrected next to a renamed copy).
NoDuplication == Quiescent => ~(src = "v1" /\ dst = "v1")
=============================================================================
