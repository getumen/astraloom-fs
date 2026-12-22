----------------------------- MODULE RenameSource -----------------------------
(* What a cross-shard rename moves when its source is overwritten meanwhile
   (rename in dfs/metaserver/src/master.rs, CreateTransactionRecord in
   simple_raft.rs).

   The handler reads the source to see that it exists, then creates the
   transaction record in Raft log order, which locks the source: an overwrite
   fails from then on. Between the two the source can be overwritten.

   ContentAtRead = TRUE is the former code: the destination got the content
   the handler had read, while the rename deleted the source as it was by
   then. With FALSE the record takes the content the source has when it is
   locked.

   RenameConcurrent.tla covers several renames, a delete and a create at the
   destination, with the read and the record as one step. *)
EXTENDS Naturals

CONSTANTS MaxVersion, ContentAtRead

VARIABLES
    src,      \* version at the source, 0 for none
    dst,      \* version at the destination, 0 for none
    latest,   \* the last version written
    read,     \* version the handler read, 0 before
    content,  \* version in the transaction record, 0 before
    pc        \* "idle", "read", "recorded", "created", "done"

vars == <<src, dst, latest, read, content, pc>>

Init ==
    /\ src = 1
    /\ dst = 0
    /\ latest = 1
    /\ read = 0
    /\ content = 0
    /\ pc = "idle"

Locked == pc \in {"recorded", "created"}

Overwrite ==
    /\ latest < MaxVersion
    /\ ~Locked
    /\ src' = latest + 1
    /\ latest' = latest + 1
    /\ UNCHANGED <<dst, read, content, pc>>

Read ==
    /\ pc = "idle"
    /\ read' = src
    /\ pc' = "read"
    /\ UNCHANGED <<src, dst, latest, content>>

Record ==
    /\ pc = "read"
    /\ content' = IF ContentAtRead THEN read ELSE src
    /\ pc' = "recorded"
    /\ UNCHANGED <<src, dst, latest, read>>

CreateDst ==
    /\ pc = "recorded"
    /\ dst' = content
    /\ pc' = "created"
    /\ UNCHANGED <<src, latest, read, content>>

DeleteSrc ==
    /\ pc = "created"
    /\ src' = 0
    /\ pc' = "done"
    /\ UNCHANGED <<dst, latest, read, content>>

Next == Overwrite \/ Read \/ Record \/ CreateDst \/ DeleteSrc

Spec == Init /\ [][Next]_vars

\* The last version written is at one of the two paths.
LatestKept == latest \in {src, dst}
=============================================================================
