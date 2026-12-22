----------------------------- MODULE MovingBlocks -----------------------------
(* The copies of a block while its file moves to another shard: by a
   cross-shard rename, or with a range that is split off (update_block_location
   in dfs/metaserver/src/master.rs).

   The source shard locks the file (the transaction record, or FreezeRange)
   and from then on hands over its metadata, block locations included, as it
   was at that moment. The source shard's leader may still get reports of
   block copies it scheduled before. Recording one replaces a listed server
   by another and sends the replaced server a DELETE.

   RefuseWhileLocked = FALSE is the former code: such a report was recorded in
   the metadata that is about to be dropped, and the DELETE was sent. With
   TRUE it changes nothing: the new copy stays unlisted, the old one stays.

   DestCopies = TRUE lets the destination shard place a copy on any server it
   does not list. It does not know of DELETEs the source shard sent before
   the lock and that have not run. This is a known gap: see formal/README.md.

   BlockLocations.tla covers one shard on its own. Servers are always live
   here, and commands and reports arrive, in any order. *)
EXTENDS Naturals, FiniteSets

CONSTANTS Servers, Initial, MaxCopies, RefuseWhileLocked, DestCopies

VARIABLES
    src,      \* locations the source shard lists
    handed,   \* locations handed to the destination, once locked
    dst,      \* locations the destination shard lists
    disk,     \* servers that hold the block
    copies,   \* copies made and not reported: [tgt, rpl]
    deletes,  \* servers the source shard sent a DELETE that has not run
    pc,       \* "serving", "locked", "created", "done"
    n         \* copies made so far

vars == <<src, handed, dst, disk, copies, deletes, pc, n>>

Init ==
    /\ src = Initial
    /\ handed = {}
    /\ dst = {}
    /\ disk = Initial
    /\ copies = {}
    /\ deletes = {}
    /\ pc = "serving"
    /\ n = 0

Locked == pc \in {"locked", "created"}

\* The source shard moves the copy on rpl to tgt; reported later.
Copy ==
    /\ n < MaxCopies
    /\ pc # "done"
    /\ \E rpl \in src, tgt \in Servers \ (src \cup deletes) :
         /\ ~\E c \in copies : c.tgt = tgt
         /\ disk' = disk \cup {tgt}
         /\ copies' = copies \cup {[tgt |-> tgt, rpl |-> rpl]}
    /\ n' = n + 1
    /\ UNCHANGED <<src, handed, dst, deletes, pc>>

\* A second copy meant to replace the same server finds it gone, and is added.
Report ==
    /\ \E c \in copies :
         /\ copies' = copies \ {c}
         /\ IF pc = "done" \/ (RefuseWhileLocked /\ Locked)
            THEN UNCHANGED <<src, deletes>>
            ELSE /\ src' = (src \ {c.rpl}) \cup {c.tgt}
                 /\ deletes' = deletes \cup ({c.rpl} \cap src)
    /\ UNCHANGED <<handed, dst, disk, pc, n>>

Delete ==
    /\ \E s \in deletes :
         /\ deletes' = deletes \ {s}
         /\ disk' = disk \ {s}
    /\ UNCHANGED <<src, handed, dst, copies, pc, n>>

Lock ==
    /\ pc = "serving"
    /\ handed' = src
    /\ pc' = "locked"
    /\ UNCHANGED <<src, dst, disk, copies, deletes, n>>

\* The move is given up: the source shard serves the file again.
Abort ==
    /\ pc = "locked"
    /\ handed' = {}
    /\ pc' = "serving"
    /\ UNCHANGED <<src, dst, disk, copies, deletes, n>>

Create ==
    /\ pc = "locked"
    /\ dst' = handed
    /\ pc' = "created"
    /\ UNCHANGED <<src, handed, disk, copies, deletes, n>>

Drop ==
    /\ pc = "created"
    /\ src' = {}
    /\ pc' = "done"
    /\ UNCHANGED <<handed, dst, disk, copies, deletes, n>>

DestCopy ==
    /\ DestCopies
    /\ n < MaxCopies
    /\ pc \in {"created", "done"}
    /\ \E s \in Servers \ dst :
         /\ dst' = dst \cup {s}
         /\ disk' = disk \cup {s}
    /\ n' = n + 1
    /\ UNCHANGED <<src, handed, copies, deletes, pc>>

Next == Copy \/ Report \/ Delete \/ Lock \/ Abort \/ Create \/ Drop \/ DestCopy

Spec == Init /\ [][Next]_vars

\* Every server listed now, or in the metadata on its way, holds the block.
Held == src \cup handed \cup dst \subseteq disk

=============================================================================
