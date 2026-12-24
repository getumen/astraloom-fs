----------------------------- MODULE MovingBlocks -----------------------------
(* The copies of a block while its file is renamed to a path in another range
   (dfs/metaserver/src/meta/rename.rs, meta/change.rs).

   The rename locks the file at the source, takes it in at the destination as
   the lock has it, block locations included, and then drops it at the source.
   The leader of either range may have copies made. A copy that is made for the
   version v of the locations is named v + 1, and is recorded only while the
   file is there, is not locked and still has that version. If it replaces
   another copy, that server gets a DELETE for the name of the replaced one.

   CopyNames.tla shows that commands and reports can come at any time and from
   anyone, if the versions of the locations are one history. This model shows
   that they are one when the file moves, and what goes wrong otherwise:

   - RefuseWhileLocked = FALSE: a copy is recorded at the source although the
     destination gets, or has, the version in the lock;
   - Named = FALSE: a DELETE of the source removes whatever copy is there, also
     one that the destination has listed since.

   Servers are always live here, and commands and reports arrive, in any
   order. *)
EXTENDS Naturals, FiniteSets

CONSTANTS Servers, Initial, MaxCopies, RefuseWhileLocked, Named

None == 99
Nowhere == [version |-> None, names |-> [s \in Servers |-> None]]

VARIABLES
    src,      \* the locations at the source: their version, and per server the
              \* name of its listed copy, or None
    handed,   \* those in the lock
    dst,      \* those at the destination
    disk,     \* per server: the name of the copy it holds, or None
    copies,   \* made and not reported: [by, tgt, rpl, for]
    deletes,  \* sent and not run: [at, name]
    pc,       \* "serving", "locked", "created", "done"
    n         \* copies made so far

vars == <<src, handed, dst, disk, copies, deletes, pc, n>>

Listed(l) == {s \in Servers : l.names[s] # None}

Init ==
    /\ src = [version |-> 0,
              names |-> [s \in Servers |-> IF s \in Initial THEN 0 ELSE None]]
    /\ handed = Nowhere
    /\ dst = Nowhere
    /\ disk = src.names
    /\ copies = {}
    /\ deletes = {}
    /\ pc = "serving"
    /\ n = 0

At(by) == IF by = "src" THEN src ELSE dst

\* A leader has the copy on rpl moved to tgt; it is reported later. A server
\* never takes a copy with a lower name than it has.
Copy(by) ==
    /\ n < MaxCopies
    /\ LET l == At(by)
           name == l.version + 1
       IN \E rpl \in Listed(l), tgt \in Servers \ Listed(l) :
            /\ disk[tgt] = None \/ disk[tgt] <= name
            /\ disk' = [disk EXCEPT ![tgt] = name]
            /\ copies' = copies \cup {[by |-> by, tgt |-> tgt, rpl |-> rpl, for |-> l.version]}
    /\ n' = n + 1
    /\ UNCHANGED <<src, handed, dst, deletes, pc>>

Locked(by) == by = "src" /\ pc \in {"locked", "created"}

Report ==
    /\ \E c \in copies :
         LET l == At(c.by)
             new == [version |-> c.for + 1,
                     names |-> [l.names EXCEPT ![c.rpl] = None, ![c.tgt] = c.for + 1]]
         IN /\ copies' = copies \ {c}
            /\ IF l.version = c.for /\ ~(RefuseWhileLocked /\ Locked(c.by))
               THEN /\ src' = IF c.by = "src" THEN new ELSE src
                    /\ dst' = IF c.by = "dst" THEN new ELSE dst
                    /\ deletes' = deletes \cup {[at |-> c.rpl, name |-> l.names[c.rpl]]}
               ELSE UNCHANGED <<src, dst, deletes>>
    /\ UNCHANGED <<handed, disk, pc, n>>

Delete ==
    /\ \E d \in deletes :
         /\ deletes' = deletes \ {d}
         /\ disk' = IF ~Named \/ disk[d.at] = d.name
                    THEN [disk EXCEPT ![d.at] = None] ELSE disk
    /\ UNCHANGED <<src, handed, dst, copies, pc, n>>

Lock ==
    /\ pc = "serving"
    /\ handed' = src
    /\ pc' = "locked"
    /\ UNCHANGED <<src, dst, disk, copies, deletes, n>>

\* The destination refuses the file: the source serves it again.
Abort ==
    /\ pc = "locked"
    /\ handed' = Nowhere
    /\ pc' = "serving"
    /\ UNCHANGED <<src, dst, disk, copies, deletes, n>>

Create ==
    /\ pc = "locked"
    /\ dst' = handed
    /\ pc' = "created"
    /\ UNCHANGED <<src, handed, disk, copies, deletes, n>>

Drop ==
    /\ pc = "created"
    /\ src' = Nowhere
    /\ handed' = Nowhere
    /\ pc' = "done"
    /\ UNCHANGED <<dst, disk, copies, deletes, n>>

Next == Copy("src") \/ Copy("dst") \/ Report \/ Delete \/ Lock \/ Abort \/ Create \/ Drop

Spec == Init /\ [][Next]_vars

\* Every server listed where the file is, or in the lock that hands it over,
\* holds a copy, and no DELETE on its way removes it.
Whole(l) == \A s \in Listed(l) :
    /\ disk[s] # None
    /\ \A d \in deletes : ~(d.at = s /\ (~Named \/ d.name = disk[s]))
Held ==
    /\ pc \in {"serving", "locked"} => Whole(src)
    /\ pc = "locked" => Whole(handed)
    /\ pc \in {"created", "done"} => Whole(dst)
=============================================================================
