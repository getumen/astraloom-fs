------------------------------ MODULE BlockAudit ------------------------------
(* Finding and replacing copies of a replicated block that are gone: a disk
   was replaced or lost files, or a late DELETE removed a copy
   (MovingBlocks-DestCopies.cfg). audit_copies and heal_under_replicated_blocks
   in dfs/metaserver/src/master.rs, CHECK in dfs/chunkserver.

   The Master lists the servers it believes hold the block. An audit asks a
   listed server whether it does; one that does not is marked bad. The healer
   copies the block from a good server to an unlisted one, which replaces the
   bad one, or, if every server is listed, to the bad one itself.

   Audit = FALSE is the former code: nothing asks. InPlace = FALSE is the
   former healer, which had no target when every server was listed.

   Answers may be old by the time they are recorded: asking and recording are
   two steps. So a good copy can be marked bad. Recheck: an audit also has the
   copies marked bad verified, and a good one loses its mark. Without it, a
   block whose only good copy is marked has nothing to heal from, for good.

   Two copies of the block can be under way. Disjoint: they are not about the
   same server, as target or as the one replaced. Without it, one copy can be
   made in place on a server that the other replaces and has deleted.

   Copies vanish at most MaxLost times, and never the last one: nothing could
   be done then. Servers are live; a copy whose source is gone fails, and any
   copy can be lost. *)
EXTENDS Naturals, FiniteSets

CONSTANTS Servers, Initial, MaxLost, Audit, InPlace, Recheck, Disjoint

VARIABLES
    loc,     \* servers the Master lists
    disk,    \* servers that hold the block
    bad,     \* servers whose copy the Master believes to be bad
    absent,  \* servers that answered "I do not have it", not yet recorded
    good,    \* servers that verified their copy, not yet recorded
    copies,  \* copies under way: [tgt, rpl], rpl = tgt for one in place
    deletes, \* servers told to delete their copy
    lost     \* copies that vanished so far

vars == <<loc, disk, bad, absent, good, copies, deletes, lost>>

Init ==
    /\ loc = Initial
    /\ disk = Initial
    /\ bad = {}
    /\ absent = {}
    /\ good = {}
    /\ copies = {}
    /\ deletes = {}
    /\ lost = 0

Vanish ==
    /\ lost < MaxLost
    /\ \E s \in disk \cap loc :
         /\ (disk \cap loc) \ {s} # {}
         /\ disk' = disk \ {s}
    /\ lost' = lost + 1
    /\ UNCHANGED <<loc, bad, absent, good, copies, deletes>>

Ask(s) ==
    /\ Audit
    /\ s \in loc \ disk
    /\ absent' = absent \cup {s}
    /\ UNCHANGED <<loc, disk, bad, good, copies, deletes, lost>>

Mark(s) ==
    /\ s \in absent
    /\ absent' = absent \ {s}
    /\ bad' = bad \cup {s}
    /\ UNCHANGED <<loc, disk, good, copies, deletes, lost>>

Verify(s) ==
    /\ Recheck
    /\ s \in loc \cap bad \cap disk
    /\ good' = good \cup {s}
    /\ UNCHANGED <<loc, disk, bad, absent, copies, deletes, lost>>

Clear(s) ==
    /\ s \in good
    /\ good' = good \ {s}
    /\ bad' = bad \ {s}
    /\ UNCHANGED <<loc, disk, absent, copies, deletes, lost>>

Busy == IF Disjoint THEN UNION {{c.tgt, c.rpl} : c \in copies} ELSE {c.tgt : c \in copies}

\* A bad server that is listed is replaced by a free one, or, if there is
\* none, by itself. Copies under way count as made.
Heal ==
    /\ Cardinality(loc \ bad) + Cardinality(copies) < Cardinality(Initial)
    /\ loc \ bad # {}
    /\ LET free == Servers \ (loc \cup deletes \cup {c.tgt : c \in copies})
           lostOnes == (loc \cap bad) \ Busy
       IN \/ \E t \in free, r \in lostOnes : copies' = copies \cup {[tgt |-> t, rpl |-> r]}
          \/ /\ InPlace
             /\ free = {}
             /\ \E r \in lostOnes \ deletes : copies' = copies \cup {[tgt |-> r, rpl |-> r]}
    /\ UNCHANGED <<loc, disk, bad, absent, good, deletes, lost>>

\* A copy is made from a server believed good, and recorded, which clears
\* what was believed of its target. It fails if that server has no copy.
Finish ==
    /\ \E c \in copies, src \in loc \ bad :
         /\ copies' = copies \ {c}
         /\ IF src \in disk
            THEN /\ disk' = disk \cup {c.tgt}
                 /\ loc' = IF c.rpl # c.tgt /\ c.rpl \in loc
                           THEN (loc \ {c.rpl}) \cup {c.tgt} ELSE loc \cup {c.tgt}
                 /\ bad' = bad \ {c.tgt, c.rpl}
                 /\ deletes' = IF c.rpl # c.tgt /\ c.rpl \in loc
                               THEN deletes \cup {c.rpl} ELSE deletes
            ELSE UNCHANGED <<disk, loc, bad, deletes>>
    /\ UNCHANGED <<absent, good, lost>>

\* The command, or the report of the copy, is lost, and the copy expires.
Lose ==
    /\ \E c \in copies : copies' = copies \ {c}
    /\ UNCHANGED <<loc, disk, bad, absent, good, deletes, lost>>

Delete(s) ==
    /\ s \in deletes
    /\ deletes' = deletes \ {s}
    /\ disk' = disk \ {s}
    /\ UNCHANGED <<loc, bad, absent, good, copies, lost>>

Next ==
    \/ Vanish \/ Heal \/ Finish \/ Lose
    \/ \E s \in Servers : Ask(s) \/ Mark(s) \/ Verify(s) \/ Clear(s) \/ Delete(s)

\* A copy that keeps failing is in the end tried from a good source: strong
\* fairness of a copy that succeeds.
FinishWell == Finish /\ disk' # disk

Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ WF_vars(Heal) /\ WF_vars(Finish) /\ SF_vars(FinishWell)
    /\ \A s \in Servers :
         /\ WF_vars(Ask(s)) /\ WF_vars(Mark(s))
         /\ WF_vars(Verify(s)) /\ WF_vars(Clear(s))
         /\ WF_vars(Delete(s))

\* Some listed server holds the block.
Readable == \E s \in loc : s \in disk

\* No listed copy is deleted.
NoDeleteOfListed == deletes \cap loc = {}

Whole == loc \subseteq disk /\ Cardinality(loc) = Cardinality(Initial)

\* Whatever vanished, the block ends with all its copies, all of them real.
HealsForGood == <>[]Whole
=============================================================================
