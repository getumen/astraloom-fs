------------------------------ MODULE BlockAudit ------------------------------
(* Finding and replacing copies of a replicated block that are gone: a disk
   was replaced or lost files. audit_copies and heal_under_replicated_blocks in
   dfs/metaserver/src/meta/blocks.rs, CHECK in dfs/chunkserver.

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

   One copy of the block is under way at a time. Copies have names, as in
   CopyNames.tla: a new one on a server has a higher name than any before, and
   a DELETE is only for the copy with its name. So of the DELETEs on their way
   this model needs only the servers that still hold the copy it is for:
   a new copy there makes it do nothing. Named = FALSE: it deletes the new one.

   Copies vanish at most MaxLost times, and never the last one: nothing could
   be done then. Servers are live; a copy whose source is gone fails, and any
   copy can be lost. *)
EXTENDS Naturals, FiniteSets

CONSTANTS Servers, Initial, MaxLost, Audit, InPlace, Recheck, Named

VARIABLES
    loc,     \* servers the Master lists
    disk,    \* servers that hold the block
    bad,     \* servers whose copy the Master believes to be bad
    absent,  \* servers that answered "I do not have it", not yet recorded
    good,    \* servers that verified their copy, not yet recorded
    copies,  \* the copy under way, if any: [tgt, rpl], rpl = tgt for one in place
    deletes, \* servers told to delete the copy that they hold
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

\* A bad server that is listed is replaced by a free one, or, if there is
\* none, by itself.
Heal ==
    /\ copies = {}
    /\ Cardinality(loc \ bad) < Cardinality(Initial)
    /\ loc \ bad # {}
    /\ LET free == Servers \ loc
       IN \/ \E t \in free, r \in loc \cap bad : copies' = {[tgt |-> t, rpl |-> r]}
          \/ /\ InPlace
             /\ free = {}
             /\ \E r \in loc \cap bad : copies' = {[tgt |-> r, rpl |-> r]}
    /\ UNCHANGED <<loc, disk, bad, absent, good, deletes, lost>>

\* A copy is made from a server believed good, and recorded, which clears
\* what was believed of its target. It fails if that server has no copy.
Finish ==
    /\ \E c \in copies, src \in loc \ bad :
         /\ copies' = copies \ {c}
         /\ IF src \in disk
            THEN /\ disk' = disk \cup {c.tgt}
                 /\ loc' = (loc \ {c.rpl}) \cup {c.tgt}
                 /\ bad' = bad \ {c.tgt, c.rpl}
                 /\ deletes' = (IF Named THEN deletes \ {c.tgt} ELSE deletes)
                               \cup ({c.rpl} \cap (disk \ {c.tgt}))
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
