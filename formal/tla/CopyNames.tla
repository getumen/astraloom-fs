------------------------------ MODULE CopyNames -------------------------------
(* Copies of one block that have names, so that a command can come late, from
   any former leader or from the leader of another range that had the block.

   The locations of a block have a version, which rises when they change. A
   copy that is made for version v is named v + 1. Its report is recorded only
   if the version still is v, and a DELETE names the copy it is for:

   - a server that holds a copy with a higher name refuses the new one; a
     lower one gets the higher name;
   - a DELETE removes the copy only if it has that name.

   A command that was sent, or could have been, and a report can come at any
   time, again, or never. Nothing here depends on who sends them, so no
   leader has to remember anything, or to be the only one. BlockLocations.tla
   needs one leader that remembers its copies and DELETEs; MovingBlocks.tla
   shows what goes wrong with two (MovingBlocks-DestCopies.cfg).

   - Named = FALSE: a DELETE removes whatever copy is there.
   - Ordered = FALSE: a server gives its copy the name in the last command.
   - Versioned = FALSE: a report is recorded in any version.

   Not modelled: copies that vanish or go bad (BlockAudit.tla), EC shards, and
   how the target of a copy is chosen. A copy whose report is refused stays
   on the server, unlisted, until another command names it. *)
EXTENDS Naturals

CONSTANTS Servers, Initial, MaxVersion, Named, Ordered, Versioned

None == 99

VARIABLES
    loc,      \* per version up to the current one, per server: the name of the
              \* listed copy, or None
    version,
    disk,     \* per server: the name of the copy it holds, or None
    deletes,  \* sent: [at, name]
    reports   \* copies made: [tgt, for]

vars == <<loc, version, disk, deletes, reports>>

Listed(v) == {s \in Servers : loc[v][s] # None}

Init ==
    /\ loc = [v \in {0} |-> [s \in Servers |-> IF s \in Initial THEN 0 ELSE None]]
    /\ version = 0
    /\ disk = loc[0]
    /\ deletes = {}
    /\ reports = {}

\* A server runs a command that some leader sent when the locations had the
\* version v. Every command that could have been sent then may come now. The
\* target may be a listed server, whose copy was bad.
Copy ==
    \E v \in 0..version, src \in Servers, tgt \in Servers :
        /\ v < MaxVersion
        /\ src # tgt
        /\ src \in Listed(v)
        /\ disk[src] # None
        /\ Ordered => disk[tgt] = None \/ disk[tgt] <= v + 1
        /\ disk' = [disk EXCEPT ![tgt] = v + 1]
        /\ reports' = reports \cup {[tgt |-> tgt, for |-> v]}
        /\ UNCHANGED <<loc, version, deletes>>

\* The command said which copy the new one replaces, if any.
Record ==
    \E r \in reports, rpl \in Servers \cup {"none"} :
        /\ version < MaxVersion
        /\ Versioned => version = r.for
        /\ rpl \in Listed(r.for) \cup {"none"}
        /\ r.tgt \in Listed(r.for) => rpl = r.tgt
        /\ version' = version + 1
        /\ LET now == loc[version]
               replaced == rpl # "none" /\ rpl # r.tgt /\ now[rpl] # None
               others == [s \in Servers |-> IF replaced /\ s = rpl THEN None ELSE now[s]]
               new == [others EXCEPT ![r.tgt] = r.for + 1]
           IN /\ loc' = [v \in 0..version + 1 |-> IF v <= version THEN loc[v] ELSE new]
              /\ deletes' = IF replaced
                            THEN deletes \cup {[at |-> rpl, name |-> now[rpl]]}
                            ELSE deletes
        /\ UNCHANGED <<disk, reports>>

Delete ==
    \E d \in deletes :
        /\ Named => disk[d.at] = d.name
        /\ disk' = [disk EXCEPT ![d.at] = None]
        /\ UNCHANGED <<loc, version, deletes, reports>>

Next == Copy \/ Record \/ Delete

Spec == Init /\ [][Next]_vars

\* Every listed server holds a copy, and no DELETE that was sent is for it.
Held == \A s \in Listed(version) :
    /\ disk[s] # None
    /\ Named => [at |-> s, name |-> disk[s]] \notin deletes
=============================================================================
