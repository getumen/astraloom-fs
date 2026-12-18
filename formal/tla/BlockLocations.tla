---------------------------- MODULE BlockLocations ----------------------------
(* Block location tracking for one replicated block (dfs/metaserver/src/master.rs,
   dfs/chunkserver/src/bin/chunkserver.rs).

   The Master schedules a copy of the block from a listed live server to an
   unlisted one. The copy replaces the source (a move by the shuffler or
   balancer), a listed server the Master considers dead (the healer), or
   nothing. The command goes to the source in a heartbeat response; after
   copying, the source reports the copy, and the Master records it through
   Raft (update_block_location) and may queue a DELETE of the replaced copy.
   Servers run their commands in order; DELETE removes the local copy.

   Abstractions that keep the state space small (each only adds behaviours):
   - commands can be lost at any time (a crash, a dead server's queue being
     dropped), and so can reports; copies that run always succeed;
   - the Master may consider any server dead or live at any time;
   - the scheduler may pick any source, target and replaced server above, and
     may repeat a move before the first is recorded;
   - a deletion is confirmed as it runs (a later confirmation only keeps the
     server out of the copy targets longer).
   Leader changes are not modelled: the queues and Master state are one
   leader's.

   Fixed = FALSE models the current code: after recording a report, the
   Master deletes the replaced copy if that server is live and no longer
   listed while the new one is. Fixed = TRUE models the fix:
   - each copy command has an id; the Master keeps the copies it scheduled
     (pending) and records a report only if its id is pending, once; a
     pending copy may expire, and its report is then ignored;
   - the DELETE is sent only if the report replaced a listed copy, and not
     again while one is unconfirmed (deleting);
   - no copy goes to a server with a pending copy or an unconfirmed DELETE. *)
EXTENDS Naturals, Sequences

CONSTANTS Servers, Initial, MaxSchedule, Fixed

None == "none"

VARIABLES
    loc,      \* the Master's (Raft-committed) locations of the block
    disk,     \* servers that hold a copy
    live,     \* servers the Master considers live
    queue,    \* per server: commands sent to it and not yet run
    reports,  \* copies made and not yet recorded: [id, tgt, rpl]
    pending,  \* Fixed: copies scheduled, not yet recorded or expired: [id, tgt]
    deleting, \* Fixed: servers told to delete their copy, not yet confirmed
    sched     \* copies scheduled so far (also the last command id)

vars == <<loc, disk, live, queue, reports, pending, deleting, sched>>

Init ==
    /\ loc = Initial
    /\ disk = Initial
    /\ live = Servers
    /\ queue = [s \in Servers |-> <<>>]
    /\ reports = {}
    /\ pending = {}
    /\ deleting = {}
    /\ sched = 0

Targets ==
    (live \ loc) \ (IF Fixed THEN deleting \cup {c.tgt : c \in pending} ELSE {})

Schedule ==
    /\ sched < MaxSchedule
    /\ \E src \in loc \cap live, tgt \in Targets :
       \E rpl \in {src, None} \cup (loc \ live) :
         /\ queue' = [queue EXCEPT ![src] = Append(@, [id |-> sched + 1, tgt |-> tgt, rpl |-> rpl])]
         /\ pending' = IF Fixed THEN pending \cup {[id |-> sched + 1, tgt |-> tgt]} ELSE pending
    /\ sched' = sched + 1
    /\ UNCHANGED <<loc, disk, live, reports, deleting>>

\* A server runs its next command: a copy (which needs its own copy) or a delete.
Run(s) ==
    /\ queue[s] # <<>>
    /\ queue' = [queue EXCEPT ![s] = Tail(@)]
    /\ LET c == Head(queue[s]) IN
       IF c.tgt = None
       THEN /\ disk' = disk \ {s}
            /\ deleting' = deleting \ {s}
            /\ UNCHANGED reports
       ELSE /\ s \in disk
            /\ disk' = disk \cup {c.tgt}
            /\ reports' = reports \cup {c}
            /\ UNCHANGED deleting
    /\ UNCHANGED <<loc, live, pending, sched>>

\* update_block_location, then record_new_replicas may queue a DELETE.
Record ==
    \E r \in reports :
        LET replaced == r.rpl # None /\ r.rpl \in loc
            newLoc == IF replaced THEN (loc \ {r.rpl}) \cup {r.tgt} ELSE loc \cup {r.tgt}
            delete ==
                IF Fixed THEN replaced /\ r.rpl \in live /\ r.rpl \notin deleting
                ELSE r.rpl # None /\ r.rpl \notin newLoc /\ r.rpl \in live
        IN /\ Fixed => [id |-> r.id, tgt |-> r.tgt] \in pending
           /\ loc' = newLoc
           /\ reports' = reports \ {r}
           /\ pending' = pending \ {[id |-> r.id, tgt |-> r.tgt]}
           /\ IF delete
              THEN /\ queue' = [queue EXCEPT ![r.rpl] = Append(@, [id |-> 0, tgt |-> None, rpl |-> None])]
                   /\ deleting' = deleting \cup {r.rpl}
              ELSE UNCHANGED <<queue, deleting>>
           /\ UNCHANGED <<disk, live, sched>>

\* Something is lost: a command, a report, or (Fixed) a pending copy expires.
Lose ==
    /\ \/ /\ \E s \in Servers : queue[s] # <<>> /\ queue' = [queue EXCEPT ![s] = Tail(@)]
          /\ UNCHANGED <<reports, pending>>
       \/ /\ \E r \in reports : reports' = reports \ {r}
          /\ UNCHANGED <<queue, pending>>
       \/ /\ \E c \in pending : pending' = pending \ {c}
          /\ UNCHANGED <<queue, reports>>
    /\ UNCHANGED <<loc, disk, live, deleting, sched>>

\* The Master declares a server dead, or live again.
Liveness ==
    /\ \E s \in Servers : live' = IF s \in live THEN live \ {s} ELSE live \cup {s}
    /\ UNCHANGED <<loc, disk, queue, reports, pending, deleting, sched>>

Next == Schedule \/ Record \/ Lose \/ Liveness \/ \E s \in Servers : Run(s)

Spec == Init /\ [][Next]_vars

\* Every listed location holds the block: reads succeed, and the healer's
\* count of replicas is not an overcount.
LocationsHeld == loc \subseteq disk

\* Some listed location holds the block.
Readable == \E s \in loc : s \in disk
=============================================================================
