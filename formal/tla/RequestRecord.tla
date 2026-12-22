----------------------------- MODULE RequestRecord ----------------------------
(* Answers to requests kept beside the path they are about, and generations
   (docs/multi_raft.md, "What a path has").

   Requests on one path: puts, which publish a new version, and deletes. A
   client gives a request a stamp and sends it again until it has the answer,
   so attempts can arrive at any time, however late, and in any order. The
   leader evaluates them one at a time (KvPropose.tla): an attempt whose
   request has a record gets the recorded answer; any other one is executed,
   and its changes and its record are one batch.

   Records must go at some time. The range has a floor, a replicated number
   that only rises. A record goes once its stamp is not above the floor, and
   an attempt that is not above the floor and has no record is refused. No
   clock is trusted: a stamp, the clock a generation is taken from, and how
   far the floor rises are arbitrary here.

   - Record = FALSE: attempts are executed as they come.
   - MoveRecords = FALSE: the records stay behind when the path moves to
     another range.
   - Refuse = FALSE: attempts are not compared with the floor.
   - MoveFloor = FALSE: the new range of the path starts with floor 0.
   - DropAbove = TRUE: a record can go before the floor has reached it.
   - Tombstone = FALSE: nothing is kept of a deleted file.
   - AboveFloor = FALSE: a generation need not be above the floor, although
     the record of a deletion goes when the floor reaches it. *)
EXTENDS Integers, FiniteSets

CONSTANTS Puts, Deletes, MaxStamp, MaxMoves,
          Record, MoveRecords, Refuse, MoveFloor, DropAbove, Tombstone, AboveFloor

Requests == Puts \cup Deletes
None == [r |-> "none", g |-> 0]

VARIABLES
    floor,    \* of the range that has the path
    stamp,    \* per request, 0 before it is sent
    file,     \* generation of the published version, 0 for none
    grave,    \* generation of the version deleted last, 0 for none
    records,  \* requests whose answer is recorded
    pend,     \* evaluated, not yet applied: the request, and a put's generation
    done,     \* per request: how often it was executed
    used,     \* versions there have been: request, execution, generation
    moves

vars == <<floor, stamp, file, grave, records, pend, done, used, moves>>

Max(a, b) == IF a > b THEN a ELSE b

Init ==
    /\ floor = 0
    /\ stamp = [r \in Requests |-> 0]
    /\ file = 0
    /\ grave = 0
    /\ records = {}
    /\ pend = None
    /\ done = [r \in Requests |-> 0]
    /\ used = {}
    /\ moves = 0

Send(r) ==
    /\ stamp[r] = 0
    /\ \E s \in 1..MaxStamp : stamp' = [stamp EXCEPT ![r] = s]
    /\ UNCHANGED <<floor, file, grave, records, pend, done, used, moves>>

\* An attempt is evaluated that is to be executed. The others change nothing.
Evaluate(r) ==
    /\ pend = None
    /\ stamp[r] # 0
    /\ r \notin records
    /\ Refuse => stamp[r] > floor
    /\ \E clock \in 0..MaxStamp :
         LET last == Max(Max(file, grave), IF AboveFloor THEN floor ELSE 0)
         IN pend' = [r |-> r, g |-> IF r \in Puts THEN Max(last + 1, clock) ELSE 0]
    /\ UNCHANGED <<floor, stamp, file, grave, records, done, used, moves>>

Apply ==
    /\ pend # None
    /\ LET r == pend.r IN
         /\ done' = [done EXCEPT ![r] = @ + 1]
         /\ records' = IF Record THEN records \cup {r} ELSE records
         /\ file' = pend.g
         /\ IF r \in Puts
            THEN used' = used \cup {<<r, done'[r], pend.g>>} /\ UNCHANGED grave
            ELSE /\ grave' = IF Tombstone THEN Max(grave, file) ELSE 0
                 /\ UNCHANGED used
    /\ pend' = None
    /\ UNCHANGED <<floor, stamp, moves>>

\* The leader was replaced, and the entry is lost.
Lose ==
    /\ pend # None
    /\ pend' = None
    /\ UNCHANGED <<floor, stamp, file, grave, records, done, used, moves>>

\* Needs no latch: it can come between an evaluation and its entry.
Raise ==
    /\ \E f \in floor + 1..MaxStamp : floor' = f
    /\ UNCHANGED <<stamp, file, grave, records, pend, done, used, moves>>

\* These two hold the latch of the path.
DropRecord(r) ==
    /\ pend = None
    /\ r \in records
    /\ DropAbove \/ stamp[r] <= floor
    /\ records' = records \ {r}
    /\ UNCHANGED <<floor, stamp, file, grave, pend, done, used, moves>>

DropGrave ==
    /\ pend = None
    /\ grave # 0
    /\ grave <= floor
    /\ grave' = 0
    /\ UNCHANGED <<floor, stamp, file, records, pend, done, used, moves>>

\* A split gives the path to a new range. An entry of the old one does nothing.
Move ==
    /\ moves < MaxMoves
    /\ moves' = moves + 1
    /\ pend' = None
    /\ floor' = IF MoveFloor THEN floor ELSE 0
    /\ records' = IF MoveRecords THEN records ELSE {}
    /\ UNCHANGED <<stamp, file, grave, done, used>>

Next ==
    \/ Apply \/ Lose \/ Raise \/ DropGrave \/ Move
    \/ \E r \in Requests : Send(r) \/ Evaluate(r) \/ DropRecord(r)

Spec == Init /\ [][Next]_vars

\* However often it is sent, a request is executed once.
AppliedOnce == \A r \in Requests : done[r] <= 1

\* No two versions of the path have the same generation.
OwnGeneration == \A a, b \in used : a # b => a[3] # b[3]
=============================================================================
