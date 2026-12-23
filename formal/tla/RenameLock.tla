---------------------------- MODULE RenameLock ----------------------------
(* A rename between two paths, which may be in different ranges
   (docs/multi_raft.md, "Renames"). Every step is one batch about one path:

   1. Prepare, at the source: lock it, and record beside it what is to move
      where. A locked path takes no other change, and its readers wait.
   2. Place, at the destination: take the file in, or refuse to because there
      is one, and record the decision beside it. This decides the rename.
      If the file there is locked by another rename, that one may be decided,
      and only its Finish be missing: then the file is gone already. So ask
      its destination first (Ask). If it was decided, it is finished, and this
      Place comes again; if not, there is a file.
   3. Finish, at the source: delete the file or not, as was decided, unlock,
      and record the answer to the client.

   Whoever finds a lock does 2 and 3 again, so each can happen any number of
   times and however late; so can an attempt of the client's request. Records
   go once the floor of their range has reached the stamp of the rename
   (RequestRecord.tla), a decision only if the source is no longer locked too.
   With no decision and the floor reached, a Place is refused, which can be
   said again at any time because floors only rise.

   Two renames race: both of a to b, or, if Opposite, one of b to a. A put
   creates or replaces b, and one of the files is deleted.

   - Lock = FALSE: other changes ignore the lock.
   - KeepDecision = FALSE: a decision goes although the source is locked.
   - Refuse = FALSE: a Place is not compared with the floor.
   - DeleteFirst = TRUE: the source is deleted before the decision.
   - AskFirst = FALSE: a Place refuses although the file there is locked.

   Not modelled: generations and moves of the paths between ranges
   (RequestRecord.tla), locations of blocks, and failures of the leader, which
   lose a batch or not (KvPropose.tla): each step may simply not happen. *)
EXTENDS Naturals, FiniteSets

CONSTANTS MaxStamp, Opposite, Lock, KeepDecision, Refuse, DeleteFirst, AskFirst

Tx == {"t1", "t2"}
Paths == {"a", "b"}
Src(t) == IF Opposite /\ t = "t2" THEN "b" ELSE "a"
Dst(t) == IF Src(t) = "a" THEN "b" ELSE "a"
Outcomes == {"ok", "no"}

VARIABLES
    file,      \* per path: its content, or "none"
    lock,      \* per path: [tx, file], what moves; tx "none" if not locked
    floor,     \* per path, of its range
    stamp,     \* per rename, 0 before it is sent
    asked,     \* renames that were ever prepared: a Place may be on its way
    decision,  \* per rename, at the destination: "none", "ok" or "no"
    told,      \* outcomes on their way to the source: <<rename, outcome>>
    answer,    \* per rename, at the source: "none", "ok" or "no"
    final,     \* per rename: every answer there was
    placed,    \* per rename: how often its file was placed
    gone,      \* contents that were overwritten or deleted
    put, del,
    undecided, \* renames t for which the other one, which locks the file at the
               \* destination of t, was found to be undecided after t was asked
    was        \* renames t with a file at their destination at some time since

svars == <<file, lock, floor, stamp, asked, decision, told, answer, final,
           placed, gone, put, del>>
vars == <<svars, undecided, was>>

Free == [tx |-> "none", file |-> "none"]
Unlocked(p) == Lock => lock[p] = Free
Drop(p) == gone \cup ({file[p]} \ {"none"})
Asked(t) == \E m \in asked : m[1] = t

\* What a path has: a file that a decided rename moves is not there any more.
There(p) ==
    /\ file[p] # "none"
    /\ lock[p] # Free => decision[lock[p].tx] # "ok"

Init ==
    /\ file = [p \in Paths |-> IF p = "a" THEN "v1" ELSE "none"]
    /\ lock = [p \in Paths |-> Free]
    /\ floor = [p \in Paths |-> 0]
    /\ stamp = [t \in Tx |-> 0]
    /\ asked = {}
    /\ decision = [t \in Tx |-> "none"]
    /\ told = {}
    /\ answer = [t \in Tx |-> "none"]
    /\ final = [t \in Tx |-> {}]
    /\ placed = [t \in Tx |-> 0]
    /\ gone = {}
    /\ put = FALSE
    /\ del = FALSE
    /\ undecided = {}
    /\ was = {}

Send(t) ==
    /\ stamp[t] = 0
    /\ \E s \in 1..MaxStamp : stamp' = [stamp EXCEPT ![t] = s]
    /\ UNCHANGED <<file, lock, floor, asked, decision, told, answer, final, placed, gone, put, del>>

\* An attempt of the client's request at the source. One that has an answer,
\* is not above the floor, or finds a lock changes nothing. If the lock is of
\* another rename, that one is ended first, and the attempt comes again.
Prepare(t) ==
    LET s == Src(t) IN
    /\ stamp[t] > floor[s]
    /\ answer[t] = "none"
    /\ lock[s] = Free
    /\ IF file[s] = "none"
       THEN /\ answer' = [answer EXCEPT ![t] = "no"]
            /\ final' = [final EXCEPT ![t] = @ \cup {"no"}]
            /\ UNCHANGED <<file, lock, asked>>
       ELSE /\ lock' = [lock EXCEPT ![s] = [tx |-> t, file |-> file[s]]]
            /\ asked' = asked \cup {<<t, file[s]>>}
            /\ file' = IF DeleteFirst THEN [file EXCEPT ![s] = "none"] ELSE file
            /\ UNCHANGED <<answer, final>>
    /\ UNCHANGED <<floor, stamp, decision, told, placed, gone, put, del>>

Place(t) ==
    LET d == Dst(t) IN
    \E m \in asked :
        /\ m[1] = t
        /\ IF decision[t] # "none"
           THEN /\ told' = told \cup {<<t, decision[t]>>}
                /\ UNCHANGED <<file, decision, placed, gone>>
           ELSE IF Refuse /\ stamp[t] <= floor[d]
           THEN /\ told' = told \cup {<<t, "no">>}
                /\ UNCHANGED <<file, decision, placed, gone>>
           ELSE IF file[d] = "none"
           THEN /\ decision' = [decision EXCEPT ![t] = "ok"]
                /\ told' = told \cup {<<t, "ok">>}
                /\ file' = [file EXCEPT ![d] = m[2]]
                /\ UNCHANGED gone
                /\ placed' = [placed EXCEPT ![t] = @ + 1]
           ELSE /\ AskFirst /\ lock[d] # Free => t \in undecided
                /\ decision' = [decision EXCEPT ![t] = "no"]
                /\ told' = told \cup {<<t, "no">>}
                /\ UNCHANGED <<file, placed, gone>>
    /\ UNCHANGED <<lock, floor, stamp, asked, answer, final, put, del>>

\* An outcome that arrives when the lock is gone changes nothing.
Finish(t) ==
    LET s == Src(t) IN
    /\ lock[s].tx = t
    /\ \E o \in Outcomes :
         /\ <<t, o>> \in told
         /\ file' = [file EXCEPT ![s] = IF o = "ok" THEN "none" ELSE lock[s].file]
         /\ answer' = [answer EXCEPT ![t] = o]
         /\ final' = [final EXCEPT ![t] = @ \cup {o}]
    /\ lock' = [lock EXCEPT ![s] = Free]
    /\ UNCHANGED <<floor, stamp, asked, decision, told, placed, gone, put, del>>

Raise(p) ==
    /\ \E f \in floor[p] + 1..MaxStamp : floor' = [floor EXCEPT ![p] = f]
    /\ UNCHANGED <<file, lock, stamp, asked, decision, told, answer, final, placed, gone, put, del>>

DropAnswer(t) ==
    /\ answer[t] # "none"
    /\ stamp[t] <= floor[Src(t)]
    /\ answer' = [answer EXCEPT ![t] = "none"]
    /\ UNCHANGED <<file, lock, floor, stamp, asked, decision, told, final, placed, gone, put, del>>

\* The leader of the destination asks that of the source for the lock. Once it
\* is gone it does not come back, so the reply does not get old.
DropDecision(t) ==
    /\ decision[t] # "none"
    /\ stamp[t] <= floor[Dst(t)]
    /\ KeepDecision => lock[Src(t)].tx # t
    /\ decision' = [decision EXCEPT ![t] = "none"]
    /\ UNCHANGED <<file, lock, floor, stamp, asked, told, answer, final, placed, gone, put, del>>

Put ==
    /\ ~put
    /\ Unlocked("b")
    /\ put' = TRUE
    /\ file' = [file EXCEPT !["b"] = "v2"]
    /\ gone' = Drop("b")
    /\ UNCHANGED <<lock, floor, stamp, asked, decision, told, answer, final, placed, del>>

Delete ==
    /\ ~del
    /\ \E p \in Paths :
         /\ file[p] # "none"
         /\ Unlocked(p)
         /\ file' = [file EXCEPT ![p] = "none"]
         /\ gone' = Drop(p)
    /\ del' = TRUE
    /\ UNCHANGED <<lock, floor, stamp, asked, decision, told, answer, final, placed, put>>

Ask(t) ==
    LET l == lock[Dst(t)] IN
    /\ Asked(t)
    /\ l # Free
    /\ decision[l.tx] = "none"
    /\ undecided' = undecided \cup {t}
    /\ UNCHANGED svars

Changes ==
    \/ Put \/ Delete
    \/ \E p \in Paths : Raise(p)
    \/ \E t \in Tx : Send(t) \/ Prepare(t) \/ Place(t) \/ Finish(t)
                     \/ DropAnswer(t) \/ DropDecision(t)

Next ==
    /\ \/ Changes /\ UNCHANGED undecided
       \/ \E t \in Tx : Ask(t)
    /\ was' = {t \in Tx : Asked(t)' /\ (t \in was \/ There(Dst(t))')}

Spec == Init /\ [][Next]_vars
             /\ \A t \in Tx : WF_vars(Next /\ Place(t)) /\ WF_vars(Next /\ Finish(t))
                              /\ WF_vars(Next /\ Ask(t))

Contents == {"v1"} \cup (IF put THEN {"v2"} ELSE {})
Shown == {p \in Paths : file[p] # "none" /\ lock[p] = Free}

\* A file is somewhere until it is overwritten or deleted, and then nowhere.
NothingLost == \A v \in Contents \ gone : \E p \in Paths : file[p] = v
NothingBack == \A p \in Shown : file[p] \notin gone

\* Readers, who wait at a locked path, never find a file at two paths.
OnePlace == \A p, q \in Shown : p # q => file[p] # file[q]

PlacedOnce == \A t \in Tx : placed[t] <= 1

\* There is one answer, and it is what happened.
TrueAnswer == \A t \in Tx :
    /\ Cardinality(final[t]) <= 1
    /\ "ok" \in final[t] => placed[t] = 1
    /\ "no" \in final[t] => placed[t] = 0

\* A rename is refused only if there was a file at its destination.
Refusals ==
    [][\A t \in Tx : decision[t] = "none" /\ decision'[t] = "no" => t \in was]_vars

\* A lock does not stay.
Unlocks == \A p \in Paths : \A t \in Tx : lock[p].tx = t ~> lock[p].tx # t
=============================================================================
