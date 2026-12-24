----------------------------- MODULE MasterList ------------------------------
(* How ChunkServers and clients find the Masters without a Config Server
   (docs/finding_masters.md).

   The Masters keep a list of themselves in the metadata, with a number that
   rises with every change of it. Each Master writes itself in every few
   seconds, and has a copy of the list from then. A ChunkServer or client (a
   reader here) has a copy, too: it gets one with every answer of a Master, and
   takes it if its number is higher. It asks all Masters of its list and all of
   its seeds, which are the addresses it was started with.

   A Master that is cut off from the others still answers readers, with an old
   list. An operator can forget a Master that says nothing. It is no longer in
   the list, but its record stays, with the number of its disk; and if it was
   only cut off, it writes itself in again.

   What the variants leave out:

   - Ask = "first": a reader asks the first Master that answers, not all;
   - Seeds = "once": it does not ask its seeds once it has a list;
   - Newer = FALSE: it takes whatever list comes last;
   - Counts = FALSE: to forget a Master does not change the list's number;
   - Again = FALSE: a Master that was forgotten does not write itself in;
   - Keep = FALSE: to forget a Master deletes its record.

   One step is one write or one answer. The metadata is one copy here: a write
   to it is one entry of the first range's Raft group (Raft.tla), and `up` means
   to reach that group. The clusters that a list can be of, and lists of any
   length, are in formal/lean/MasterList.lean. *)
EXTENDS Naturals, FiniteSets

CONSTANTS Nodes, First, Addresses, Readers, SeedsOf, MaxFaults,
          Ask, Seeds, Newer, Counts, Again, Keep

None == 0

\* For SeedsOf: every reader was started with the addresses of the first Masters.
TwoSeeds == [r \in Readers |-> First]

VARIABLES
    state,    \* per Master: "new", "up", "cut" (from the others), "down", or
              \* "refused": it has ended, as its id had another disk
    addr,     \* per Master: where it is
    disk,     \* per Master: the number of its disk
    number,   \* of the list
    list,     \* per Master: its address in the list, or None
    record,   \* per Master: the disk in its record, or None
    copy,     \* per Master: its copy of the list, [number, list]
    held,     \* per reader: the same
    faults,
    forgot    \* ghost: a Master takes part whose id had another disk

vars == <<state, addr, disk, number, list, record, copy, held, faults, forgot>>

Nothing == [number |-> 0, list |-> [n \in Nodes |-> None]]

Init ==
    /\ state = [n \in Nodes |-> IF n \in First THEN "up" ELSE "new"]
    /\ addr = [n \in Nodes |-> n]
    /\ disk = [n \in Nodes |-> 1]
    /\ number = 0
    /\ list = Nothing.list
    /\ record = [n \in Nodes |-> None]
    /\ copy = [n \in Nodes |-> Nothing]
    /\ held = [r \in Readers |-> Nothing]
    /\ faults = 0
    /\ forgot = FALSE

\* A Master writes itself in, and reads the list.
Alive(n) ==
    /\ state[n] = "up"
    /\ IF record[n] \notin {None, disk[n]}
       THEN /\ state' = [state EXCEPT ![n] = "refused"]
            /\ UNCHANGED <<number, list, record, copy, forgot>>
       ELSE LET enters == list[n] # addr[n] /\ (Again \/ list[n] # None \/ record[n] = None)
                now == IF enters THEN [list EXCEPT ![n] = addr[n]] ELSE list
                num == IF enters THEN number + 1 ELSE number
            IN /\ list' = now
               /\ number' = num
               /\ record' = [record EXCEPT ![n] = disk[n]]
               /\ copy' = [copy EXCEPT ![n] = [number |-> num, list |-> now]]
               \* Every node had disk 1 first, and has taken part with it if it
               \* was up; another one is a disk that was lost.
               /\ forgot' = (forgot \/ disk[n] # 1)
               /\ UNCHANGED state
    /\ UNCHANGED <<addr, disk, held, faults>>

\* The operator has the cluster forget a Master that it does not hear from.
Forget(n) ==
    /\ \E m \in Nodes : state[m] = "up"
    /\ state[n] \in {"cut", "down", "refused"}
    /\ list[n] # None
    /\ list' = [list EXCEPT ![n] = None]
    /\ number' = IF Counts THEN number + 1 ELSE number
    /\ record' = IF Keep THEN record ELSE [record EXCEPT ![n] = None]
    /\ UNCHANGED <<state, addr, disk, copy, held, faults, forgot>>

\* What a reader asks.
Targets(r) ==
    LET mine == {held[r].list[n] : n \in Nodes} \ {None}
    IN IF Seeds = "once" /\ mine # {} THEN mine ELSE mine \cup SeedsOf[r]

\* Who answers there: a Master that runs and has a list.
Answers(a) ==
    {n \in Nodes : state[n] \in {"up", "cut"} /\ addr[n] = a /\ copy[n].number > 0}

Hear(r, a) ==
    /\ a \in Targets(r)
    /\ Ask = "first" => \A b \in Targets(r) : b < a => Answers(b) = {}
    /\ \E n \in Answers(a) :
        /\ IF Newer THEN copy[n].number > held[r].number ELSE copy[n] # held[r]
        /\ held' = [held EXCEPT ![r] = copy[n]]
    /\ UNCHANGED <<state, addr, disk, number, list, record, copy, faults, forgot>>

Fault(n) ==
    /\ faults < MaxFaults
    /\ faults' = faults + 1
    /\ \/ /\ state[n] = "up" /\ state' = [state EXCEPT ![n] = "cut"]
          /\ UNCHANGED <<addr, disk, copy>>
       \/ /\ state[n] \in {"up", "cut"} /\ state' = [state EXCEPT ![n] = "down"]
          /\ copy' = [copy EXCEPT ![n] = Nothing]
          /\ UNCHANGED <<addr, disk>>
       \* It comes back elsewhere, where no other Master runs.
       \/ /\ state[n] = "down" /\ UNCHANGED <<state, disk, copy>>
          /\ \E a \in Addresses \ {addr[m] : m \in {k \in Nodes : state[k] \in {"up", "cut"}}} :
                 a # addr[n] /\ addr' = [addr EXCEPT ![n] = a]
       \* Its disk is lost; it had taken part.
       \/ /\ state[n] = "down" /\ disk[n] = 1 /\ record[n] # None
          /\ disk' = [disk EXCEPT ![n] = 2]
          /\ UNCHANGED <<state, addr, copy>>
    /\ UNCHANGED <<number, list, record, held, forgot>>

\* It is there (again): a new one, one that was down, or that was cut off.
Back(n) ==
    /\ state[n] \in {"new", "cut", "down"}
    /\ \A m \in Nodes \ {n} : state[m] \in {"up", "cut"} => addr[m] # addr[n]
    /\ state' = [state EXCEPT ![n] = "up"]
    /\ UNCHANGED <<addr, disk, number, list, record, copy, held, faults, forgot>>

Next ==
    \/ \E n \in Nodes : Alive(n) \/ Forget(n) \/ Fault(n) \/ Back(n)
    \/ \E r \in Readers, a \in Addresses : Hear(r, a)

\* Forget and Back need not happen. A step that changes nothing is none.
Spec ==
    /\ Init /\ [][Next]_vars
    /\ \A n \in Nodes : WF_vars(Alive(n))
    /\ \A r \in Readers, a \in Addresses : WF_vars(Hear(r, a))

------------------------------------------------------------------------------
Copies == {copy[n] : n \in Nodes} \cup {held[r] : r \in Readers}
              \cup {[number |-> number, list |-> list]}

\* Lists with the same number are the same.
OneList == \A a, b \in Copies : a.number = b.number => a = b

\* No Master takes part under an id whose votes it has forgotten.
Remembers == ~forgot

\* A reader's list never becomes an older one.
NeverBack == [][\A r \in Readers : held'[r].number >= held[r].number]_vars

\* A Master that is not cut off is at an address that the reader has, as a seed
\* or from its list. Not by Targets, or a variant that asks fewer would have
\* less to do.
Finds(r) ==
    \E n \in Nodes : state[n] = "up" /\
        (addr[n] \in SeedsOf[r] \/ \E m \in Nodes : held[r].list[m] = addr[n])
Knows(r) == \A n \in Nodes : state[n] = "up" => held[r].list[n] = addr[n]

\* If the reader can find the cluster from some time on, then from some time on
\* it knows every Master that is not cut off, and where it is. (Faults end;
\* forgetting and coming back may go on for ever, so that a reader may always be
\* behind. The property is therefore about runs in which they end as well.)
Learns ==
    \A r \in Readers :
        (<>[][\A n \in Nodes : ~Forget(n) /\ ~Back(n)]_vars /\ <>[]Finds(r))
            => <>[]Knows(r)

\* Violated on purpose: a reader can lose the cluster, if all Masters that it
\* knows and all its seeds are replaced while it hears nothing.
NeverLost == \A r \in Readers : (\E n \in Nodes : state[n] = "up") => Finds(r)
=============================================================================
