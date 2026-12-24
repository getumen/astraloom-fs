------------------------------ MODULE Contacts ------------------------------
(* How the Masters find each other (dfs/metaserver/src/meta/contacts.rs).

   A Master is started with the URLs of some others. The list of all is in the
   metadata, which only the leader of its range serves, and that takes a
   majority of the members. So a Master needs URLs to get the URLs: a new one to
   come in, and all of them after a power failure, when nobody leads and the
   first Masters may be long gone.

   What makes them find each other: a new Master reads the list before it takes
   part, and keeps what it learnt on disk, so that of two Masters at least one
   knows the other. A message says where its sender is, so then both do. A
   member that is asked for the leader says where that is.

   Raft itself is left out (Raft.tla, RaftMembership.tla): who is elected needs
   a majority that it can exchange messages with, and nothing else. A URL does
   not change, and a node that is stopped may stay so for ever. *)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Nodes,
    First,      \* the members when the cluster began
    MaxStops,
    Reads,      \* a new node reads the list before it takes part
    Keeps,      \* what a node learnt is on disk
    Tells,      \* a message says where its sender is
    Names       \* a member that does not lead says where the leader is

VARIABLES
    phase,      \* "out", "entered" (it is in the list), "in"
    up,
    know,       \* the nodes that a node has the URLs of
    members,    \* of the range with the list
    leader,     \* a set of one node, or of none
    stops

vars == <<phase, up, know, members, leader, stops>>

\* What `--peers` says: the first members. A newcomer is given only one of them.
Peers(n) == IF n \in First THEN First \ {n}
            ELSE {CHOOSE f \in First : \A g \in First : f <= g}

Init ==
    /\ phase = [n \in Nodes |-> IF n \in First THEN "in" ELSE "out"]
    /\ up = [n \in Nodes |-> TRUE]
    /\ know = [n \in Nodes |-> Peers(n)]
    /\ members = First
    /\ leader = {}
    /\ stops = 0

List == {n \in Nodes : phase[n] # "out"}

\* Requests and answers of Raft are both messages, so each has to know the other.
Talk(a, b) == a = b \/ (up[a] /\ up[b] /\ a \in know[b] /\ b \in know[a])
Majority(n) ==
    up[n] /\ 2 * Cardinality({m \in members : Talk(n, m)}) > Cardinality(members)
Serves == \E l \in leader : Majority(l)
IsLeader(n) == n \in leader

Learn(n, more) == know' = [know EXCEPT ![n] = (@ \cup more) \ {n}]

\* A message of Raft, also one that asks for a vote.
Message(a, b) ==
    /\ a # b /\ {a, b} \subseteq members
    /\ up[a] /\ up[b] /\ b \in know[a]
    /\ Learn(b, IF Tells THEN {a} ELSE {})
    /\ UNCHANGED <<phase, up, members, leader, stops>>

Elect(n) ==
    /\ n \in members /\ Majority(n) /\ ~IsLeader(n)
    /\ leader' = {n}
    /\ UNCHANGED <<phase, up, know, members, stops>>

\* n asks a for a step, and hears who leads.
Ask(n, a) ==
    /\ phase[n] = "in" /\ up[n] /\ up[a] /\ a \in know[n] /\ a \in members
    /\ Serves /\ ~IsLeader(a) /\ leader \subseteq know[a]
    /\ Learn(n, IF Names THEN leader ELSE {})
    /\ UNCHANGED <<phase, up, members, leader, stops>>

\* n gets a step done: it writes that it is alive, and reads the list.
Reaches(n) == up[n] /\ Serves /\ (IsLeader(n) \/ leader \subseteq know[n])
Round(n) ==
    /\ phase[n] = "in" /\ Reaches(n)
    /\ Learn(n, List)
    /\ UNCHANGED <<phase, up, members, leader, stops>>

\* A newcomer has another node do its steps.
Helped(n) == up[n] /\ \E a \in know[n] : phase[a] = "in" /\ Reaches(a)
Enter(n) ==
    /\ phase[n] = "out" /\ Helped(n)
    /\ phase' = [phase EXCEPT ![n] = "entered"]
    /\ UNCHANGED <<up, know, members, leader, stops>>
TakePart(n) ==
    /\ phase[n] = "entered" /\ Helped(n)
    /\ phase' = [phase EXCEPT ![n] = "in"]
    /\ Learn(n, IF Reads THEN List ELSE {})
    /\ UNCHANGED <<up, members, leader, stops>>

\* The leader has a new member catch up, which takes messages both ways.
Add(n) ==
    /\ Serves /\ phase[n] = "in" /\ n \notin members
    /\ up[n] /\ \A l \in leader : n \in know[l]
    /\ Tells \/ leader \subseteq know[n]
    /\ members' = members \cup {n}
    /\ Learn(n, leader)
    /\ UNCHANGED <<phase, up, leader, stops>>
Remove(n) ==
    /\ Serves /\ n \in members /\ ~IsLeader(n)
    /\ Cardinality(members) > Cardinality(First)
    /\ members' = members \ {n}
    /\ \E l \in leader :
        2 * Cardinality({m \in members' : Talk(l, m)}) > Cardinality(members')
    /\ UNCHANGED <<phase, up, know, leader, stops>>

Stop(n) ==
    /\ up[n] /\ stops < MaxStops
    /\ stops' = stops + 1
    /\ up' = [up EXCEPT ![n] = FALSE]
    /\ know' = IF Keeps THEN know ELSE [know EXCEPT ![n] = Peers(n)]
    /\ leader' = leader \ {n}
    /\ UNCHANGED <<phase, members>>
Start(n) ==
    /\ ~up[n]
    /\ up' = [up EXCEPT ![n] = TRUE]
    /\ UNCHANGED <<phase, know, members, leader, stops>>

Next ==
    \/ \E n \in Nodes :
        \/ Elect(n) \/ Round(n) \/ Enter(n) \/ TakePart(n) \/ Add(n)
        \/ Remove(n) \/ Stop(n) \/ Start(n)
    \/ \E a, b \in Nodes : Message(a, b) \/ Ask(a, b)

\* Stops, starts and changes of the members need not happen.
Spec ==
    /\ Init /\ [][Next]_vars
    /\ \A n \in Nodes :
        /\ WF_vars(~Serves /\ Elect(n)) /\ WF_vars(Round(n))
        /\ WF_vars(Enter(n)) /\ WF_vars(TakePart(n))
    /\ \A a, b \in Nodes : WF_vars(Message(a, b)) /\ WF_vars(Ask(a, b))

------------------------------------------------------------------------------
\* Of two Masters at least one knows the other.
OneKnows ==
    \A a, b \in Nodes : a # b /\ phase[a] = "in" /\ phase[b] = "in"
        => a \in know[b] \/ b \in know[a]

\* A majority of the members that runs finds itself, and serves the metadata.
Meets ==
    LET Enough == 2 * Cardinality({m \in members : up[m]}) > Cardinality(members)
    IN (<>[][UNCHANGED <<members, up>>]_vars /\ <>[]Enough) => <>[]Serves

\* Then a Master that runs, and knows a member that runs, gets its steps done.
\* One that is no member, and knows only Masters that are gone, needs new
\* `--peers`.
TakesPart ==
    \A n \in Nodes :
        ( /\ <>[][UNCHANGED <<members, up, leader>>]_vars
          /\ <>[](Serves /\ up[n])
          /\ <>[](\E m \in members : up[m] /\ Talk(m, m) /\ m \in know[n]
                      /\ \A l \in leader : Talk(l, m)) )
        => <>[](Reaches(n) /\ phase[n] = "in")
=============================================================================
