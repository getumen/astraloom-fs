------------------------------- MODULE DiskId --------------------------------
(* First members of a cluster that lose their disk
   (dfs/metaserver/src/meta/server.rs, meet).

   A node with an empty disk is one that was never started, or one that lost
   its disk. It cannot tell which. In the second case it has forgotten what it
   voted and acknowledged, and must not take part under its old id. So every
   disk has a number, and before a first member takes part for the first time,
   it tells it to all other first members. Each writes it down before it
   answers, and refuses another number for the same node.

   After that it does not ask any more: with replicas on its disk, a node
   starts by itself, also if it is the first one to be up.

   - All = FALSE: the answers of a majority are enough.
   - Durable = FALSE: a node that starts again has forgotten the numbers.

   The former code asked the list of nodes that the cluster keeps, and took the
   cluster for new if nobody was up. TLC found that a node with a new disk
   then takes part if it is the first one to start after a power failure.

   Not modelled: nodes that are added later. They enter that list before they
   take anything, and are no members when they start. *)
EXTENDS Naturals, FiniteSets

CONSTANTS Nodes, MaxLosses, All, Durable

VARIABLES
    up,       \* nodes that take part
    disk,     \* per node: the number of its disk; a lost one gets a new number
    empty,    \* nodes whose disk has no replica
    met,      \* per node: the numbers that it has written down, or 0
    told,     \* per node: who has answered it since it got its disk
    counted,  \* per node: its disk when it last voted or acknowledged, or 0
    losses,
    forgot    \* ghost: a node takes part that has forgotten something

vars == <<up, disk, empty, met, told, counted, losses, forgot>>

Maj(S) == 2 * Cardinality(S) > Cardinality(Nodes)

Init ==
    /\ up = {}
    /\ disk = [n \in Nodes |-> 1]
    /\ empty = Nodes
    /\ met = [m \in Nodes |-> [n \in Nodes |-> 0]]
    /\ told = [n \in Nodes |-> {}]
    /\ counted = [n \in Nodes |-> 0]
    /\ losses = 0
    /\ forgot = FALSE

\* Node n, whose disk is empty, tells m its number. Whether they take part does
\* not matter, but both run.
Meet(n, m) ==
    /\ n # m
    /\ n \in empty
    /\ met[m][n] \in {0, disk[n]}
    /\ met' = [met EXCEPT ![m][n] = disk[n]]
    /\ told' = [told EXCEPT ![n] = @ \cup {m}]
    /\ UNCHANGED <<up, disk, empty, counted, losses, forgot>>

Start(n) ==
    /\ n \notin up
    /\ n \in empty => IF All THEN told[n] = Nodes \ {n} ELSE Maj(told[n] \cup {n})
    /\ up' = up \cup {n}
    /\ empty' = empty \ {n}
    /\ forgot' = (forgot \/ (counted[n] # 0 /\ counted[n] # disk[n]))
    /\ UNCHANGED <<disk, met, told, counted, losses>>

\* A majority votes for a leader and stores entries; each of it counts.
Work ==
    \E Q \in SUBSET up :
        /\ Maj(Q)
        /\ counted' = [n \in Nodes |-> IF n \in Q THEN disk[n] ELSE counted[n]]
        /\ UNCHANGED <<up, disk, empty, met, told, losses, forgot>>

Stop(n) ==
    /\ n \in up
    /\ up' = up \ {n}
    /\ met' = IF Durable THEN met ELSE [met EXCEPT ![n] = [k \in Nodes |-> 0]]
    /\ UNCHANGED <<disk, empty, told, counted, losses, forgot>>

LoseDisk(n) ==
    /\ n \notin up
    /\ losses < MaxLosses
    /\ losses' = losses + 1
    /\ disk' = [disk EXCEPT ![n] = @ + 1]
    /\ empty' = empty \cup {n}
    /\ met' = [met EXCEPT ![n] = [k \in Nodes |-> 0]]
    /\ told' = [told EXCEPT ![n] = {}]
    /\ UNCHANGED <<up, counted, forgot>>

Next == Work \/ \E n \in Nodes :
            Start(n) \/ Stop(n) \/ LoseDisk(n) \/ \E m \in Nodes : Meet(n, m)

Spec == Init /\ [][Next]_vars

\* No node takes part under an id whose votes and entries it has forgotten.
Remembers == ~forgot

\* A new cluster can begin: violated on purpose (DiskId-Begins.cfg).
NeverBegins == up # Nodes
=============================================================================
