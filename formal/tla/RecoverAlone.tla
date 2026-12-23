---------------------------- MODULE RecoverAlone -----------------------------
(* One member of a range goes on alone after the others were lost for good
   (MultiRaft::recover_alone, docs/two_machines.md).

   Raft is abstracted to what matters here: the entries of each member's log, of
   which the leader's are the longest, and a commit when a majority has an
   entry. A member that recovers takes its whole log for committed, and is the
   only member from then on. The others can come back with their old disks.

   - Needed = FALSE: a member recovers although a majority was possible
     without it.
   - Whole = FALSE: it keeps only what it knows to be committed.
   - OneOnly = FALSE: a member that was given up for lost recovers, too.

   Not modelled: elections, and changes of members; the code checks every
   configuration that can be in force. *)
EXTENDS Naturals, FiniteSets, Sequences

CONSTANTS Nodes, MaxEntries, Needed, Whole, OneOnly

VARIABLES
    log,       \* per node: its entries
    known,     \* per node: how many of them it knows to be committed
    members,   \* per node: the members, as far as it knows
    leader,    \* the node that leads all members, or 0
    lost,      \* the nodes given up for lost
    answered,  \* the entries that clients were told are committed
    next       \* the next entry

vars == <<log, known, members, leader, lost, answered, next>>

Maj(S, of) == 2 * Cardinality(S \cap of) > Cardinality(of)
Prefix(a, b) == Len(a) <= Len(b) /\ SubSeq(b, 1, Len(a)) = a

Init ==
    /\ log = [n \in Nodes |-> <<>>]
    /\ known = [n \in Nodes |-> 0]
    /\ members = [n \in Nodes |-> Nodes]
    /\ leader \in Nodes
    /\ lost = {}
    /\ answered = {}
    /\ next = 1

Leads(n) == (leader = n /\ n \notin lost) \/ members[n] = {n}

Propose(n) ==
    /\ Leads(n)
    /\ next <= MaxEntries
    /\ log' = [log EXCEPT ![n] = Append(@, next)]
    /\ next' = next + 1
    /\ UNCHANGED <<known, members, leader, lost, answered>>

Replicate(n, m) ==
    /\ n # m
    /\ Leads(n)
    /\ {n, m} \cap lost = {}
    /\ m \in members[n] /\ n \in members[m]
    /\ Len(log[m]) < Len(log[n])
    /\ Prefix(log[m], log[n])
    /\ \E len \in (Len(log[m]) + 1)..Len(log[n]), c \in known[m]..known[n] :
          /\ log' = [log EXCEPT ![m] = SubSeq(log[n], 1, len)]
          /\ known' = [known EXCEPT ![m] = IF c <= len THEN c ELSE len]
    /\ UNCHANGED <<members, leader, lost, answered, next>>

Commit(n) ==
    /\ Leads(n)
    /\ known[n] < Len(log[n])
    /\ LET at == known[n] + 1
           have == {m \in Nodes : Len(log[m]) >= at /\ log[m][at] = log[n][at]}
       IN /\ Maj(have, members[n])
          /\ known' = [known EXCEPT ![n] = at]
          /\ answered' = answered \cup {log[n][at]}
    /\ UNCHANGED <<log, members, leader, lost, next>>

\* The operator gives all others up for lost, and has n go on.
Recover(n) ==
    /\ members[n] # {n}
    /\ n \notin lost
    /\ Needed => ~Maj(members[n] \ {n}, members[n])
    /\ lost' = lost \cup (Nodes \ {n})
    /\ members' = [members EXCEPT ![n] = {n}]
    /\ log' = [log EXCEPT ![n] = IF Whole THEN @ ELSE SubSeq(@, 1, known[n])]
    /\ leader' = 0
    /\ UNCHANGED <<known, answered, next>>

\* One that was given up is there after all, and somebody has it go on, too.
RecoverLost(n) ==
    /\ ~OneOnly
    /\ n \in lost
    /\ members[n] # {n}
    /\ members' = [members EXCEPT ![n] = {n}]
    /\ UNCHANGED <<log, known, leader, lost, answered, next>>

Next ==
    \E n \in Nodes :
        \/ Propose(n) \/ Commit(n) \/ Recover(n) \/ RecoverLost(n)
        \/ \E m \in Nodes : Replicate(n, m)

Spec == Init /\ [][Next]_vars

\* Who goes on alone has everything that was answered, also what it answers.
NothingLost ==
    \A n \in Nodes :
        members[n] = {n} =>
            \A e \in answered : \E i \in 1..Len(log[n]) : log[n][i] = e

\* A node can go on alone after something was answered: violated on purpose.
NeverAlone == \A n \in Nodes : members[n] = {n} => answered = {}
=============================================================================
