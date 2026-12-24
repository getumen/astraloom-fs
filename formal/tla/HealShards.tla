------------------------------ MODULE HealShards -----------------------------
(* HealRacks.tla for the shards of an encoded block, which cannot be listed
   beside each other: a repair that may do harm has to wait
   (docs/finding_masters.md, "What a Master may do about a server that it does
   not hear").

   Two data shards and two for parity, of which any two are enough to read the
   block, in two racks. The leader may list a new shard on t in place of the one
   on d, of which it does not hear, if
   - "some": without the rack of t, enough of the shards that it hears of are
     left. No other rack holds more shards than before. Or d is known to have
     been in the rack of t: the leader heard it before.
   - "forgets": the same without what it heard before.
   - "all": the shards it hears of, with the new one, outlive any rack. Also
     safe, but it needs one more shard than are left when a rack was lost.
   - "none": always. *)
EXTENDS Naturals, FiniteSets

CONSTANTS Rule, Servers

Rack(s) == IF s \in {"a1", "a2", "a3"} THEN "a" ELSE "b"
Racks == {"a", "b"}
Needed == 2
Shards == 4

VARIABLES
    loc,    \* where the metadata says that shards are
    heard,  \* the servers that the leader of the range hears
    knows   \* those that it has heard, and so knows the rack of

vars == <<loc, heard, knows>>

Without(S, r) == Cardinality({s \in S : Rack(s) # r})
Outlives(S) == \A r \in Racks : Without(S, r) >= Needed

Init ==
    /\ loc \in {L \in SUBSET Servers : Cardinality(L) = Shards /\ Outlives(L)}
    /\ heard \in SUBSET Servers
    /\ knows = heard

\* Also another leader, which knows only what it hears.
Hears ==
    /\ heard' \in SUBSET Servers
    /\ knows' \in {knows \cup heard', heard'}
    /\ UNCHANGED loc

May(d, t) ==
    LET held == loc \cap heard IN
    CASE Rule = "some" ->
            Without(held, Rack(t)) >= Needed \/ (d \in knows /\ Rack(d) = Rack(t))
      [] Rule = "forgets" -> Without(held, Rack(t)) >= Needed
      [] Rule = "all" -> Outlives(held \cup {t})
      [] Rule = "none" -> TRUE

Heal ==
    /\ Cardinality(loc \cap heard) >= Needed
    /\ \E d \in loc \ heard, t \in heard \ loc :
        /\ May(d, t)
        /\ loc' = (loc \ {d}) \cup {t}
    /\ UNCHANGED <<heard, knows>>

Next == Hears \/ Heal

Spec == Init /\ [][Next]_vars /\ WF_vars(Heal)

StaysApart == Outlives(loc)

\* A whole rack that was replaced is filled again, by any leader.
FillsRack ==
    \A L \in SUBSET Servers :
        <>[](heard = L /\ Outlives(L) /\ \E r \in Racks : loc \cap L = {s \in loc : Rack(s) = r})
            => <>(loc \subseteq L)

\* A leader that has heard the lost servers repairs whatever can be read.
Repairs ==
    \A L \in SUBSET Servers :
        <>[](heard = L /\ knows = Servers /\ Outlives(L) /\ Cardinality(loc \cap L) >= Needed)
            => <>(loc \subseteq L)
=============================================================================
