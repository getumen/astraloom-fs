------------------------------ MODULE RackSpread ------------------------------
(* Keeping the copies of a block in different racks (failure domains) while
   servers die and return and copies are moved: heal_under_replicated_blocks
   and may_move in dfs/metaserver/src/meta/blocks.rs.

   HealSpread: the healer takes a server in a rack without a copy, if one is
   free. Respread: a block whose copies are in fewer racks than they could be
   gets one moved. MoveSpread: a move for balance must not lower the number of
   racks. Without them (the former code) copies gather in one rack, whose
   loss is then the loss of the block.

   A copy is one step here; BlockAudit.tla and CopyNames.tla have the
   protocol. Servers die at most MaxDeaths times, never all holders at once. *)
EXTENDS Naturals, FiniteSets

CONSTANTS HealSpread, Respread, MoveSpread, MaxDeaths

\* Rack a has three servers, b and c one each.
Servers == {"a1", "a2", "a3", "b1", "c1"}
Rack(s) == CASE s \in {"a1", "a2", "a3"} -> "a" [] s = "b1" -> "b" [] s = "c1" -> "c"
Copies == 3

VARIABLES loc, live, deaths

vars == <<loc, live, deaths>>

Racks(S) == {Rack(s) : s \in S}
Spread(S) == Cardinality(Racks(S))

Init ==
    /\ loc = {"a1", "b1", "c1"}
    /\ live = Servers
    /\ deaths = 0

Die ==
    /\ deaths < MaxDeaths
    /\ \E s \in live :
         /\ (loc \cap live) \ {s} # {}
         /\ live' = live \ {s}
    /\ deaths' = deaths + 1
    /\ UNCHANGED loc

Return ==
    /\ \E s \in Servers \ live : live' = live \cup {s}
    /\ UNCHANGED <<loc, deaths>>

\* The servers a new copy beside those on held may go to.
Targets(held) ==
    LET free == live \ loc
        apart == {s \in free : Rack(s) \notin Racks(held)}
    IN IF HealSpread /\ apart # {} THEN apart ELSE free

Heal ==
    /\ Cardinality(loc \cap live) < Copies
    /\ \E t \in Targets(loc \cap live) :
         IF loc \ live = {}
         THEN loc' = loc \cup {t}
         ELSE \E d \in loc \ live : loc' = (loc \ {d}) \cup {t}
    /\ UNCHANGED <<live, deaths>>

SpreadOut ==
    /\ Respread
    /\ loc \subseteq live
    /\ Cardinality(loc) = Copies
    /\ \E s \in loc, t \in live \ loc :
         /\ Spread((loc \ {s}) \cup {t}) > Spread(loc)
         /\ loc' = (loc \ {s}) \cup {t}
    /\ UNCHANGED <<live, deaths>>

\* A move for balance: whenever the fullest server is s and the emptiest t. A
\* block with a copy on a dead server is healed first: the Master does not
\* know the rack of a server it considers dead.
Move ==
    /\ MoveSpread => loc \subseteq live
    /\ \E s \in loc \cap live, t \in live \ loc :
         /\ MoveSpread => Spread((loc \ {s}) \cup {t}) >= Spread(loc)
         /\ loc' = (loc \ {s}) \cup {t}
    /\ UNCHANGED <<live, deaths>>

Next == Die \/ Return \/ Heal \/ SpreadOut \/ Move

Spec == Init /\ [][Next]_vars /\ WF_vars(Heal) /\ WF_vars(SpreadOut)

Min(a, b) == IF a < b THEN a ELSE b

\* As many copies as there are servers for, in as many racks as there are.
Apart ==
    /\ Cardinality(loc \cap live) >= Min(Copies, Cardinality(live))
    /\ Spread(loc \cap live) = Min(Copies, Spread(live))

\* Once servers stop dying and returning, copies end up apart, and stay so.
StaysApart == <>[][live' = live]_vars => <>[]Apart

\* A new copy goes at once to a rack without one, if there is such a rack.
HealsApart ==
    [][Heal => Spread(loc' \cap live) >= Min(Spread(loc \cap live) + 1, Spread(live))]_vars
=============================================================================
