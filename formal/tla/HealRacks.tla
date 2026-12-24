------------------------------ MODULE HealRacks ------------------------------
(* A Master that does not know all ChunkServers must not bring the copies of a
   block into one rack (docs/finding_masters.md, "What a Master may do about a
   server that it does not hear").

   With --survive-rack-loss, a write is acknowledged once its copies are in two
   racks. The healer takes a server that it does not hear from for dead, though
   it may be only that the server does not know this Master yet, or restarts.
   To put a copy elsewhere is harmless. To list the new copy *in place of* the
   one that is not heard of is not, because the old one is then deleted.

   Guard: a copy takes the place of another one only if the copies on servers
   that the Master hears, with the new one, are in two racks. Otherwise it is
   listed beside it.

   Apart: a block that has enough copies, all in one rack, next to one that is
   not heard of, gets another in a second rack, once there is a server. Without
   this it would never get one if the silent server is gone for good.

   RackSpread.tla says that copies are apart in the end. This is about every
   step on the way. That a listed copy is there is CopyNames.tla. Shards of
   encoded blocks are in HealShards.tla. *)
EXTENDS Naturals, FiniteSets

CONSTANTS Guard, Apart, MaxLost

Servers == {"a1", "a2", "a3", "b1", "b2"}
Rack(s) == IF s \in {"a1", "a2", "a3"} THEN "a" ELSE "b"
Wanted == 3

VARIABLES
    loc,    \* where the metadata says that copies are
    heard,  \* the servers that the leader of the range hears; any set, as the
            \* leader may be a new one
    lost    \* servers that are gone with their disks

vars == <<loc, heard, lost>>

Racks(S) == Cardinality({Rack(s) : s \in S})

Init ==
    /\ loc \in {L \in SUBSET Servers : Cardinality(L) \in 2..Wanted /\ Racks(L) = 2}
    /\ heard \in SUBSET Servers
    /\ lost = {}

Hears == heard' \in SUBSET Servers /\ UNCHANGED <<loc, lost>>

Lose ==
    /\ Cardinality(lost) < MaxLost
    /\ \E s \in Servers \ lost : lost' = lost \cup {s}
    /\ UNCHANGED <<loc, heard>>

\* Enough copies, but one loss could take all that the leader hears of.
Gathered(t) ==
    /\ Apart
    /\ loc \ heard # {}
    /\ Racks(loc \cap heard) = 1
    /\ Racks((loc \cap heard) \cup {t}) = 2

Heal ==
    /\ loc \cap heard # {}
    /\ \E t \in (heard \ loc) \ lost, src \in (loc \cap heard) \ lost :
        /\ Cardinality(loc \cap heard) < Wanted \/ Gathered(t)
        /\ LET held == (loc \cap heard) \cup {t}
               gone == loc \ heard
           IN IF gone = {} \/ (Guard /\ Racks(held) < 2)
              THEN loc' = loc \cup {t}
              ELSE \E d \in gone : loc' = (loc \ {d}) \cup {t}
    /\ UNCHANGED <<heard, lost>>

Next == Hears \/ Lose \/ Heal

Spec == Init /\ [][Next]_vars /\ WF_vars(Heal)

There == loc \ lost

\* The healer does not undo what was acknowledged: copies in two racks stay in
\* two racks, unless servers are lost. The leader may not have noticed a loss
\* yet; then nothing it does is sure.
StaysInTwo ==
    [][(lost' = lost /\ heard \cap lost = {} /\ Racks(There) = 2)
        => Racks(loc' \ lost) = 2]_vars

\* The same without that exception: violated on purpose, by a loss that nobody
\* has noticed (HealRacks-Unnoticed.cfg).
AlwaysInTwo ==
    [][(lost' = lost /\ Racks(There) = 2) => Racks(loc' \ lost) = 2]_vars

\* The guard keeps no block from having enough copies.
Heals ==
    \A L \in SUBSET Servers :
        <>[](heard = L /\ lost \cap L = {} /\ loc \cap L # {})
            => <>(Cardinality(loc \cap L) >=
                    IF Cardinality(L) < Wanted THEN Cardinality(L) ELSE Wanted)

\* Nor from getting into two racks, as far as the leader hears of two. (With no
\* silent server listed, it is spread: RackSpread.tla.)
Spreads ==
    \A L \in SUBSET Servers :
        <>[](heard = L /\ lost \cap L = {} /\ loc \cap L # {} /\ Racks(L) = 2)
            => <>(Racks(loc \cap L) = 2 \/ loc \subseteq L)
=============================================================================
