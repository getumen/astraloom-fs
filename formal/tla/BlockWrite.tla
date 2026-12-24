------------------------------ MODULE BlockWrite ------------------------------
(* One replicated write of one block (dfs/chunkserver/src/chunkserver.rs
   store_and_forward, dfs/client/src/mod.rs, CompleteFile in
   dfs/metaserver/src/meta/service.rs), up to the locations the Master records.

   The block is allocated to N servers, 1 to N in pipeline order. Each server
   either stores its copy and its acknowledgement reaches the client, stores
   it but the acknowledgement is lost, or does not store it. A server that
   fails is skipped. The client then reports the servers that acknowledged
   the block, and the Master publishes the write or refuses it.

   CopyNames.tla starts where this ends: it assumes that every listed
   server holds the block, which is LocationsHeld here.

   RecordAllocated = TRUE is the former code: the Master listed every server
   the block was allocated to. Min is --min-write-replicas; the former code
   had none (Min = 1).

   Not modelled: racks, the loss of a copy after it was acknowledged, and
   the healer. A copy whose acknowledgement was lost stays unlisted. *)
EXTENDS Naturals, FiniteSets

CONSTANTS N, Min, Needed, RecordAllocated

Servers == 1..N

VARIABLES
    tried,  \* servers 1..tried have been tried
    disk,   \* servers that hold the block
    acked,  \* servers whose acknowledgement reached the client
    loc,    \* the locations the Master recorded
    result  \* "writing", "published" or "refused"

vars == <<tried, disk, acked, loc, result>>

TypeOK ==
    /\ tried \in 0..N
    /\ disk \subseteq Servers
    /\ acked \subseteq disk
    /\ loc \subseteq Servers
    /\ result \in {"writing", "published", "refused"}

Init ==
    /\ tried = 0
    /\ disk = {}
    /\ acked = {}
    /\ loc = {}
    /\ result = "writing"

Try ==
    /\ tried < N
    /\ LET s == tried + 1 IN
         \/ disk' = disk \cup {s} /\ acked' = acked \cup {s}
         \/ disk' = disk \cup {s} /\ acked' = acked
         \/ disk' = disk /\ acked' = acked
    /\ tried' = tried + 1
    /\ UNCHANGED <<loc, result>>

Complete ==
    /\ tried = N
    /\ result = "writing"
    /\ IF Cardinality(acked) >= Min
       THEN /\ result' = "published"
            /\ loc' = IF RecordAllocated THEN Servers ELSE acked
       ELSE /\ result' = "refused"
            /\ loc' = loc
    /\ UNCHANGED <<tried, disk, acked>>

Next == Try \/ Complete

Spec == Init /\ [][Next]_vars

\* Every listed server holds the block, so the healer sees each missing copy.
LocationsHeld == loc \subseteq disk

\* A successful write has Needed copies, so it survives losing Needed - 1.
Durable == result = "published" => Cardinality(disk) >= Needed
=============================================================================
