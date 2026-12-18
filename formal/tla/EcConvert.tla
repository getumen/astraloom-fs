---------------------------- MODULE EcConvert ----------------------------
(* Converting a replicated block of a cold object into an erasure-coded one
   (dfs/metaserver/src/master.rs: schedule_ec_encode, take_pending_encode,
   ec_converted, expire_pending_encodes; simple_raft.rs: ConvertBlockToEc;
   chunkserver.rs: encode_to_ec), racing with overwrites of the object.

   One object. Each version has one replicated block, on RepLocs. The leader
   schedules an encode: a server holding the block writes one shard to each
   server, under a new block id, and reports when all are written. The leader
   accepts the report if the encode is still tracked, reads where the old
   block is, and proposes ConvertBlockToEc. The commit replaces the block if
   the version and the block are still current; the leader then deletes the
   old replicas, or the shards if nothing was replaced. An encode not
   reported in time expires, and its shards are deleted. Commands and
   reports can be lost. Shards are not lost (BlockLocations.tla covers
   healing).

   Guarded = FALSE: the commit replaces the block of whatever version is
   current (the former ConvertToEc). ReportAll = FALSE: the encode reports
   after its first shard. Untrack = FALSE: accepting a report leaves the
   encode tracked, so it can still expire. *)
EXTENDS Naturals, FiniteSets
CONSTANTS Servers, RepLocs, K, Encodes, MaxGen, Guarded, ReportAll, Untrack

Rep(g) == <<"rep", g>>
Ec(e) == <<"ec", e>>
Ids == {Rep(g) : g \in 1..MaxGen} \cup {Ec(e) : e \in Encodes}

VARIABLES
    gen,     \* current version of the object
    meta,    \* block id of the current version: Rep(g) or Ec(e)
    disk,    \* block ids (replicas or shards) on each server
    st,      \* per encode: "idle", "sent", "reported", "lost", "proposed", "done"
    tracked, \* per encode: in the leader's tracker
    egen,    \* per encode: version it encodes
    esrc,    \* per encode: block id it encodes
    old,     \* per encode: where the old block was when the conversion was proposed
    dels     \* DELETE commands not yet run: <<server, id>>
vars == <<gen, meta, disk, st, tracked, egen, esrc, old, dels>>

Init ==
    /\ gen = 1
    /\ meta = Rep(1)
    /\ disk = [s \in Servers |-> IF s \in RepLocs THEN {Rep(1)} ELSE {}]
    /\ st = [e \in Encodes |-> "idle"]
    /\ tracked = [e \in Encodes |-> FALSE]
    /\ egen = [e \in Encodes |-> 0]
    /\ esrc = [e \in Encodes |-> Rep(1)]
    /\ old = [e \in Encodes |-> {}]
    /\ dels = {}

IsRep(id) == id[1] = "rep"

Schedule(e) ==
    /\ st[e] = "idle"
    /\ IsRep(meta)
    /\ ~\E f \in Encodes : tracked[f] /\ esrc[f] = meta
    /\ \E s \in RepLocs : meta \in disk[s]
    /\ st' = [st EXCEPT ![e] = "sent"]
    /\ tracked' = [tracked EXCEPT ![e] = TRUE]
    /\ egen' = [egen EXCEPT ![e] = gen]
    /\ esrc' = [esrc EXCEPT ![e] = meta]
    /\ UNCHANGED <<gen, meta, disk, old, dels>>

\* The source writes one shard; it reads its own copy, which must still exist.
WriteShard(e, s) ==
    /\ st[e] = "sent"
    /\ \E h \in RepLocs : esrc[e] \in disk[h]
    /\ Ec(e) \notin disk[s]
    /\ disk' = [disk EXCEPT ![s] = @ \cup {Ec(e)}]
    /\ UNCHANGED <<gen, meta, st, tracked, egen, esrc, old, dels>>

Report(e) ==
    /\ st[e] = "sent"
    /\ IF ReportAll THEN \A s \in Servers : Ec(e) \in disk[s]
                    ELSE \E s \in Servers : Ec(e) \in disk[s]
    /\ st' = [st EXCEPT ![e] = "reported"]
    /\ UNCHANGED <<gen, meta, disk, tracked, egen, esrc, old, dels>>

Lose(e) ==
    /\ st[e] \in {"sent", "reported"}
    /\ st' = [st EXCEPT ![e] = "lost"]
    /\ UNCHANGED <<gen, meta, disk, tracked, egen, esrc, old, dels>>

Expire(e) ==
    /\ tracked[e]
    /\ tracked' = [tracked EXCEPT ![e] = FALSE]
    /\ dels' = dels \cup {<<s, Ec(e)>> : s \in Servers}
    /\ UNCHANGED <<gen, meta, disk, st, egen, esrc, old>>

Accept(e) ==
    /\ st[e] = "reported"
    /\ tracked[e]
    /\ tracked' = [tracked EXCEPT ![e] = ~Untrack]
    /\ st' = [st EXCEPT ![e] = "proposed"]
    /\ old' = [old EXCEPT ![e] = IF meta = esrc[e] THEN RepLocs ELSE {}]
    /\ UNCHANGED <<gen, meta, disk, egen, esrc, dels>>

Commit(e) ==
    /\ st[e] = "proposed"
    /\ st' = [st EXCEPT ![e] = "done"]
    /\ IF Guarded => (gen = egen[e] /\ meta = esrc[e])
       THEN /\ meta' = Ec(e)
            /\ dels' = dels \cup {<<s, esrc[e]>> : s \in old[e]}
       ELSE /\ dels' = dels \cup {<<s, Ec(e)>> : s \in Servers}
            /\ UNCHANGED meta
    /\ UNCHANGED <<gen, disk, tracked, egen, esrc, old>>

\* A client publishes a new version.
Overwrite ==
    /\ gen < MaxGen
    /\ gen' = gen + 1
    /\ meta' = Rep(gen + 1)
    /\ disk' = [s \in Servers |-> IF s \in RepLocs THEN disk[s] \cup {Rep(gen + 1)} ELSE disk[s]]
    /\ UNCHANGED <<st, tracked, egen, esrc, old, dels>>

RunDelete(d) ==
    /\ d \in dels
    /\ disk' = [disk EXCEPT ![d[1]] = @ \ {d[2]}]
    /\ dels' = dels \ {d}
    /\ UNCHANGED <<gen, meta, st, tracked, egen, esrc, old>>

Next ==
    \/ \E e \in Encodes :
        \/ Schedule(e) \/ Report(e) \/ Lose(e) \/ Expire(e) \/ Accept(e) \/ Commit(e)
        \/ \E s \in Servers : WriteShard(e, s)
    \/ Overwrite
    \/ \E d \in dels : RunDelete(d)

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ gen \in 1..MaxGen
    /\ meta \in Ids
    /\ disk \in [Servers -> SUBSET Ids]
    /\ st \in [Encodes -> {"idle", "sent", "reported", "lost", "proposed", "done"}]
    /\ tracked \in [Encodes -> BOOLEAN]
    /\ dels \subseteq Servers \X Ids

\* The version of a block id's content.
Content(id) == IF IsRep(id) THEN id[2] ELSE egen[id[2]]

\* The object reads as its current version...
Current == Content(meta) = gen

\* ...and can be read: a replica of a replicated block, or K shards.
Readable ==
    IF IsRep(meta)
    THEN \E s \in RepLocs : meta \in disk[s]
    ELSE Cardinality({s \in Servers : meta \in disk[s]}) >= K
=============================================================================
