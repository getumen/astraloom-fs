---------------------------- MODULE EcConvert ----------------------------
(* Converting a replicated block of a cold object into an erasure-coded one
   (dfs/metaserver/src/meta/blocks.rs: schedule_ec_encode, encode_reported,
   take_verified_encode, discard_shards, expire_pending_encodes; meta.rs:
   encode; keeper.rs: record_encoding; chunkserver.rs: encode_to_ec, verify_ec_encode), racing with
   overwrites of the object.

   One object. Each version has one replicated block, on RepLocs. The leader
   schedules an encode: a server holding the block writes one shard to each
   server, under a new block id, and reports when all are written. The
   encoder may be faulty (bad): its shards do not decode to the block. On the
   encoder's report the leader, if the encode is still tracked, sends a
   VERIFY_EC to another server, which reads the shards and reports whether
   they decode to the block's recorded BLAKE3. The leader accepts a verified
   report if the encode is still tracked, and proposes the change; a failed one
   deletes the shards. The change is a request: whoever asks for it may not
   get the answer, and asks again, so it can be evaluated any number of times.
   It replaces the block if the version and the block are still current, and
   may be refused if they are, since a rename can hold the object. The block
   that no version has then, the old one or the new one, is garbage, whose
   replicas or shards are deleted (after a while, in BlockGc.tla; at any time
   here). The answer is recorded with that, and a later evaluation only gives
   it. An encode not reported in time expires, and its shards are deleted.
   Commands and reports can be lost. Shards are not lost (HealShards.tla has
   healing). A replaced version is kept, so an overwrite deletes nothing, and
   the blocks of all versions must stay: an old one can be restored, and one
   that was renamed is at another path.

   Guarded = FALSE: the commit replaces the block of whatever version is
   current (the former ConvertToEc). Untrack = FALSE: accepting a report
   leaves the encode tracked, so it can still expire. Verify = FALSE: the verifier
   passes any shards, as when the leader accepted the encoder's own report.
   Repeats: what a later evaluation goes by. "record": the recorded answer.
   "state": there is no record, and what finds nothing to replace is a refusal
   (the former Change::Encoded). "lists": the same, but it is no refusal if the
   current version has the shards. *)
EXTENDS Naturals, FiniteSets
CONSTANTS Servers, RepLocs, K, Encodes, MaxGen, Guarded, Untrack, Verify, Repeats

Rep(g) == <<"rep", g>>
Ec(e) == <<"ec", e>>
Ids == {Rep(g) : g \in 1..MaxGen} \cup {Ec(e) : e \in Encodes}

VARIABLES
    gen,     \* current version of the object
    vers,    \* block id of each version: Rep(g) or Ec(e)
    disk,    \* block ids (replicas or shards) on each server
    st,      \* per encode: "idle", "sent", "reported", "verifying", "verified",
             \* "failed", "lost", "proposed", "done"
    out,     \* per encode: the recorded answer, "none", "yes" or "no"
    bad,     \* per encode: the encoder is faulty, its shards are not the block's
    tracked, \* per encode: in the leader's tracker
    egen,    \* per encode: version it encodes
    esrc,    \* per encode: block id it encodes
    dels     \* DELETE commands not yet run: <<server, id>>
vars == <<gen, vers, disk, st, out, bad, tracked, egen, esrc, dels>>

\* The block id of the current version.
meta == vers[gen]

Init ==
    /\ gen = 1
    /\ vers = [g \in 1..MaxGen |-> Rep(g)]
    /\ disk = [s \in Servers |-> IF s \in RepLocs THEN {Rep(1)} ELSE {}]
    /\ st = [e \in Encodes |-> "idle"]
    /\ out = [e \in Encodes |-> "none"]
    /\ bad = [e \in Encodes |-> FALSE]
    /\ tracked = [e \in Encodes |-> FALSE]
    /\ egen = [e \in Encodes |-> 0]
    /\ esrc = [e \in Encodes |-> Rep(1)]
    /\ dels = {}

IsRep(id) == id[1] = "rep"

Schedule(e) ==
    /\ st[e] = "idle"
    /\ IsRep(meta)
    /\ ~\E f \in Encodes : tracked[f] /\ esrc[f] = meta
    /\ \E s \in RepLocs : meta \in disk[s]
    /\ st' = [st EXCEPT ![e] = "sent"]
    /\ bad' \in {[bad EXCEPT ![e] = b] : b \in BOOLEAN}
    /\ tracked' = [tracked EXCEPT ![e] = TRUE]
    /\ egen' = [egen EXCEPT ![e] = gen]
    /\ esrc' = [esrc EXCEPT ![e] = meta]
    /\ UNCHANGED <<out, gen, vers, disk, dels>>

\* The source writes one shard; it reads its own copy, which must still exist.
WriteShard(e, s) ==
    /\ st[e] = "sent"
    /\ \E h \in RepLocs : esrc[e] \in disk[h]
    /\ Ec(e) \notin disk[s]
    /\ disk' = [disk EXCEPT ![s] = @ \cup {Ec(e)}]
    /\ UNCHANGED <<out, bad, gen, vers, st, tracked, egen, esrc, dels>>

\* The encoder reports once every shard is written. A report before that
\* (the former EarlyReport variant) fails Check, which needs every shard.
Report(e) ==
    /\ st[e] = "sent"
    /\ \A s \in Servers : Ec(e) \in disk[s]
    /\ st' = [st EXCEPT ![e] = "reported"]
    /\ UNCHANGED <<out, bad, gen, vers, disk, tracked, egen, esrc, dels>>

Lose(e) ==
    /\ st[e] \in {"sent", "reported", "verifying", "verified", "failed"}
    /\ st' = [st EXCEPT ![e] = "lost"]
    /\ UNCHANGED <<out, bad, gen, vers, disk, tracked, egen, esrc, dels>>

Expire(e) ==
    /\ tracked[e]
    /\ tracked' = [tracked EXCEPT ![e] = FALSE]
    /\ dels' = dels \cup {<<s, Ec(e)>> : s \in Servers}
    /\ UNCHANGED <<bad, gen, vers, disk, st, out, egen, esrc>>

\* The leader takes the encoder's report and sends a VERIFY_EC.
Assign(e) ==
    /\ st[e] = "reported"
    /\ tracked[e]
    /\ st' = [st EXCEPT ![e] = "verifying"]
    /\ UNCHANGED <<out, bad, gen, vers, disk, tracked, egen, esrc, dels>>

\* The verifier reads all shards and reports whether they decode to the block.
Check(e) ==
    /\ st[e] = "verifying"
    /\ \A s \in Servers : Ec(e) \in disk[s]
    /\ st' = [st EXCEPT ![e] = IF bad[e] /\ Verify THEN "failed" ELSE "verified"]
    /\ UNCHANGED <<out, bad, gen, vers, disk, tracked, egen, esrc, dels>>

\* The leader takes a failed verification: the shards are deleted.
Reject(e) ==
    /\ st[e] = "failed"
    /\ tracked[e]
    /\ tracked' = [tracked EXCEPT ![e] = FALSE]
    /\ st' = [st EXCEPT ![e] = "done"]
    /\ dels' = dels \cup {<<s, Ec(e)>> : s \in Servers}
    /\ UNCHANGED <<out, bad, gen, vers, disk, egen, esrc>>

Accept(e) ==
    /\ st[e] = "verified"
    /\ tracked[e]
    /\ tracked' = [tracked EXCEPT ![e] = ~Untrack]
    /\ st' = [st EXCEPT ![e] = "proposed"]
    /\ UNCHANGED <<out, bad, gen, vers, disk, egen, esrc, dels>>

Takes(e) ==
    /\ vers' = [vers EXCEPT ![gen] = Ec(e)]
    /\ dels' = dels \cup {<<s, esrc[e]>> : s \in RepLocs}
    /\ out' = [out EXCEPT ![e] = "yes"]

Refuses(e) ==
    /\ dels' = dels \cup {<<s, Ec(e)>> : s \in Servers}
    /\ out' = [out EXCEPT ![e] = "no"]
    /\ UNCHANGED vers

\* An evaluation that does not find an answer it goes by.
Evaluate(e) ==
    \/ (Guarded => (gen = egen[e] /\ meta = esrc[e])) /\ Takes(e)
    \/ Refuses(e)

\* The change is evaluated. The answer arrives, or it is lost and the change
\* comes again.
Commit(e) ==
    /\ st[e] = "proposed"
    /\ st' \in {st, [st EXCEPT ![e] = "done"]}
    /\ IF \/ Repeats = "record" /\ out[e] # "none"
          \/ Repeats = "lists" /\ meta = Ec(e)
       THEN UNCHANGED <<vers, dels, out>>
       ELSE Evaluate(e)
    /\ UNCHANGED <<bad, gen, disk, tracked, egen, esrc>>

\* A client publishes a new version.
Overwrite ==
    /\ gen < MaxGen
    /\ gen' = gen + 1
    /\ disk' = [s \in Servers |-> IF s \in RepLocs THEN disk[s] \cup {Rep(gen + 1)} ELSE disk[s]]
    /\ UNCHANGED <<bad, vers, st, out, tracked, egen, esrc, dels>>

RunDelete(d) ==
    /\ d \in dels
    /\ disk' = [disk EXCEPT ![d[1]] = @ \ {d[2]}]
    /\ dels' = dels \ {d}
    /\ UNCHANGED <<out, bad, gen, vers, st, tracked, egen, esrc>>

Next ==
    \/ \E e \in Encodes :
        \/ Schedule(e) \/ Report(e) \/ Lose(e) \/ Expire(e) \/ Assign(e) \/ Check(e)
        \/ Reject(e) \/ Accept(e) \/ Commit(e)
        \/ \E s \in Servers : WriteShard(e, s)
    \/ Overwrite
    \/ \E d \in dels : RunDelete(d)

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ gen \in 1..MaxGen
    /\ vers \in [1..MaxGen -> Ids]
    /\ out \in [Encodes -> {"none", "yes", "no"}]
    /\ disk \in [Servers -> SUBSET Ids]
    /\ st \in [Encodes -> {"idle", "sent", "reported", "verifying", "verified", "failed",
                           "lost", "proposed", "done"}]
    /\ bad \in [Encodes -> BOOLEAN]
    /\ tracked \in [Encodes -> BOOLEAN]
    /\ dels \subseteq Servers \X Ids

\* The version of a block id's content.
Content(id) == IF IsRep(id) THEN id[2] ELSE egen[id[2]]

\* Every version there was reads as itself...
Current == \A g \in 1..gen : Content(vers[g]) = g

\* ...and can be read: a replica of a replicated block, or K shards.
Readable ==
    \A g \in 1..gen :
        IF IsRep(vers[g])
        THEN \E s \in RepLocs : vers[g] \in disk[s]
        ELSE Cardinality({s \in Servers : vers[g] \in disk[s]}) >= K

\* ...and holds its data: an EC block's shards decode to the block it replaced.
\* With Readable: the last copy of a version's data is never deleted.
Intact == \A g \in 1..gen : ~IsRep(vers[g]) => ~bad[vers[g][2]]
=============================================================================
