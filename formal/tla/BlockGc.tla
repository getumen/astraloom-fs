---------------------------- MODULE BlockGc ----------------------------
(* Deleting the blocks of discarded versions and staged writes
   (dfs/metaserver/src/master.rs: install, discard_blocks, collect_garbage,
   is_moving_away; simple_raft.rs: DeleteFile, AbortWrite, ForgetGarbage).

   Two shards, one path each (P[A] on shard A, P[B] on shard B). A write
   stages one new block; publishing a write, or composing two, replaces the
   path's version; aborting drops a staged write; deleting drops the
   version. Each of these records as garbage the blocks it drops and the new
   version does not list. A cross-shard rename moves A's version to B:
   B installs it, and A drops it later, without recording garbage (the
   blocks moved). Readers fetch a version's blocks and read them within G
   ticks. The leader of a shard notes when it first sees a garbage block
   and deletes it G ticks later; a new leader starts over.

   Variants: NoGrace deletes garbage at once; GcRenameSource records the
   rename's source as garbage; DropKept records a composed version's own
   blocks; ReadSource lets readers fetch the source of an unfinished
   rename. Each breaks an invariant. *)
EXTENDS Naturals, FiniteSets
CONSTANTS Blocks, G, MaxTime, NoGrace, GcRenameSource, DropKept, ReadSource

Shards == {"A", "B"}
None == MaxTime + 1  \* "not seen yet"
VARIABLES
    now,      \* logical clock
    file,     \* blocks of the version of each shard's path ({} = no version)
    writes,   \* staged single-block writes of each shard
    used,     \* blocks ever allocated (ids are never reused)
    disk,     \* blocks present on the ChunkServers
    garbage,  \* recorded garbage of each shard
    seen,     \* per shard and block: when its leader first saw it as garbage
    rename,   \* "idle", "moving" (B has the version, A still lists it), "done"
    readers   \* active reads: <<block, start time>>
vars == <<now, file, writes, used, disk, garbage, seen, rename, readers>>

Init ==
    /\ now = 0
    /\ file = [s \in Shards |-> {}]
    /\ writes = [s \in Shards |-> {}]
    /\ used = {}
    /\ disk = {}
    /\ garbage = [s \in Shards |-> {}]
    /\ seen = [s \in Shards |-> [b \in Blocks |-> None]]
    /\ rename = "idle"
    /\ readers = {}

\* A's path is locked while its version is moving.
Locked(s) == s = "A" /\ rename = "moving"

Discard(s, dropped, kept) ==
    garbage' = [garbage EXCEPT ![s] = @ \cup (dropped \ kept)]

Stage(s, b) ==
    /\ b \notin used
    /\ used' = used \cup {b}
    /\ disk' = disk \cup {b}
    /\ writes' = [writes EXCEPT ![s] = @ \cup {b}]
    /\ UNCHANGED <<now, file, garbage, seen, rename, readers>>

Publish(s, b) ==
    /\ b \in writes[s]
    /\ ~Locked(s)
    /\ file' = [file EXCEPT ![s] = {b}]
    /\ writes' = [writes EXCEPT ![s] = @ \ {b}]
    /\ Discard(s, file[s] \cup {b}, {b})
    /\ UNCHANGED <<now, used, disk, seen, rename, readers>>

\* A multipart completion: the version is made of two parts' blocks.
Compose(s, b1, b2) ==
    /\ b1 # b2
    /\ {b1, b2} \subseteq writes[s]
    /\ ~Locked(s)
    /\ file' = [file EXCEPT ![s] = {b1, b2}]
    /\ writes' = [writes EXCEPT ![s] = @ \ {b1, b2}]
    /\ Discard(s, file[s] \cup {b1, b2}, IF DropKept THEN {} ELSE {b1, b2})
    /\ UNCHANGED <<now, used, disk, seen, rename, readers>>

Abort(s, b) ==
    /\ b \in writes[s]
    /\ writes' = [writes EXCEPT ![s] = @ \ {b}]
    /\ Discard(s, {b}, {})
    /\ UNCHANGED <<now, file, used, disk, seen, rename, readers>>

Delete(s) ==
    /\ file[s] # {}
    /\ ~Locked(s)
    /\ file' = [file EXCEPT ![s] = {}]
    /\ Discard(s, file[s], {})
    /\ UNCHANGED <<now, writes, used, disk, seen, rename, readers>>

\* The participant (B) commits: B's path gets A's version.
RenameCommit ==
    /\ rename = "idle"
    /\ file["A"] # {}
    /\ file["B"] = {}
    /\ file' = [file EXCEPT !["B"] = file["A"]]
    /\ rename' = "moving"
    /\ UNCHANGED <<now, writes, used, disk, garbage, seen, readers>>

\* The coordinator (A) deletes the source.
RenameFinish ==
    /\ rename = "moving"
    /\ file' = [file EXCEPT !["A"] = {}]
    /\ IF GcRenameSource THEN Discard("A", file["A"], {}) ELSE UNCHANGED garbage
    /\ rename' = "done"
    /\ UNCHANGED <<now, writes, used, disk, seen, readers>>

ReadStart(s) ==
    /\ file[s] # {}
    /\ ReadSource \/ ~Locked(s)
    /\ readers' = readers \cup {<<b, now>> : b \in file[s]}
    /\ UNCHANGED <<now, file, writes, used, disk, garbage, seen, rename>>

ReadEnd(r) ==
    /\ readers' = readers \ {r}
    /\ UNCHANGED <<now, file, writes, used, disk, garbage, seen, rename>>

\* Time passes; no read lasts more than G ticks.
Tick ==
    /\ now < MaxTime
    /\ \A r \in readers : now + 1 - r[2] <= G
    /\ now' = now + 1
    /\ UNCHANGED <<file, writes, used, disk, garbage, seen, rename, readers>>

See(s, b) ==
    /\ b \in garbage[s]
    /\ seen[s][b] = None
    /\ seen' = [seen EXCEPT ![s][b] = now]
    /\ UNCHANGED <<now, file, writes, used, disk, garbage, rename, readers>>

NewLeader(s) ==
    /\ seen' = [seen EXCEPT ![s] = [b \in Blocks |-> None]]
    /\ UNCHANGED <<now, file, writes, used, disk, garbage, rename, readers>>

Collect(s, b) ==
    /\ b \in garbage[s]
    /\ NoGrace \/ (seen[s][b] # None /\ now > seen[s][b] + G)
    /\ disk' = disk \ {b}
    /\ garbage' = [garbage EXCEPT ![s] = @ \ {b}]
    /\ seen' = [seen EXCEPT ![s][b] = None]
    /\ UNCHANGED <<now, file, writes, used, rename, readers>>

Next ==
    \/ \E s \in Shards :
        \/ Delete(s) \/ ReadStart(s) \/ NewLeader(s)
        \/ \E b \in Blocks :
            Stage(s, b) \/ Publish(s, b) \/ Abort(s, b) \/ See(s, b) \/ Collect(s, b)
        \/ \E b1, b2 \in Blocks : Compose(s, b1, b2)
    \/ RenameCommit \/ RenameFinish \/ Tick
    \/ \E r \in readers : ReadEnd(r)

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ now \in 0..MaxTime
    /\ \A s \in Shards : file[s] \subseteq Blocks /\ writes[s] \subseteq Blocks
    /\ disk \subseteq Blocks

\* Every block a version or a staged write lists is stored. The source of a
\* rename in progress is excepted: its version lives on at B, and nobody may
\* read it (ReadStart).
Listed ==
    \A s \in Shards :
        (~Locked(s) => file[s] \subseteq disk) /\ writes[s] \subseteq disk

\* Every block an active reader reads is stored.
ReadsComplete == \A r \in readers : r[1] \in disk
=============================================================================
