---------------------------- MODULE BlockGc ----------------------------
(* Deleting the blocks of discarded versions and staged writes
   (dfs/metaserver/src/meta.rs: publish, keep, discard; meta/step.rs: Forget;
   meta/sweep.rs; meta/keeper.rs: collect).

   Two paths, P["A"] and P["B"], which may be in different ranges. A write
   stages one new block. Publishing a write, or composing two, replaces the
   path's version, and deleting drops it. A version that is replaced or
   deleted is kept as an old one, with the time at which that was, and can be
   restored. Once it is forgotten, its blocks are garbage since that time.
   The blocks of staged writes that are aborted, or that a composed version
   does not list, are garbage at once. A rename locks A, places its version
   at B and drops it at A later, without garbage (the blocks moved). Readers
   fetch a version's blocks and read them within G ticks. Garbage is deleted
   when it has been garbage for more than G ticks, by whoever leads the range
   then: the time is in the metadata.

   Variants: NoGrace deletes garbage at once; GcRenameSource records the
   rename's source as garbage; DropKept records a composed version's own
   blocks; ReadSource lets readers fetch the source of an unfinished
   rename. Each breaks an invariant. *)
EXTENDS Naturals, FiniteSets
CONSTANTS Blocks, G, MaxTime, NoGrace, GcRenameSource, DropKept, ReadSource

Paths == {"A", "B"}
VARIABLES
    now,      \* the clock of the leaders
    file,     \* blocks of the version of each path ({} = no version)
    old,      \* old versions of each path: <<blocks, since>>
    writes,   \* staged single-block writes of each path
    used,     \* blocks ever allocated (ids are never reused)
    disk,     \* blocks present on the ChunkServers
    garbage,  \* recorded garbage of each path: <<block, since>>
    rename,   \* "idle", "moving" (B has the version, A still lists it), "done"
    readers   \* active reads: <<block, start time>>
vars == <<now, file, old, writes, used, disk, garbage, rename, readers>>

Init ==
    /\ now = 0
    /\ file = [p \in Paths |-> {}]
    /\ old = [p \in Paths |-> {}]
    /\ writes = [p \in Paths |-> {}]
    /\ used = {}
    /\ disk = {}
    /\ garbage = [p \in Paths |-> {}]
    /\ rename = "idle"
    /\ readers = {}

\* A's path is locked while its version is moving.
Locked(p) == p = "A" /\ rename = "moving"

Discard(p, dropped, since) ==
    garbage' = [garbage EXCEPT ![p] = @ \cup {<<b, since>> : b \in dropped}]

\* The current version of p, if there is one, becomes an old one.
Kept(p) == IF file[p] = {} THEN {} ELSE {<<file[p], now>>}

Stage(p, b) ==
    /\ b \notin used
    /\ ~Locked(p)
    /\ used' = used \cup {b}
    /\ disk' = disk \cup {b}
    /\ writes' = [writes EXCEPT ![p] = @ \cup {b}]
    /\ UNCHANGED <<now, file, old, garbage, rename, readers>>

Publish(p, b) ==
    /\ b \in writes[p]
    /\ ~Locked(p)
    /\ file' = [file EXCEPT ![p] = {b}]
    /\ old' = [old EXCEPT ![p] = @ \cup Kept(p)]
    /\ writes' = [writes EXCEPT ![p] = @ \ {b}]
    /\ UNCHANGED <<now, used, disk, garbage, rename, readers>>

\* A multipart completion: the version is made of two parts' blocks.
Compose(p, b1, b2) ==
    /\ b1 # b2
    /\ {b1, b2} \subseteq writes[p]
    /\ ~Locked(p)
    /\ file' = [file EXCEPT ![p] = {b1, b2}]
    /\ old' = [old EXCEPT ![p] = @ \cup Kept(p)]
    /\ writes' = [writes EXCEPT ![p] = @ \ {b1, b2}]
    /\ IF DropKept THEN Discard(p, {b1, b2}, now) ELSE UNCHANGED garbage
    /\ UNCHANGED <<now, used, disk, rename, readers>>

Abort(p, b) ==
    /\ b \in writes[p]
    /\ writes' = [writes EXCEPT ![p] = @ \ {b}]
    /\ Discard(p, {b}, now)
    /\ UNCHANGED <<now, file, old, used, disk, rename, readers>>

Delete(p) ==
    /\ file[p] # {}
    /\ ~Locked(p)
    /\ file' = [file EXCEPT ![p] = {}]
    /\ old' = [old EXCEPT ![p] = @ \cup Kept(p)]
    /\ UNCHANGED <<now, writes, used, disk, garbage, rename, readers>>

Restore(p, v) ==
    /\ v \in old[p]
    /\ ~Locked(p)
    /\ file' = [file EXCEPT ![p] = v[1]]
    /\ old' = [old EXCEPT ![p] = (@ \ {v}) \cup Kept(p)]
    /\ UNCHANGED <<now, writes, used, disk, garbage, rename, readers>>

\* Nobody has fetched the version since it was replaced.
Forget(p, v) ==
    /\ v \in old[p]
    /\ old' = [old EXCEPT ![p] = @ \ {v}]
    /\ Discard(p, v[1], v[2])
    /\ UNCHANGED <<now, file, writes, used, disk, rename, readers>>

\* A is locked, and B's path gets A's version.
RenameCommit ==
    /\ rename = "idle"
    /\ file["A"] # {}
    /\ file["B"] = {}
    /\ file' = [file EXCEPT !["B"] = file["A"]]
    /\ rename' = "moving"
    /\ UNCHANGED <<now, old, writes, used, disk, garbage, readers>>

\* The source is dropped and unlocked.
RenameFinish ==
    /\ rename = "moving"
    /\ file' = [file EXCEPT !["A"] = {}]
    /\ IF GcRenameSource THEN Discard("A", file["A"], now) ELSE UNCHANGED garbage
    /\ rename' = "done"
    /\ UNCHANGED <<now, old, writes, used, disk, readers>>

ReadStart(p) ==
    /\ file[p] # {}
    /\ ReadSource \/ ~Locked(p)
    /\ readers' = readers \cup {<<b, now>> : b \in file[p]}
    /\ UNCHANGED <<now, file, old, writes, used, disk, garbage, rename>>

ReadEnd(r) ==
    /\ readers' = readers \ {r}
    /\ UNCHANGED <<now, file, old, writes, used, disk, garbage, rename>>

\* Time passes; no read lasts more than G ticks.
Tick ==
    /\ now < MaxTime
    /\ \A r \in readers : now + 1 - r[2] <= G
    /\ now' = now + 1
    /\ UNCHANGED <<file, old, writes, used, disk, garbage, rename, readers>>

Collect(p, g) ==
    /\ g \in garbage[p]
    /\ NoGrace \/ now > g[2] + G
    /\ disk' = disk \ {g[1]}
    /\ garbage' = [garbage EXCEPT ![p] = @ \ {g}]
    /\ UNCHANGED <<now, file, old, writes, used, rename, readers>>

Next ==
    \/ \E p \in Paths :
        \/ Delete(p) \/ ReadStart(p)
        \/ \E b \in Blocks : Stage(p, b) \/ Publish(p, b) \/ Abort(p, b)
        \/ \E b1, b2 \in Blocks : Compose(p, b1, b2)
        \/ \E v \in old[p] : Restore(p, v) \/ Forget(p, v)
        \/ \E g \in garbage[p] : Collect(p, g)
    \/ RenameCommit \/ RenameFinish \/ Tick
    \/ \E r \in readers : ReadEnd(r)

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ now \in 0..MaxTime
    /\ \A p \in Paths : file[p] \subseteq Blocks /\ writes[p] \subseteq Blocks
    /\ disk \subseteq Blocks

\* Every block that a version, also an old one, or a staged write lists is
\* stored. The source of a rename in progress is excepted: its version lives
\* on at B, and nobody may read it (ReadStart).
Listed ==
    \A p \in Paths :
        /\ ~Locked(p) => file[p] \subseteq disk
        /\ writes[p] \subseteq disk
        /\ \A v \in old[p] : v[1] \subseteq disk

\* Every block an active reader reads is stored.
ReadsComplete == \A r \in readers : r[1] \in disk
=============================================================================
