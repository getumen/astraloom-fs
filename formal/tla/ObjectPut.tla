------------------------------ MODULE ObjectPut ------------------------------
(* PUT of one object key by concurrent writers, with S3/GCS semantics.

   A writer stages its data (invisible to readers), then commits. A commit
   is one atomic step at the shard's Raft state machine: it checks the
   writer's precondition against the current version and, if it holds,
   installs the new version with its metadata (ETag, user metadata, SSE
   key) in the same step. Preconditions:
   - "none":   overwrite whatever is there (plain PUT);
   - "absent": create only if there is no object (If-None-Match: *,
               GCS ifGenerationMatch=0);
   - "match":  replace only the version the writer saw (If-Match: <etag>,
               GCS ifGenerationMatch=<generation>).
   A delete removes the current version.

   Readers see `obj`: the data and the metadata of the current version (0 =
   no object). Invariants:
   - Consistent: the data and the metadata belong to the same version
     (with SSE, data under another version's key cannot be decrypted);
   - NoSpuriousAbsence: once a PUT succeeded, the object is missing only
     after a delete (an overwrite never makes it disappear);
   - PreconditionsHold: every successful conditional PUT's precondition
     held at the moment it took effect (so of two If-None-Match: * PUTs
     of a missing key at most one succeeds, and an If-Match PUT never
     overwrites a version it did not see).

   Broken variants (each must violate an invariant):
   - "deleteThenCreate": the S3 gateway before this design. An overwrite
     deletes the object, creates it again, then writes the metadata as a
     separate file, in three steps.
   - "checkAtStage": the precondition is checked when the writer starts
     staging, not when it commits.
   - "noRecord": a retried commit (the client lost the reply) reports
     success only if its version is still current, as the code did before
     it recorded recent commits.

   A writer whose commit succeeded may retry it once, as a client does
   when the reply is lost. RetriesSucceed: the retry reports success and
   changes nothing. (A retry of a refused commit checks the precondition
   again, which is a Commit.) *)
EXTENDS Naturals

CONSTANTS Writers, MaxDeletes, Mode

\* Versions are numbered 1, 2, ...; 0 means "no object" (or "no metadata").
VARIABLES
    obj,        \* [data |-> version, meta |-> version] that readers see
    nextVer,    \* the next version number
    pc,         \* writer -> "idle" | "staged" | "deleted" | "created" | "done"
    pre,        \* writer -> "none" | "absent" | "match"
    seen,       \* writer -> the version it saw when it chose "match"
    ver,        \* writer -> the version it is writing
    deletes,    \* number of deletes so far
    present,    \* ghost: a PUT succeeded and no delete followed
    condOK,     \* ghost: every successful conditional PUT's precondition held
    installed,  \* writer -> its commit installed its version
    retried,    \* writer -> it retried its commit
    retryOK     \* ghost: every retry of a successful commit reported success

vars == <<obj, nextVer, pc, pre, seen, ver, deletes, present, condOK,
          installed, retried, retryOK>>
rvars == <<installed, retried, retryOK>>

Absent == [data |-> 0, meta |-> 0]

Init ==
    /\ obj = Absent
    /\ nextVer = 1
    /\ pc = [w \in Writers |-> "idle"]
    /\ pre = [w \in Writers |-> "none"]
    /\ seen = [w \in Writers |-> 0]
    /\ ver = [w \in Writers |-> 0]
    /\ deletes = 0
    /\ present = FALSE
    /\ condOK = TRUE
    /\ installed = [w \in Writers |-> FALSE]
    /\ retried = [w \in Writers |-> FALSE]
    /\ retryOK = TRUE

Holds(p, s) ==
    \/ p = "none"
    \/ p = "absent" /\ obj.data = 0
    \/ p = "match" /\ obj.data = s /\ s # 0

\* The writer chooses a precondition and stages its data under a new version.
Stage(w) ==
    /\ pc[w] = "idle"
    /\ \E p \in {"none", "absent", "match"} :
         /\ p = "match" => obj.data # 0
         /\ pre' = [pre EXCEPT ![w] = p]
         /\ seen' = [seen EXCEPT ![w] = obj.data]
         \* checkAtStage: a failed check ends the PUT; a passed one is not repeated.
         /\ IF Mode = "checkAtStage" /\ ~Holds(p, obj.data)
            THEN pc' = [pc EXCEPT ![w] = "done"]
            ELSE pc' = [pc EXCEPT ![w] = "staged"]
    /\ ver' = [ver EXCEPT ![w] = nextVer]
    /\ nextVer' = nextVer + 1
    /\ UNCHANGED <<obj, deletes, present, condOK>>
    /\ UNCHANGED rvars

Install(w) ==
    /\ obj' = [data |-> ver[w], meta |-> ver[w]]
    /\ present' = TRUE
    /\ condOK' = (condOK /\ Holds(pre[w], seen[w]))

\* The commit: check and install in one step.
Commit(w) ==
    /\ Mode # "deleteThenCreate"
    /\ pc[w] = "staged"
    /\ pc' = [pc EXCEPT ![w] = "done"]
    /\ IF Mode = "checkAtStage" \/ Holds(pre[w], seen[w])
       THEN Install(w) /\ installed' = [installed EXCEPT ![w] = TRUE]
       ELSE UNCHANGED <<obj, present, condOK, installed>>
    /\ UNCHANGED <<nextVer, pre, seen, ver, deletes, retried, retryOK>>

\* deleteThenCreate: delete, create without metadata, then write metadata.
DeleteOld(w) ==
    /\ Mode = "deleteThenCreate"
    /\ pc[w] = "staged"
    /\ obj' = Absent
    /\ pc' = [pc EXCEPT ![w] = "deleted"]
    /\ UNCHANGED <<nextVer, pre, seen, ver, deletes, present, condOK>>
    /\ UNCHANGED rvars

CreateNew(w) ==
    /\ pc[w] = "deleted"
    /\ pc' = [pc EXCEPT ![w] = "created"]
    /\ IF obj.data = 0   \* the create fails if another writer created first
       THEN /\ obj' = [obj EXCEPT !.data = ver[w]]
            /\ present' = TRUE
            /\ condOK' = (condOK /\ Holds(pre[w], seen[w]))
       ELSE UNCHANGED <<obj, present, condOK>>
    /\ UNCHANGED <<nextVer, pre, seen, ver, deletes>>
    /\ UNCHANGED rvars

WriteMeta(w) ==
    /\ pc[w] = "created"
    /\ obj' = [obj EXCEPT !.meta = ver[w]]
    /\ pc' = [pc EXCEPT ![w] = "done"]
    /\ UNCHANGED <<nextVer, pre, seen, ver, deletes, present, condOK>>
    /\ UNCHANGED rvars

Delete ==
    /\ deletes < MaxDeletes
    /\ obj' = Absent
    /\ deletes' = deletes + 1
    /\ present' = FALSE
    /\ UNCHANGED <<nextVer, pc, pre, seen, ver, condOK>>
    /\ UNCHANGED rvars

\* The client lost the reply of its successful commit and sends it again.
Retry(w) ==
    /\ installed[w]
    /\ ~retried[w]
    /\ retried' = [retried EXCEPT ![w] = TRUE]
    /\ retryOK' = (retryOK /\ (Mode # "noRecord" \/ obj.data = ver[w]))
    /\ UNCHANGED <<obj, nextVer, pc, pre, seen, ver, deletes, present, condOK, installed>>

Next ==
    \/ \E w \in Writers :
        Stage(w) \/ Commit(w) \/ DeleteOld(w) \/ CreateNew(w) \/ WriteMeta(w) \/ Retry(w)
    \/ Delete

Spec == Init /\ [][Next]_vars

Consistent == obj.data # 0 => obj.meta = obj.data
NoSpuriousAbsence == present => obj.data # 0
PreconditionsHold == condOK
RetriesSucceed == retryOK
=============================================================================
