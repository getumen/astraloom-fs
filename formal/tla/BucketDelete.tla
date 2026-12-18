--------------------------- MODULE BucketDelete ---------------------------
(* Deleting a bucket while objects are written to it
   (dfs/s3_server/src/handlers.rs: delete_bucket; dfs/metaserver/src/
   master.rs: install with a container, delete_if_empty).

   A bucket exists while its marker does. A writer checks that the bucket
   exists (the gateway's require_bucket), stages its write (CreateFile),
   then commits it. The commit of a write with a container publishes it
   only if the container (the marker) exists. Deleting a bucket is one
   step at the shard's Raft state machine: it deletes the marker only if
   no object is under the bucket's prefix, and aborts the staged writes
   under it. A bucket can be created again and objects deleted.

   NoOrphans: a deleted bucket has no objects.

   Variants (each must violate NoOrphans):
   - "checkThenDelete": the gateway before this design, which listed the
     bucket and then deleted the marker in a second request, and whose
     commits did not check the bucket;
   - "noCommitCheck": the delete is atomic, but a commit does not check the
     container. *)
EXTENDS FiniteSets

CONSTANTS Writers, Mode

VARIABLES
    bucket,   \* the marker exists
    objects,  \* the writers whose object is published
    staged,   \* the writers whose write is staged in the shard's state
    pc,       \* writer -> "idle" | "checked" | "staged" | "done"
    del       \* the two-step delete: "idle" | "checked"
vars == <<bucket, objects, staged, pc, del>>

Init ==
    /\ bucket = TRUE
    /\ objects = {}
    /\ staged = {}
    /\ pc = [w \in Writers |-> "idle"]
    /\ del = "idle"

CheckBucket(w) ==
    /\ pc[w] = "idle"
    /\ bucket
    /\ pc' = [pc EXCEPT ![w] = "checked"]
    /\ UNCHANGED <<bucket, objects, staged, del>>

Stage(w) ==
    /\ pc[w] = "checked"
    /\ pc' = [pc EXCEPT ![w] = "staged"]
    /\ staged' = staged \cup {w}
    /\ UNCHANGED <<bucket, objects, del>>

Commit(w) ==
    /\ pc[w] = "staged"
    /\ pc' = [pc EXCEPT ![w] = "done"]
    /\ staged' = staged \ {w}
    /\ IF w \in staged /\ (bucket \/ Mode # "safe")
       THEN objects' = objects \cup {w}
       ELSE UNCHANGED objects
    /\ UNCHANGED <<bucket, del>>

DeleteObject(w) ==
    /\ w \in objects
    /\ objects' = objects \ {w}
    /\ UNCHANGED <<bucket, staged, pc, del>>

DeleteBucket ==
    /\ Mode # "checkThenDelete"
    /\ bucket
    /\ objects = {}
    /\ bucket' = FALSE
    /\ staged' = {}
    /\ UNCHANGED <<objects, pc, del>>

ListEmpty ==
    /\ Mode = "checkThenDelete"
    /\ del = "idle"
    /\ bucket
    /\ objects = {}
    /\ del' = "checked"
    /\ UNCHANGED <<bucket, objects, staged, pc>>

DeleteMarker ==
    /\ del = "checked"
    /\ bucket' = FALSE
    /\ del' = "idle"
    /\ UNCHANGED <<objects, staged, pc>>

CreateBucket ==
    /\ ~bucket
    /\ bucket' = TRUE
    /\ UNCHANGED <<objects, staged, pc, del>>

Next ==
    \/ \E w \in Writers : CheckBucket(w) \/ Stage(w) \/ Commit(w) \/ DeleteObject(w)
    \/ DeleteBucket \/ ListEmpty \/ DeleteMarker \/ CreateBucket

Spec == Init /\ [][Next]_vars

NoOrphans == ~bucket => objects = {}
=============================================================================
