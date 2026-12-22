----------------------------- MODULE BucketClose ------------------------------
(* Deleting a bucket whose objects are in many ranges (docs/multi_raft.md,
   "Deleting a bucket"). BucketDelete.tla checks that a bucket is empty and
   deletes it in one step, which needs all of it in one shard. Here every step
   is about one path:

   - A writer stages its write, then checks that the bucket is open, then
     publishes the write if it is still staged.
   - A deleter marks the bucket as closing, under a new id, or joins the
     deletion that it finds. It then visits each path: a staged write is
     aborted, and an object ends the deletion, which opens the bucket again.
     After all paths it deletes the marker, if it is still closing under the
     id that it had when the visits began.

   The order is what makes it safe: a writer that found the bucket open had
   staged its write before the closing, and so before the visit.

   A deleter that found an object may act on it late, when another one has
   deleted the bucket, or it was closed again.

   - CheckLast = FALSE: a writer checks the bucket, then stages.
   - AbortStaged = FALSE: a visit looks for objects only.
   - Ids = FALSE: any closing will do for the last step.

   Not modelled: a deleter that stops. The bucket is closing until another one
   joins, and writes are refused, which is safe. *)
EXTENDS Naturals, FiniteSets

CONSTANTS Writers, Deleters, MaxCloses, CheckLast, AbortStaged, Ids

VARIABLES
    marker,   \* "open", "closing", "none"
    id,       \* of the last closing
    objects,  \* writers whose object is published; each has its own path
    staged,
    pc,       \* writer -> "idle", "first", "ready", "done"
    del,      \* deleter -> [pc, id, visited]
    creates

vars == <<marker, id, objects, staged, pc, del, creates>>

Idle == [pc |-> "idle", id |-> 0, visited |-> {}]

Init ==
    /\ marker = "open"
    /\ id = 0
    /\ objects = {}
    /\ staged = {}
    /\ pc = [w \in Writers |-> "idle"]
    /\ del = [d \in Deleters |-> Idle]
    /\ creates = 0

Stage(w) ==
    /\ pc[w] = IF CheckLast THEN "idle" ELSE "first"
    /\ staged' = staged \cup {w}
    /\ pc' = [pc EXCEPT ![w] = IF CheckLast THEN "first" ELSE "ready"]
    /\ UNCHANGED <<marker, id, objects, del, creates>>

Check(w) ==
    /\ pc[w] = IF CheckLast THEN "first" ELSE "idle"
    /\ pc' = [pc EXCEPT ![w] = IF marker # "open" THEN "done"
                               ELSE IF CheckLast THEN "ready" ELSE "first"]
    /\ UNCHANGED <<marker, id, objects, staged, del, creates>>

Publish(w) ==
    /\ pc[w] = "ready"
    /\ pc' = [pc EXCEPT ![w] = "done"]
    /\ staged' = staged \ {w}
    /\ objects' = IF w \in staged THEN objects \cup {w} ELSE objects
    /\ UNCHANGED <<marker, id, del, creates>>

DeleteObject(w) ==
    /\ w \in objects
    /\ objects' = objects \ {w}
    /\ UNCHANGED <<marker, id, staged, pc, del, creates>>

Close(d) ==
    /\ del[d].pc = "idle"
    /\ \/ /\ marker = "open"
          /\ id < MaxCloses
          /\ id' = id + 1
          /\ marker' = "closing"
       \/ /\ marker = "closing"
          /\ UNCHANGED <<marker, id>>
    /\ del' = [del EXCEPT ![d] = [pc |-> "visit", id |-> id', visited |-> {}]]
    /\ UNCHANGED <<objects, staged, pc, creates>>

Visit(d, w) ==
    /\ del[d].pc = "visit"
    /\ w \notin del[d].visited
    /\ IF w \in objects
       THEN /\ del' = [del EXCEPT ![d].pc = "open"]
            /\ UNCHANGED staged
       ELSE /\ del' = [del EXCEPT ![d].visited = @ \cup {w}]
            /\ staged' = IF AbortStaged THEN staged \ {w} ELSE staged
    /\ UNCHANGED <<marker, id, objects, pc, creates>>

\* The deletion that the deleter began or joined is the current one.
Mine(d) == marker = "closing" /\ (Ids => id = del[d].id)

Finish(d) ==
    /\ del[d].pc = "visit"
    /\ del[d].visited = Writers
    /\ marker' = IF Mine(d) THEN "none" ELSE marker
    /\ del' = [del EXCEPT ![d] = Idle]
    /\ UNCHANGED <<id, objects, staged, pc, creates>>

Open(d) ==
    /\ del[d].pc = "open"
    /\ marker' = IF Mine(d) THEN "open" ELSE marker
    /\ del' = [del EXCEPT ![d] = Idle]
    /\ UNCHANGED <<id, objects, staged, pc, creates>>

CreateBucket ==
    /\ marker = "none"
    /\ creates < 1
    /\ creates' = creates + 1
    /\ marker' = "open"
    /\ UNCHANGED <<id, objects, staged, pc, del>>

Next ==
    \/ CreateBucket
    \/ \E w \in Writers : Stage(w) \/ Check(w) \/ Publish(w) \/ DeleteObject(w)
    \/ \E d \in Deleters : Close(d) \/ Finish(d) \/ Open(d) \/ \E w \in Writers : Visit(d, w)

Spec == Init /\ [][Next]_vars /\ \A d \in Deleters :
            WF_vars(Finish(d)) /\ WF_vars(Open(d)) /\ WF_vars(\E w \in Writers : Visit(d, w))

\* A deleted bucket has no objects.
NoOrphans == marker = "none" => objects = {}

\* A deletion ends.
Ends == marker = "closing" ~> marker # "closing"
=============================================================================
