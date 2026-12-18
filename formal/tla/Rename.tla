----------------------------- MODULE Rename -----------------------------
EXTENDS Naturals
CONSTANT UnsafeDelete
VARIABLES source, dest, coordinator, participant, reply, ack
vars == <<source, dest, coordinator, participant, reply, ack>>

\* One transaction, one source and an initially empty destination.
Init == /\ source = TRUE /\ dest = FALSE
        /\ coordinator = "pending" /\ participant = "absent"
        /\ reply = FALSE /\ ack = FALSE

CoordinatorPrepare == /\ coordinator = "pending"
                      /\ coordinator' = "prepared"
                      /\ UNCHANGED <<source, dest, participant, reply, ack>>

ParticipantPrepare == /\ coordinator = "prepared" /\ participant = "absent"
                      /\ participant' = "prepared"
                      /\ UNCHANGED <<source, dest, coordinator, reply, ack>>

\* The participant applies the create before responding. The coordinator can
\* retry this after a timeout, including when a previous response was lost.
ParticipantCommit == /\ coordinator \in {"prepared", "committed"}
                     /\ participant \in {"prepared", "committed"}
                     /\ dest' = TRUE /\ participant' = "committed"
                     /\ reply' = TRUE
                     /\ UNCHANGED <<source, coordinator, ack>>

ReceiveReply == /\ reply /\ ack' = TRUE /\ reply' = FALSE
                /\ UNCHANGED <<source, dest, coordinator, participant>>
LoseReply == /\ reply /\ reply' = FALSE
             /\ UNCHANGED <<source, dest, coordinator, participant, ack>>

\* Normal rename and recovery both delete only after a successful response.
DeleteSource == /\ coordinator = "prepared" /\ source
                /\ (ack \/ UnsafeDelete)
                /\ source' = FALSE
                /\ UNCHANGED <<dest, coordinator, participant, reply, ack>>

Finish == /\ coordinator = "prepared" /\ ~source
          /\ coordinator' = "committed"
          /\ UNCHANGED <<source, dest, participant, reply, ack>>

\* Crashes lose in-flight responses and local acknowledgement, not Raft data.
Crash == /\ reply \/ ack
         /\ reply' = FALSE /\ ack' = FALSE
         /\ UNCHANGED <<source, dest, coordinator, participant>>

\* A failed prepare response can race with recovery committing the participant.
Abort == /\ coordinator = "prepared" /\ participant \in {"absent", "prepared", "committed"}
         /\ coordinator' = "aborted"
         /\ UNCHANGED <<source, dest, participant, reply, ack>>

Next == CoordinatorPrepare \/ ParticipantPrepare \/ ParticipantCommit
        \/ ReceiveReply \/ LoseReply \/ DeleteSource \/ Finish \/ Crash \/ Abort
Spec == Init /\ [][Next]_vars
TypeOK == /\ source \in BOOLEAN /\ dest \in BOOLEAN /\ reply \in BOOLEAN /\ ack \in BOOLEAN
          /\ coordinator \in {"pending", "prepared", "committed", "aborted"}
          /\ participant \in {"absent", "prepared", "committed"}
NoDataLoss == source \/ dest
=============================================================================
