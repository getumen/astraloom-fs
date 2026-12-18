--------------------------- MODULE RenameDecision ---------------------------
(* One cross-shard rename driven by two coordinators at once: the rename
   handler and the recovery task (dfs/metaserver/src/master.rs). Recovery
   picks up a prepared record once it timed out, which may be while the
   handler still waits for an answer. Each Raft command of the coordinator
   is applied atomically with the guard it carries; an RPC to the
   participant is applied atomically and its reply may be lost. A driver
   may stop at any step (a proposal lost to a leader change, a crash).

   Decided = TRUE is the code: the coordinator records its commit decision
   (CommitDecided, only from an undecided Prepared) before any
   CommitTransaction is sent; it aborts only an undecided Prepared record
   or, after the participant refused the commit, a decided one; recovery
   aborts an undecided record and commits a decided one; the source's
   delete commits the record in the same command; inquiries answer
   COMMITTED for a decided record. Decided = FALSE is the code before:
   recovery sends CommitTransaction for any prepared record, the handler
   aborts after a failed prepare, and the delete and the commit are two
   commands, the second proposed even if the first was lost.

   Collect lets the participant drop its committed or aborted record
   ("gone"), as its cleanup does an hour after creating it, whatever the
   coordinator's state. InquiryAborts = TRUE is the code: an inquiry about
   an undecided Prepared record first records Aborted at the coordinator,
   so a participant aborts only after the coordinator did, and a
   CommitTransaction (sent only after the decision) that finds no record
   is answered as committed. With InquiryAborts = FALSE an undecided record
   is answered UNKNOWN, the participant may presume abort, and a missing
   record is refused. *)
EXTENDS Naturals
CONSTANTS Decided, InquiryAborts, Collect

VARIABLES
    source,  \* the source file exists
    dest,    \* the destination file exists
    coord,   \* the coordinator's record
    applied, \* the record's delete was applied
    part,    \* the participant's record
    pmsg,    \* a PrepareTransaction in flight
    hpc,     \* the handler's next step
    rpc      \* recovery: "idle", or the commands it is proposing

vars == <<source, dest, coord, applied, part, pmsg, hpc, rpc>>

Init ==
    /\ source = TRUE /\ dest = FALSE
    /\ coord = "pending" /\ applied = FALSE
    /\ part = "absent" /\ pmsg = FALSE
    /\ hpc = "start" /\ rpc = "idle"

\* The participant receives CommitTransaction: it commits a prepared or
\* committed record, takes a missing one as committed with InquiryAborts,
\* and refuses any other.
CommitAt(p) == p \in {"prepared", "committed"} \/ (InquiryAborts /\ p = "gone")
\* Whether the participant's record is (or stays) committed by that commit.
Creates(p) == p \in {"prepared", "committed"}

\* The coordinator's delete, with its guard; with Decided it commits too.
Delete ==
    IF Decided
    THEN IF coord = "decided" /\ ~applied
         THEN /\ source' = FALSE /\ applied' = TRUE /\ coord' = "committed"
         ELSE UNCHANGED <<source, applied, coord>>
    ELSE IF coord = "prepared" /\ ~applied
         THEN /\ source' = FALSE /\ applied' = TRUE /\ UNCHANGED coord
         ELSE UNCHANGED <<source, applied, coord>>

\* UpdateTransactionState with only_from: final states are kept.
SetFrom(from, to) == coord' = IF coord = from /\ ~applied THEN to ELSE coord
SetAny(to) == coord' = IF coord \in {"committed", "aborted"} THEN coord ELSE to

HStart ==
    /\ hpc = "start"
    /\ coord' = "prepared" /\ hpc' = "prepare" /\ pmsg' = TRUE
    /\ UNCHANGED <<source, dest, applied, part, rpc>>

\* PrepareTransaction arrives, maybe late.
PrepareArrives ==
    /\ pmsg
    /\ part' = IF part = "absent" THEN "prepared" ELSE part
    /\ pmsg' = FALSE
    /\ UNCHANGED <<source, dest, coord, applied, hpc, rpc>>

\* The prepare's answer: success from a prepared participant, or a failure
\* (refused, a timeout, a lost reply) at any time.
HPrepared ==
    /\ hpc = "prepare"
    /\ \/ /\ part \in {"prepared", "committed"}
          /\ hpc' = IF Decided THEN "decide" ELSE "commit"
       \/ hpc' = "abort"
    /\ UNCHANGED <<source, dest, coord, applied, part, pmsg, rpc>>

\* Abort while prepared (undecided), and tell the participant (maybe lost).
HAbort ==
    /\ hpc = "abort"
    /\ SetFrom("prepared", "aborted")
    /\ \E told \in BOOLEAN :
         part' = IF told /\ part = "prepared" THEN "aborted" ELSE part
    /\ hpc' = "done"
    /\ UNCHANGED <<source, dest, applied, pmsg, rpc>>

HDecide ==
    /\ hpc = "decide"
    /\ SetFrom("prepared", "decided")
    /\ hpc' = IF coord = "prepared" /\ ~applied THEN "commit" ELSE "done"
    /\ UNCHANGED <<source, dest, applied, part, pmsg, rpc>>

HCommit ==
    /\ hpc = "commit"
    /\ part' = IF Creates(part) THEN "committed" ELSE part
    /\ dest' = (dest \/ Creates(part))
    /\ \E replied \in BOOLEAN :
         hpc' = IF CommitAt(part) /\ replied THEN "delete" ELSE "done"
    /\ UNCHANGED <<source, coord, applied, pmsg, rpc>>

\* The delete, or its proposal lost; without Decided the handler then
\* proposes Committed all the same.
HDelete ==
    /\ hpc = "delete"
    /\ \/ Delete
       \/ UNCHANGED <<source, applied, coord>>
    /\ hpc' = IF Decided THEN "done" ELSE "finish"
    /\ UNCHANGED <<dest, part, pmsg, rpc>>

HFinish ==
    /\ hpc = "finish"
    /\ SetAny("committed")
    /\ hpc' = "done"
    /\ UNCHANGED <<source, dest, applied, part, pmsg, rpc>>

HStop ==
    /\ hpc \notin {"start", "done"}
    /\ hpc' = "done"
    /\ UNCHANGED <<source, dest, coord, applied, part, pmsg, rpc>>

\* Recovery reads the record and acts.
Recover ==
    /\ rpc = "idle"
    /\ IF Decided /\ coord = "prepared"
       THEN /\ SetFrom("prepared", "aborted")
            /\ UNCHANGED <<source, dest, applied, part, pmsg, rpc>>
       ELSE /\ coord = IF Decided THEN "decided" ELSE "prepared"
            /\ part' = IF Creates(part) THEN "committed" ELSE part
            /\ dest' = (dest \/ Creates(part))
            /\ \E replied \in BOOLEAN :
                 rpc' = IF ~replied THEN "idle"
                        ELSE IF CommitAt(part) THEN "delete" ELSE "refused"
            /\ UNCHANGED <<source, coord, applied, pmsg>>
    /\ UNCHANGED hpc

RDelete ==
    /\ rpc = "delete"
    /\ Delete
    /\ rpc' = IF Decided THEN "idle" ELSE "finish"
    /\ UNCHANGED <<dest, part, pmsg, hpc>>

RFinish ==
    /\ rpc = "finish"
    /\ SetAny("committed")
    /\ rpc' = "idle"
    /\ UNCHANGED <<source, dest, applied, part, pmsg, hpc>>

RRefused ==
    /\ rpc = "refused"
    /\ SetFrom(IF Decided THEN "decided" ELSE "prepared", "aborted")
    /\ rpc' = "idle"
    /\ UNCHANGED <<source, dest, applied, part, pmsg, hpc>>

RStop ==
    /\ rpc \notin {"idle"}
    /\ rpc' = "idle"
    /\ UNCHANGED <<source, dest, coord, applied, part, pmsg, hpc>>

\* A prepared participant asks the coordinator. With InquiryAborts an
\* undecided record is aborted first; without, the participant may presume
\* abort (after its retries) on no answer.
Inquire ==
    /\ part = "prepared"
    /\ LET committed == coord \in IF Decided THEN {"decided", "committed"}
                                  ELSE {"committed"}
       IN \/ /\ committed /\ part' = "committed" /\ dest' = TRUE
             /\ UNCHANGED coord
          \/ /\ ~committed /\ ~InquiryAborts
             /\ part' = "aborted" /\ UNCHANGED <<dest, coord>>
          \/ /\ ~committed /\ InquiryAborts
             /\ SetFrom("prepared", "aborted")
             /\ part' = IF coord' = "aborted" THEN "aborted" ELSE part
             /\ UNCHANGED dest
    /\ UNCHANGED <<source, applied, pmsg, hpc, rpc>>

\* The participant's cleanup drops a record that ended.
CollectRecord ==
    /\ Collect
    /\ part \in {"committed", "aborted"}
    /\ part' = "gone"
    /\ UNCHANGED <<source, dest, coord, applied, pmsg, hpc, rpc>>

Next ==
    \/ HStart \/ PrepareArrives \/ HPrepared \/ HAbort \/ HDecide \/ HCommit
    \/ HDelete \/ HFinish \/ HStop
    \/ Recover \/ RDelete \/ RFinish \/ RRefused \/ RStop \/ Inquire
    \/ CollectRecord

Spec == Init /\ [][Next]_vars

\* The file is never lost, and a transaction that ended leaves it at one
\* path: at the destination once committed, at the source once aborted.
NoDataLoss == source \/ dest
EndsAtomically ==
    /\ coord = "committed" => ~source
    /\ coord = "aborted" => ~dest
=============================================================================
