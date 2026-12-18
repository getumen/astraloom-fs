--------------------------- MODULE RaftTwoChanges ---------------------------
(* Two membership changes in a row (Raft.tla), along a scenario: four
   servers, s1 to s3 the initial members and s4 started to join them.

    1. s2 leads term 1 (elected by s1), adds s4 and then removes s1; each
       configuration entry is committed by s1, s2 and s4. s3 hears nothing.
    2. s2 crashes and restarts (its commit index starts over at 0) and wins
       term 2 with s4. Before it commits anything it gives s3 its log: s3
       stores every configuration entry and commits none.
    3. s2 commits a client request with s4.
    4. s3 times out and asks for votes.

   Each phase is a goal and the steps that may reach it; TLC explores every
   interleaving of them (deliveries, refusals, retries, the order of the
   replies) within the bounds, and a phase whose goal is reached hands over
   to the next. A replication phase to a server that is not the leader's
   peer is skipped. Without LogConfig (configurations taking effect when
   applied), s3 still counts the initial members in phase 4, and s1, removed
   but holding an older log, elects it: s3 leads term 3 without the request
   committed in term 2 (LeaderCompleteness). With LogConfig, s3 counts s2, s3
   and s4 and is never elected. *)
EXTENDS Raft

CONSTANTS s1, s2, s3, s4

VARIABLE phase

\* The phases: <<"elect", candidate, voters>> (messages to the others are
\* lost), <<"sync", leader, follower>> (the leader replicates until the
\* follower holds its log), or <<"do", step>>.
Phases ==
    << <<"elect", s2, {s1}>>, <<"sync", s2, s1>>,
       <<"do", "add">>, <<"sync", s2, s4>>,
       <<"do", "promote">>, <<"sync", s2, s1>>, <<"sync", s2, s4>>,
       <<"do", "finalize">>, <<"sync", s2, s1>>, <<"sync", s2, s4>>,
       <<"do", "remove">>, <<"sync", s2, s1>>, <<"sync", s2, s4>>,
       <<"do", "finalize">>, <<"sync", s2, s1>>, <<"sync", s2, s4>>,
       <<"do", "restart">>, <<"elect", s2, {s4}>>, <<"sync", s2, s3>>,
       <<"do", "request">>, <<"sync", s2, s4>>,
       <<"elect", s3, {s1, s2, s4}>> >>

Do(step) ==
    CASE step = "add" -> BeginAdd(s2, s4)
      [] step = "promote" -> Promote(s2)
      [] step = "finalize" -> Finalize(s2)
      [] step = "remove" -> BeginRemove(s2, s1)
      [] step = "restart" -> Restart(s2)
      [] step = "request" -> ClientRequest(s2)

Goal(p) ==
    CASE p[1] = "elect" -> srv[p[2]].role = "Leader" /\ messages = {}
      [] p[1] = "sync" -> /\ messages = {}
                          /\ \/ p[3] \notin srv[p[2]].peers
                             \/ srv[p[2]].match[p[3]] = LastIndex(srv[p[2]])

Act(p) ==
    CASE p[1] = "elect" ->
           \/ /\ srv[p[2]].role # "Leader"
              /\ messages = {}
              /\ Timeout(p[2])
           \/ \E m \in messages : /\ m.dst \in p[3] \cup {p[2]}
                                  /\ Receive(m, FALSE)
           \/ \E m \in messages : /\ m.dst \notin p[3] \cup {p[2]}
                                  /\ Drop(m)
      [] p[1] = "sync" ->
           \/ messages = {} /\ SendAppendEntries(p[2], p[3])
           \/ \E m \in messages : Receive(m, FALSE)

TwoChangesInit == Init /\ phase = 1

TwoChangesNext ==
    LET p == Phases[phase]
    IN IF p[1] = "do"
         THEN Do(p[2]) /\ phase' = phase + 1
       ELSE IF Goal(p) /\ phase < Len(Phases)
         THEN phase' = phase + 1 /\ UNCHANGED vars
       ELSE Act(p) /\ UNCHANGED phase

TwoChangesSpec == TwoChangesInit /\ [][TwoChangesNext]_<<vars, phase>>

\* The scenario gets to its last phase (a check that it is not cut short).
BeforeLastPhase == phase < Len(Phases)
=============================================================================
