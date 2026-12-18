---------------------------- MODULE ClientDedup ----------------------------
\* Exactly-once client requests over Raft (Raft dissertation, 6.3), as
\* dfs/metaserver/src/sessions.rs does them.
\*
\* Raft is abstracted to what a client can observe of it: one ordered log
\* whose prefix up to `commit` is committed and applied in order. A leader
\* appends an attempt that reaches it and answers it once the entry is
\* applied. A leader change fails every attempt waiting for an answer (the
\* client retries it) and keeps any prefix of the uncommitted entries: an
\* entry of the deposed leader may still commit after the client retried.
\* Assumed of Raft, and checked by formal/tla/Raft.tla: committed entries
\* are never lost or reordered, and every replica applies the same
\* sequence. Refusals before an append are left out: they change nothing.
\*
\* A client sends its requests one at a time and retries each until it is
\* answered: after a leader change or a timeout. An attempt may reach a
\* leader late, after the client had its answer from another attempt.
\* Leader changes and timeouts together are at most MaxFaults. The state
\* machine is a counter: applying a request adds one and answers the new
\* value, so a second application changes both the state and the answer.
\* Session expiry is in ClientSessionExpiry.tla.
\*
\* Mode "dedup" is the code: every attempt carries the request's (client,
\* seq) and the client's acknowledgement (the smallest seq it still waits
\* for); applying an entry answers a repeat from the session table and
\* refuses a request older than the acknowledgement. Broken variants:
\* "noTable" applies every entry (the code before); "newSeq" gives each
\* attempt a new seq; "ackOwn" acknowledges the request in its own
\* attempts, so its answer is forgotten when it is applied; "noStaleCheck"
\* applies a request older than the acknowledgement.
EXTENDS Naturals, Sequences

CONSTANTS Clients, NumRequests, MaxFaults, MaxLog, Mode

Requests == 1..NumRequests
Seqs == 1..MaxLog
STALE == 0 - 1

VARIABLES
    log,         \* entries [c, r (the request), s (its seq), a (acknowledged below)]
    commit,      \* the entries log[1..commit] are committed and applied
    changes,     \* leader changes and timeouts so far
    net,         \* attempts sent and not yet appended
    waiting,     \* indexes of entries whose attempt the leader will answer
    cur,         \* cur[c]: the client's request; NumRequests + 1 when done
    sent,        \* sent[c]: an attempt of cur[c] waits for an answer
    nextSeq,     \* nextSeq[c]: the seq of the client's next new attempt
    x,           \* the state machine
    result,      \* result[i]: the answer of the application of log entry i
    table,       \* table[c][s]: the recorded answer of seq s, 0 if none
    acked,       \* acked[c]: responses of seqs below it are forgotten
    applies,     \* applies[c][r]: how often request r of client c was applied
    first,       \* first[c][r]: the answer of its first application, 0 if none
    answers      \* answers[c][r]: what the client was told, 0 if nothing

vars == <<log, commit, changes, net, waiting, cur, sent, nextSeq, x, result,
          table, acked, applies, first, answers>>

Init ==
    /\ log = <<>>
    /\ commit = 0
    /\ changes = 0
    /\ net = {}
    /\ waiting = {}
    /\ cur = [c \in Clients |-> 1]
    /\ sent = [c \in Clients |-> FALSE]
    /\ nextSeq = [c \in Clients |-> 1]
    /\ x = 0
    /\ result = <<>>
    /\ table = [c \in Clients |-> [s \in Seqs |-> 0]]
    /\ acked = [c \in Clients |-> 1]
    /\ applies = [c \in Clients |-> [r \in Requests |-> 0]]
    /\ first = [c \in Clients |-> [r \in Requests |-> 0]]
    /\ answers = [c \in Clients |-> [r \in Requests |-> 0]]

\* The client sends an attempt of its request.
Send(c) ==
    /\ cur[c] \in Requests
    /\ ~sent[c]
    /\ LET s == IF Mode = "newSeq" THEN nextSeq[c] ELSE cur[c]
           \* A request acknowledges every answer before it.
       IN /\ net' = net \cup {[c |-> c, r |-> cur[c], s |-> s,
                                a |-> IF Mode = "ackOwn" THEN s + 1 ELSE s]}
          /\ nextSeq' = [nextSeq EXCEPT ![c] = s + 1]
    /\ sent' = [sent EXCEPT ![c] = TRUE]
    /\ UNCHANGED <<log, commit, changes, waiting, cur, x, result, table, acked,
                   applies, first, answers>>

\* An attempt reaches the leader, which appends it.
Deliver(m) ==
    /\ Len(log) < MaxLog
    /\ log' = Append(log, m)
    /\ net' = net \ {m}
    /\ waiting' = waiting \cup {Len(log) + 1}
    /\ UNCHANGED <<commit, changes, cur, sent, nextSeq, x, result, table,
                   acked, applies, first, answers>>

\* The client stops waiting for its attempt and will retry.
Timeout(c) ==
    /\ changes < MaxFaults
    /\ sent[c]
    /\ changes' = changes + 1
    /\ sent' = [sent EXCEPT ![c] = FALSE]
    /\ UNCHANGED <<log, commit, net, waiting, cur, nextSeq, x, result, table,
                   acked, applies, first, answers>>

Max(a, b) == IF a > b THEN a ELSE b

\* The next entry commits, and the state machine applies it.
Apply ==
    /\ commit < Len(log)
    /\ LET i == commit + 1
           e == log[i]
           ack == IF Mode = "noTable" THEN acked[e.c] ELSE Max(acked[e.c], e.a)
           repeat == Mode # "noTable" /\ e.s >= ack /\ table[e.c][e.s] # 0
           stale == Mode \notin {"noTable", "noStaleCheck"} /\ e.s < ack
           apply == ~repeat /\ ~stale
           v == x + 1
       IN /\ commit' = i
          /\ acked' = [acked EXCEPT ![e.c] = ack]
          /\ x' = IF apply THEN v ELSE x
          /\ result' = Append(result,
                IF stale THEN STALE ELSE IF repeat THEN table[e.c][e.s] ELSE v)
          /\ table' = [table EXCEPT ![e.c] =
                [s \in Seqs |-> IF s < ack THEN 0
                                ELSE IF apply /\ s = e.s THEN v
                                ELSE table[e.c][s]]]
          /\ applies' = IF apply
                        THEN [applies EXCEPT ![e.c][e.r] = @ + 1]
                        ELSE applies
          /\ first' = IF apply /\ first[e.c][e.r] = 0
                      THEN [first EXCEPT ![e.c][e.r] = v]
                      ELSE first
    /\ UNCHANGED <<log, changes, net, waiting, cur, sent, nextSeq, answers>>

\* The leader answers an applied attempt. A client waiting for the request
\* takes the answer and moves on; any other ignores it.
Answer(i) ==
    /\ i \in waiting
    /\ i <= commit
    /\ LET c == log[i].c
           taken == sent[c] /\ log[i].r = cur[c]
       IN /\ answers' = IF taken
                        THEN [answers EXCEPT ![c][log[i].r] = result[i]]
                        ELSE answers
          /\ cur' = IF taken THEN [cur EXCEPT ![c] = @ + 1] ELSE cur
          /\ sent' = IF taken THEN [sent EXCEPT ![c] = FALSE] ELSE sent
    /\ waiting' = waiting \ {i}
    /\ UNCHANGED <<log, commit, changes, net, nextSeq, x, result, table, acked,
                   applies, first>>

\* A new leader keeps the committed entries and some of the others; every
\* attempt waiting for an answer fails, and its client retries it.
LeaderChange ==
    /\ changes < MaxFaults
    /\ \E k \in commit..Len(log) : log' = SubSeq(log, 1, k)
    /\ changes' = changes + 1
    /\ waiting' = {}
    /\ sent' = [c \in Clients |-> FALSE]
    /\ UNCHANGED <<commit, net, cur, nextSeq, x, result, table, acked, applies,
                   first, answers>>

Next ==
    \/ \E c \in Clients : Send(c) \/ Timeout(c)
    \/ \E m \in net : Deliver(m)
    \/ Apply
    \/ \E i \in waiting : Answer(i)
    \/ LeaderChange

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ commit \in 0..Len(log)
    /\ waiting \subseteq 1..Len(log)

\* Each request of each client is applied at most once.
AppliedOnce ==
    \A c \in Clients, r \in Requests : applies[c][r] <= 1

\* A client is told the answer of its request's (first) application.
AnswersFirst ==
    \A c \in Clients, r \in Requests :
        answers[c][r] # 0 => answers[c][r] = first[c][r]

=============================================================================
