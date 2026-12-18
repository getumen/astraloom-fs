------------------------ MODULE ClientSessionExpiry ------------------------
\* Expiry of the client sessions of dfs/metaserver/src/sessions.rs, apart
\* from ClientDedup.tla, which checks retries over leader changes without
\* expiry.
\*
\* One client sends up to Window requests at a time. Each attempt of a
\* request carries its seq, the client id it started under, the client's
\* acknowledgement (its smallest outstanding seq) and whether an earlier
\* attempt may have been applied. Each attempt is applied once at most, in
\* any order and at any time: this abstracts Raft and the leader changes
\* ClientDedup covers, and the late commit of a deposed leader's entry. A
\* reply may be lost. The client may give up on a
\* request (its retries ran out), which acknowledges it.
\*
\* Any live session may expire at any moment: no clock is modelled, so the
\* result holds whatever the leaders' clocks do. The mark of an expired
\* session is kept for ever here; the code drops it after 25 hours, and
\* assumes that no attempt arrives that late (sessions.rs).
\*
\* Mode "rotate" is the code: an expired session refuses every request, and
\* the client starts a new one under a new id. A request refused so, no
\* attempt of which may have been applied (none was sent again while
\* another was unanswered, and no reply was lost), moves to the new id and
\* is retried; any other fails with its outcome unknown. "recreate" is the
\* code before review: a request not maybe applied re-created the expired
\* session. "noTombstone" forgets an expired session altogether.
\* "moveUncertain" moves every refused request to the new id.
\*
\* Applying a request answers a counter's next value, recorded in the
\* session; a repeat answers the recorded value (AnswersFirst).
EXTENDS Naturals, FiniteSets

CONSTANTS NumRequests, Window, MaxIds, MaxExpiries, MaxGiveUps, Mode

Requests == 1..NumRequests
Ids == 1..MaxIds
Acks == 1..(NumRequests + 1)

VARIABLES
    id,        \* the client id new requests start under
    next,      \* the next request to start
    st,        \* st[r]: "new", "out", "done" or "gaveup"
    rid,       \* rid[r]: the client id request r started under
    maybe,     \* maybe[r]: an attempt of r was sent before
    uncertain, \* uncertain[r]: an attempt of r may have been applied unseen
    net,       \* attempts sent
    sess,      \* sess[i]: the shard's session of client id i
    applies,   \* applies[r]: how often request r was applied
    counter,   \* the state machine
    first,     \* first[r]: the answer of r's first application, 0 if none
    answers,   \* answers[r]: what the client was told, 0 if nothing
    expiries,
    giveups

vars == <<id, next, st, rid, maybe, uncertain, net, sess, applies, counter, first,
          answers, expiries, giveups>>

NoSession == [st |-> "none", ack |-> 1, resp |-> {}]

Init ==
    /\ id = 1
    /\ next = 1
    /\ st = [r \in Requests |-> "new"]
    /\ rid = [r \in Requests |-> 1]
    /\ maybe = [r \in Requests |-> FALSE]
    /\ uncertain = [r \in Requests |-> FALSE]
    /\ net = {}
    /\ sess = [i \in Ids |-> NoSession]
    /\ applies = [r \in Requests |-> 0]
    /\ counter = 0
    /\ first = [r \in Requests |-> 0]
    /\ answers = [r \in Requests |-> 0]
    /\ expiries = 0
    /\ giveups = 0

Outstanding == {r \in Requests : st[r] = "out"}
Min(S) == CHOOSE x \in S : \A y \in S : x <= y
Max(a, b) == IF a > b THEN a ELSE b

Start ==
    /\ next \in Requests
    /\ Cardinality(Outstanding) < Window
    /\ id \in Ids
    /\ st' = [st EXCEPT ![next] = "out"]
    /\ rid' = [rid EXCEPT ![next] = id]
    /\ next' = next + 1
    /\ UNCHANGED <<id, maybe, uncertain, net, sess, applies, counter, first, answers,
                   expiries, giveups>>

\* An attempt of r; any later attempt may follow one that was applied. One
\* sent while another is unanswered follows a timeout: the other may have
\* been applied.
Send(r) ==
    /\ st[r] = "out"
    /\ net' = net \cup {[r |-> r, i |-> rid[r], ack |-> Min(Outstanding),
                         maybe |-> maybe[r]]}
    /\ maybe' = [maybe EXCEPT ![r] = TRUE]
    /\ uncertain' = [uncertain EXCEPT ![r] = @ \/ \E m \in net : m.r = r]
    /\ UNCHANGED <<id, next, st, rid, sess, applies, counter, first, answers,
                   expiries, giveups>>

Answer(resp, r) == (CHOOSE p \in resp : p[1] = r)[2]
Seqs(resp) == {p[1] : p \in resp}

\* The shard's decision on attempt m with session s: the session after it,
\* the answer ("apply", "repeat", "stale" or "expired") and the value.
Decide(s, m) ==
    LET live(base) ==
            LET ack == Max(base.ack, m.ack)
                resp == {p \in base.resp : p[1] >= ack}
            IN IF m.r < ack THEN <<[base EXCEPT !.ack = ack, !.resp = resp], "stale", 0>>
               ELSE IF m.r \in Seqs(resp)
                    THEN <<[base EXCEPT !.ack = ack, !.resp = resp], "repeat",
                           Answer(resp, m.r)>>
                    ELSE <<[st |-> "live", ack |-> ack,
                            resp |-> resp \cup {<<m.r, counter + 1>>}], "apply", counter + 1>>
    IN CASE s.st = "none" -> live([st |-> "live", ack |-> m.ack, resp |-> {}])
         [] s.st = "live" -> live(s)
         [] s.st = "expired" /\ Mode = "recreate" /\ ~m.maybe ->
                live([st |-> "live", ack |-> m.ack, resp |-> {}])
         [] OTHER -> <<s, "expired", 0>>

\* The shard applies attempt m; its reply reaches the client or is lost.
Deliver(m) ==
    LET d == Decide(sess[m.i], m)
        answer == d[2]
        r == m.r
        applied == answer = "apply"
        newId == IF id = m.i THEN id + 1 ELSE id
        move == /\ answer = "expired"
                /\ Mode \in {"rotate", "moveUncertain"}
                /\ ~uncertain[r] \/ Mode = "moveUncertain"
                /\ newId \in Ids
    IN /\ sess' = [sess EXCEPT ![m.i] = d[1]]
       /\ applies' = IF applied THEN [applies EXCEPT ![r] = @ + 1] ELSE applies
       /\ counter' = IF applied THEN counter + 1 ELSE counter
       /\ first' = IF applied /\ first[r] = 0 THEN [first EXCEPT ![r] = counter + 1] ELSE first
       /\ \E got \in BOOLEAN :
            IF got /\ st[r] = "out" /\ rid[r] = m.i
            THEN /\ st' = [st EXCEPT ![r] =
                        IF answer \in {"apply", "repeat"} THEN "done"
                        ELSE IF move THEN "out" ELSE "gaveup"]
                 /\ answers' = IF answer \in {"apply", "repeat"}
                               THEN [answers EXCEPT ![r] = d[3]] ELSE answers
                 /\ rid' = IF move THEN [rid EXCEPT ![r] = newId] ELSE rid
                 /\ id' = IF answer = "expired" /\ Mode # "recreate" THEN newId ELSE id
                 /\ UNCHANGED uncertain
            ELSE /\ UNCHANGED <<st, id, rid, answers>>
                 /\ uncertain' = IF got THEN uncertain
                                 ELSE [uncertain EXCEPT ![r] = TRUE]
       /\ net' = net \ {m}
       /\ UNCHANGED <<next, maybe, expiries, giveups>>

GiveUp(r) ==
    /\ giveups < MaxGiveUps
    /\ st[r] = "out"
    /\ st' = [st EXCEPT ![r] = "gaveup"]
    /\ giveups' = giveups + 1
    /\ UNCHANGED <<id, next, rid, maybe, uncertain, net, sess, applies, counter, first,
                   answers, expiries>>

Expire(i) ==
    /\ expiries < MaxExpiries
    /\ sess[i].st = "live"
    /\ sess' = [sess EXCEPT ![i] =
            IF Mode = "noTombstone" THEN NoSession
            ELSE [st |-> "expired", ack |-> sess[i].ack, resp |-> {}]]
    /\ expiries' = expiries + 1
    /\ UNCHANGED <<id, next, st, rid, maybe, uncertain, net, applies, counter, first,
                   answers, giveups>>

Next ==
    \/ Start
    \/ \E r \in Requests : Send(r) \/ GiveUp(r)
    \/ \E m \in net : Deliver(m)
    \/ \E i \in Ids : Expire(i)

\* Bounds the applications TLC explores: a request applied twice violates
\* the invariant anyway.
StateConstraint == \A r \in Requests : applies[r] <= 2

Spec == Init /\ [][Next]_vars

\* Each request is applied at most once.
AppliedOnce == \A r \in Requests : applies[r] <= 1

\* A client is told the answer of its request's first application.
AnswersFirst == \A r \in Requests : answers[r] # 0 => answers[r] = first[r]

\* Not vacuous: requests are applied and answered after an expiry, under a
\* new id (check as an invariant: it must be violated).
NoNewSession == ~(expiries > 0 /\ \E r \in Requests : st[r] = "done" /\ rid[r] = 2)
=============================================================================
