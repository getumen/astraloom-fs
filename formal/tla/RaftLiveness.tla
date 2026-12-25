---------------------------- MODULE RaftLiveness ----------------------------
(* Liveness of the Raft in dfs/raftstore/src/raft.rs: with a stable
   majority, a leader is elected and kept, and a client request is
   committed. Raft.tla checks safety and has no time; this model has
   abstract time and checks temporal properties under fairness. It leaves
   out what these properties do not depend on: membership changes, crashes,
   reads, the state machine.

   Time is counted in ticks (MultiRaft's ticks, coarser). Tick
   advances every clock by one; then each node whose tick handler has
   something to do (a leader, or a node whose election timer ran out) runs
   it once (NodeTick). Each node's interval has its own fixed phase, so in
   every tick the handlers run in one order, `phase`, chosen at the start
   (any order with AnyPhase, else by id). The network is synchronous while
   it works: a message reaches its receiver before the receiver's next
   handler runs (latency is far below the spread of the phases), and Tick
   waits until every message in flight has been delivered, so a request and
   its reply take less than a tick. A message on a broken link is lost when
   it is sent.

   Timers, as MultiRaft keeps them:
   - election timer (last_election_time, election_timeout): `elapsed`
     ticks since it restarted, `timeout` drawn from Tmin..Tmax
     (ELECTION_TIMEOUT_MS) when the node campaigns, is asked to by a
     TimeoutNow, or steps down by check-quorum (restart_election_timer). An
     AppendEntries or InstallSnapshot of a term not below the node's, and a
     vote granted, restart it without a new draw. NodeTick of a follower or
     candidate whose timer ran out asks for votes (RaftCore::
     start_pre_vote). The leader's timer runs on, so a leader deposed by a
     higher term campaigns at its next tick, as in the code;
   - leader contact (Replica::leader_recent): `leaseAge`
     ticks since an AppendEntries or InstallSnapshot of the node's term;
     Tmin means none in this term (a term change voids it). A node that is
     the leader, or whose contact is younger than Tmin, ignores a
     RequestVote of a higher term that is not a transfer (Raft
     dissertation 4.2.3; handle_request_vote's leader_recent);
   - check-quorum (Replica::heard, RaftCore::check_quorum): `replyAge[i][j]`
     ticks since leader i last had a reply of its term from j, `ledFor[i]`
     ticks since it was elected. At NodeTick, a leader that has led for
     Tmax (the window, ELECTION_TIMEOUT_MS.end) and heard from no majority
     within it, itself counted, steps down keeping its term, restarts its
     timer and sends nothing; otherwise it sends its heartbeats.

   The randomness of the draws: the first timeouts are any of Tmin..Tmax
   with Starter = 0 (TLC tries each, so nodes may tie), else Fixed(i) but
   Tmin for server Starter; every later draw is Fixed(i). Random draws make a tie, or a faulty
   server winning every race, for ever impossible with probability 1; the
   fixed draws replace that fairness: they never tie all three nodes, and a
   faulty server draws the longest timeout.

   RPCs, as RaftCore handles them:
   - start_pre_vote, handle_pre_vote, handle_pre_vote_reply (MultiRaft): a
     node asks who would vote for it in the next term, and campaigns, with a
     new timer, with a majority; who hears from a leader, or could not vote,
     refuses, with its term, which the node takes if it is higher. Nothing
     else changes by it. The node waits for the next timeout otherwise;
   - start_election (campaign): term + 1, a vote for itself, RequestVote to
     every peer with its last index and term. A node whose term is already
     above every other server's keeps its term (a liveness abstraction: the
     code compares terms only by order, and the receivers of its messages
     see a term above theirs either way; this bounds the term of a node
     that campaigns alone for ever);
   - handle_request_vote: the lease above; a higher term makes the receiver
     a follower of it with no vote; the vote is granted if the term is not
     stale, the receiver has not voted for another, and the candidate's log
     is at least as up to date. handle_vote_reply: a majority makes a
     leader, which appends a NoOp and sets nextIndex to its last index + 1
     and matchIndex to 0 (become_leader; MatchFromSnapshot sets it to
     the leader's snapshot index instead);
   - replication (replication_for; MultiRaft sends in another way, see README): a leader sends a peer
     whose nextIndex is in its snapshot the snapshot, else an
     AppendEntries "append" (prev = nextIndex - 1 and every entry after
     it) if none is in flight to the peer, else, at a tick or a client
     request (send_heartbeats), an empty "heartbeat" with the same prev if
     none is in flight. A reply that leaves the peer behind sends the next
     "append" at once;
   - handle_append_entries: a stale term is refused; any other makes the
     receiver a follower of the term. prev below the receiver's snapshot,
     past its log, or of another term is refused, with the receiver's
     commit index; otherwise the entries are merged (cut at the first
     conflict) and the commit index moves to min(leaderCommit,
     prev + entries);
   - handle_append_reply: success raises nextIndex and matchIndex; a refusal
     raises matchIndex to the refusal's commit index (RefusalHint),
     decrements nextIndex (to the snapshot's index below the first entry
     after it) and keeps it above matchIndex. advance_commit: the largest
     index on a majority, if of the leader's term;
   - handle_install_snapshot(_reply): a newer snapshot replaces the entries
     it covers (keeping those after it if the receiver holds its last
     entry); the leader raises nextIndex and matchIndex past it;
   - handle_timeout_now: a TimeoutNow of the receiver's term from a voter
     (sent by an operator, MaxTimeoutNow in all) makes a voter that is not
     the leader a candidate at once, its RequestVote marked as a transfer,
     which the lease does not stop;
   - compact: a server may compact its log up to its commit index between
     ticks (MaxCompactions in all). TimeoutNow also comes between ticks.

   Faults. Fault happens once, at any time (fairness makes it happen); from
   then on requests sent to a server of Unreachable are lost (escape 47: its
   peers had a wrong address for it), and the replies to requests a server
   of Unheard sends are lost (escape 10: an asymmetric partition). Servers
   do not crash and links do not otherwise fail. Healthy is the rest.

   The client sends its request (one) to the leader, after the fault in a
   config with one, and again to each new leader until it is committed.

   Variants, each FALSE breaks the code in one place:
   Lease        a recent leader contact makes a node ignore RequestVote
                (escape 4's fix);
   CheckQuorum  a leader that hears from no majority steps down (escape
                10's fix);
   RefusalHint  a refusal raises matchIndex, and so nextIndex, to the
                follower's commit index (escape 44's fix).
   PreVote      a node asks for votes before it takes the next term.
   MatchFromSnapshot (TRUE breaks the code, escape 49) a new leader takes
                every peer to hold its snapshot: matchIndex starts at the
                snapshot's index, and a refusal keeps nextIndex above it,
                so a peer behind the snapshot is never sent it. FALSE is
                the code and the dissertation's 0.

   AskAtOnce is not a variant but a bound: a pre-vote request is handled and
   its reply taken in one step, which leaves out an answer that grows old on
   its way. Several nodes may ask in one tick, and the orders of all requests
   and replies multiply the states. The configs with a fault, which are the
   ones about elections, keep the two apart.

   No symmetry reduction or VIEW: TLC's liveness checking is not sound
   with them, and the servers are not symmetric anyway (Fixed, phases,
   faults). *)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Server,         \* 1..N
    Tmin, Tmax,     \* election timeout, in ticks
    Starter,        \* 0: the first timeouts are any; a server: its is Tmin, the others' Fixed;
                    \* else all are Tmax
    AnyPhase,       \* the nodes' tick phases are in any order (else by id)
    MaxTimeoutNow,  \* TimeoutNow RPCs an operator sends
    MaxCompactions, \* log compactions in all
    Unreachable,    \* after the fault: requests to these are lost
    Unheard,        \* after the fault: replies to their requests are lost
    Lease, CheckQuorum, RefusalHint, MatchFromSnapshot, PreVote,
    AskAtOnce,      \* a pre-vote request and its reply are one step
    MaxTermBound    \* only for the diagnostic invariant TermsBounded

ASSUME Server = 1..Cardinality(Server) /\ 1 <= Tmin /\ Tmin < Tmax

Nil == 0
Healthy == Server \ (Unreachable \cup Unheard)
HasFault == Unreachable \cup Unheard # {}

VARIABLES
    role, term, votedFor, votes, preVotes, \* RaftCore
    log, snapIdx, snapTerm, snapReq, commit,
    nextIndex, matchIndex,
    elapsed, timeout, leaseAge,           \* the driver's timers
    replyAge, ledFor, due, phase,
    msgs,                                 \* in flight
    faulty, timeoutNows, compactions

vars == <<role, term, votedFor, votes, preVotes, log, snapIdx, snapTerm, snapReq, commit,
          nextIndex, matchIndex, elapsed, timeout, leaseAge, replyAge, ledFor,
          due, phase, msgs, faulty, timeoutNows, compactions>>

----------------------------------------------------------------------------
Min(a, b) == IF a < b THEN a ELSE b
Max(a, b) == IF a > b THEN a ELSE b
Majority(S) == 2 * Cardinality(S) > Cardinality(Server)

\* An entry: its term and whether it is the client's request (else a NoOp).
Entry(t, r) == [term |-> t, req |-> r]

LastIdx(i) == snapIdx[i] + Len(log[i])
\* The term of the entry at index k, snapIdx[i] <= k <= LastIdx(i).
TermAt(i, k) == IF k = snapIdx[i] THEN snapTerm[i] ELSE log[i][k - snapIdx[i]].term
LastTerm(i) == TermAt(i, LastIdx(i))
HasReq(lg) == \E k \in 1..Len(lg) : lg[k].req

\* i holds the request and has committed it.
Committed(i) ==
    \/ snapReq[i]
    \/ \E k \in 1..Len(log[i]) : log[i][k].req /\ snapIdx[i] + k <= commit[i]

MaxOther(i) == LET ts == {term[j] : j \in Server \ {i}}
               IN CHOOSE t \in ts : \A u \in ts : u <= t

\* The timeout a node draws after its first: below Tmax for a healthy
\* server, Tmax for a faulty one. With random draws a faulty server loses
\* the race to a healthy one at some point (with probability 1); the model
\* takes that outcome at once.
Fixed(i) == IF i \in Unreachable \cup Unheard THEN Tmax
            ELSE Tmin + ((i - 1) % (Tmax - Tmin))

\* Links after the fault.
CanSend(j) == ~(faulty /\ j \in Unreachable)
CanReply(i) == ~(faulty /\ i \in Unheard)
SendAll(ms) == {m \in ms : CanSend(m.dst)}
\* Deliver request `req` and send its reply (if any) back to req.src.
Answer(req, rs) == (msgs \ {req}) \cup (IF CanReply(req.src) THEN rs ELSE {})

\* Leader state of a node that is not the leader (unused until it leads).
NoNext == [j \in Server |-> 0]
NoReplies == [j \in Server |-> Tmax]

----------------------------------------------------------------------------
(* Replication messages *)

\* A request of `kind` from i to j, or its reply, is in flight in ms.
InFlight(ms, i, j, kind) ==
    \E m \in ms : m.kind = kind /\ ((m.src = i /\ m.dst = j) \/ (m.src = j /\ m.dst = i))

\* replication_for: what leader i sends j now, as a request of `kind`.
AppendMsg(i, j, kind, lg, si, nx, ci) ==
    LET prev == nx - 1
        ents == IF kind = "append" THEN SubSeq(lg, prev - si + 1, Len(lg)) ELSE <<>>
        pt == IF prev = si THEN snapTerm[i] ELSE lg[prev - si].term
    IN [type |-> "AE", kind |-> kind, src |-> i, dst |-> j, term |-> term[i],
        prev |-> prev, prevTerm |-> pt, entries |-> ents, commit |-> ci]
SnapMsg(i, j) ==
    [type |-> "IS", kind |-> "snapshot", src |-> i, dst |-> j, term |-> term[i],
     idx |-> snapIdx[i], sterm |-> snapTerm[i], sreq |-> snapReq[i]]

\* Sending to j (tick) with the leader's log lg, nextIndex nx for j and
\* commit index ci, ms in flight. A request to an unreachable server is lost.
ToPeer(ms, i, j, tick, lg, nx, ci) ==
    IF ~CanSend(j) THEN {}
    ELSE IF nx <= snapIdx[i]
    THEN IF InFlight(ms, i, j, "snapshot") THEN {} ELSE {SnapMsg(i, j)}
    ELSE IF ~InFlight(ms, i, j, "append") THEN {AppendMsg(i, j, "append", lg, snapIdx[i], nx, ci)}
    ELSE IF tick /\ ~InFlight(ms, i, j, "heartbeat")
         THEN {AppendMsg(i, j, "heartbeat", lg, snapIdx[i], nx, ci)}
    ELSE {}

\* send_heartbeats.
Heartbeats(i, lg) ==
    UNION {ToPeer(msgs, i, j, TRUE, lg, nextIndex[i][j], commit[i]) : j \in Server \ {i}}

\* advance_commit with matchIndex mi.
NewCommit(i, mi) ==
    LET ok(n) == /\ n > commit[i] /\ n > snapIdx[i] /\ n <= LastIdx(i)
                 /\ Majority({i} \cup {j \in Server \ {i} : mi[j] >= n})
                 /\ TermAt(i, n) = term[i]
        cs == {n \in 1..LastIdx(i) : ok(n)}
    IN IF cs = {} THEN commit[i] ELSE CHOOSE n \in cs : \A o \in cs : o <= n

----------------------------------------------------------------------------
Init ==
    /\ role = [i \in Server |-> "Follower"]
    /\ term = [i \in Server |-> 0]
    /\ votedFor = [i \in Server |-> Nil]
    /\ votes = [i \in Server |-> {}]
    /\ preVotes = [i \in Server |-> {}]
    /\ log = [i \in Server |-> <<>>]
    /\ snapIdx = [i \in Server |-> 0]
    /\ snapTerm = [i \in Server |-> 0]
    /\ snapReq = [i \in Server |-> FALSE]
    /\ commit = [i \in Server |-> 0]
    /\ nextIndex = [i \in Server |-> NoNext]
    /\ matchIndex = [i \in Server |-> NoNext]
    /\ elapsed = [i \in Server |-> 0]
    /\ timeout \in IF Starter = 0 THEN [Server -> Tmin..Tmax]
                   ELSE {[i \in Server |-> IF Starter \notin Server THEN Tmax
                                          ELSE IF i = Starter THEN Tmin ELSE Fixed(i)]}
    /\ leaseAge = [i \in Server |-> Tmin]
    /\ replyAge = [i \in Server |-> NoReplies]
    /\ ledFor = [i \in Server |-> 0]
    /\ due = [i \in Server |-> FALSE]
    /\ phase \in IF AnyPhase
                 THEN {f \in [Server -> Server] : \A i, j \in Server : f[i] = f[j] => i = j}
                 ELSE {[i \in Server |-> i]}
    /\ msgs = {}
    /\ faulty = FALSE
    /\ timeoutNows = 0
    /\ compactions = 0

\* Between ticks: every message delivered and every tick handler run.
Quiet == msgs = {} /\ \A i \in Server : ~due[i]

Tick ==
    /\ Quiet
    /\ elapsed' = [i \in Server |-> Min(elapsed[i] + 1, Tmax)]
    /\ leaseAge' = [i \in Server |-> Min(leaseAge[i] + 1, Tmin)]
    /\ replyAge' = [i \in Server |->
                     IF role[i] = "Leader"
                     THEN [j \in Server |-> Min(replyAge[i][j] + 1, Tmax)]
                     ELSE replyAge[i]]
    /\ ledFor' = [i \in Server |-> IF role[i] = "Leader" THEN Min(ledFor[i] + 1, Tmax) ELSE 0]
    \* Only a node whose tick handler does something runs it: a leader, or a
    \* node whose election timer ran out.
    /\ due' = [i \in Server |-> role[i] = "Leader" \/ elapsed'[i] >= timeout[i]]
    /\ UNCHANGED <<role, term, votedFor, votes, preVotes, log, snapIdx, snapTerm, snapReq,
                   commit, nextIndex, matchIndex, timeout, msgs, faulty,
                   timeoutNows, compactions, phase>>

\* A new timer for i (restart_election_timer).
Redraw(i) ==
    /\ elapsed' = [elapsed EXCEPT ![i] = 0]
    /\ timeout' = [timeout EXCEPT ![i] = Fixed(i)]

\* campaign: i becomes a candidate of the next term. ms: what stays in flight.
CampaignWith(i, transfer, ms) ==
    LET t == Min(term[i] + 1, MaxOther(i) + 1)
    IN /\ role' = [role EXCEPT ![i] = "Candidate"]
       /\ term' = [term EXCEPT ![i] = t]
       /\ votedFor' = [votedFor EXCEPT ![i] = i]
       /\ votes' = [votes EXCEPT ![i] = {i}]
       /\ preVotes' = [preVotes EXCEPT ![i] = {}]
       /\ leaseAge' = [leaseAge EXCEPT ![i] = Tmin]
       /\ Redraw(i)
       /\ msgs' = ms \cup SendAll({[type |-> "RV", kind |-> "vote", src |-> i, dst |-> j,
                                      term |-> t, lastIdx |-> LastIdx(i),
                                      lastTerm |-> LastTerm(i), transfer |-> transfer]
                                     : j \in Server \ {i}})

Campaign(i, transfer) == CampaignWith(i, transfer, msgs)

\* start_pre_vote: i asks whether it would get the votes for the next term.
AskVotes(i) ==
    /\ preVotes' = [preVotes EXCEPT ![i] = {i}]
    /\ Redraw(i)
    /\ msgs' = msgs \cup SendAll({[type |-> "PV", kind |-> "prevote", src |-> i, dst |-> j,
                                   term |-> term[i] + 1, lastIdx |-> LastIdx(i),
                                   lastTerm |-> LastTerm(i)] : j \in Server \ {i}})
    /\ UNCHANGED <<role, term, votedFor, votes, leaseAge>>

\* A leader that steps down (or a node that learns a higher term) drops its
\* leader state.
LeaderState(i, isLeader) ==
    /\ nextIndex' = [nextIndex EXCEPT ![i] = IF isLeader THEN @ ELSE NoNext]
    /\ matchIndex' = [matchIndex EXCEPT ![i] = IF isLeader THEN @ ELSE NoNext]
    /\ replyAge' = [replyAge EXCEPT ![i] = IF isLeader THEN @ ELSE NoReplies]
    /\ ledFor' = [ledFor EXCEPT ![i] = IF isLeader THEN @ ELSE 0]

\* i learns a higher term t from a reply: a follower of t with no vote.
HigherTerm(i, t) ==
    /\ role' = [role EXCEPT ![i] = "Follower"]
    /\ term' = [term EXCEPT ![i] = t]
    /\ votedFor' = [votedFor EXCEPT ![i] = Nil]
    /\ votes' = [votes EXCEPT ![i] = {}]
    /\ preVotes' = [preVotes EXCEPT ![i] = {}]
    /\ leaseAge' = [leaseAge EXCEPT ![i] = Tmin]
    /\ LeaderState(i, FALSE)

NodeTick(i) ==
    /\ due[i]
    \* Each node's tick interval has its own fixed phase: in every tick the
    \* handlers run in the order `phase`. A message reaches its receiver
    \* before the receiver's next handler runs (latency is far below the
    \* spread of the phases).
    /\ \A j \in Server : due[j] => phase[j] >= phase[i]
    /\ ~\E m \in msgs : m.dst = i
    /\ due' = [due EXCEPT ![i] = FALSE]
    /\ IF role[i] = "Leader"
       THEN IF CheckQuorum /\ ledFor[i] >= Tmax
               /\ ~Majority({i} \cup {j \in Server : replyAge[i][j] < Tmax})
            THEN \* check_quorum: steps down in its term, a full timeout before campaigning.
                 /\ role' = [role EXCEPT ![i] = "Follower"]
                 /\ LeaderState(i, FALSE)
                 /\ Redraw(i)
                 /\ UNCHANGED <<term, votedFor, votes, preVotes, log, snapIdx, snapTerm, snapReq,
                                commit, leaseAge, msgs>>
            ELSE /\ msgs' = msgs \cup Heartbeats(i, log[i])
                 /\ UNCHANGED <<role, term, votedFor, votes, preVotes, log, snapIdx, snapTerm,
                                snapReq, commit, nextIndex, matchIndex, elapsed, timeout,
                                leaseAge, replyAge, ledFor>>
       ELSE IF elapsed[i] >= timeout[i]
            THEN /\ IF PreVote THEN AskVotes(i) ELSE Campaign(i, FALSE)
                 /\ UNCHANGED <<log, snapIdx, snapTerm, snapReq, commit, nextIndex,
                                matchIndex, replyAge, ledFor>>
            ELSE UNCHANGED <<role, term, votedFor, votes, preVotes, log, snapIdx, snapTerm, snapReq,
                             commit, nextIndex, matchIndex, elapsed, timeout, leaseAge,
                             replyAge, ledFor, msgs>>
    /\ UNCHANGED <<faulty, timeoutNows, compactions, phase>>

\* An operator's TimeoutNow to a voter that is not the leader, of its term.
TimeoutNow(i) ==
    /\ Quiet
    /\ timeoutNows < MaxTimeoutNow
    \* to a follower that holds the leader's log (an operator's transfer).
    /\ role[i] = "Follower"
    /\ \E l \in Server : /\ role[l] = "Leader" /\ term[l] = term[i]
                        /\ LastIdx(i) = LastIdx(l) /\ LastTerm(i) = LastTerm(l)
    /\ timeoutNows' = timeoutNows + 1
    /\ Campaign(i, TRUE)
    /\ UNCHANGED <<compactions, log, snapIdx, snapTerm, snapReq, commit, nextIndex, matchIndex,
                   replyAge, ledFor, due, phase, faulty>>

\* leader_recent
Recent(j) == Lease /\ (role[j] = "Leader" \/ leaseAge[j] < Tmin)
UpToDate(j, m) == \/ m.lastTerm > LastTerm(j)
                  \/ m.lastTerm = LastTerm(j) /\ m.lastIdx >= LastIdx(j)

\* A majority starts the election; a refusal of a higher term is learnt.
\* rest: what stays in flight.
HandlePreVoteReply(m, rest) ==
    LET i == m.dst
        ps == preVotes[i] \cup {m.src}
        counts == m.granted /\ preVotes[i] # {} /\ m.term = term[i] + 1
    IN /\ IF counts /\ Majority(ps)
          THEN CampaignWith(i, FALSE, rest) /\ UNCHANGED <<nextIndex, matchIndex, replyAge, ledFor>>
          ELSE /\ msgs' = rest
               /\ UNCHANGED <<elapsed, timeout>>
               /\ IF ~m.granted /\ m.term > term[i]
                  THEN HigherTerm(i, m.term)
                  ELSE /\ preVotes' = [preVotes EXCEPT ![i] = IF counts THEN ps ELSE @]
                       /\ UNCHANGED <<role, term, votedFor, votes, leaseAge, nextIndex,
                                      matchIndex, replyAge, ledFor>>
       /\ UNCHANGED <<log, snapIdx, snapTerm, snapReq, commit>>

HandlePreVote(m) ==
    LET j == m.dst
        free == m.term > term[j] \/ (m.term = term[j] /\ votedFor[j] \in {Nil, m.src})
        grant == ~Recent(j) /\ free /\ UpToDate(j, m)
        reply == [type |-> "PVR", kind |-> "prevote", src |-> j, dst |-> m.src,
                  term |-> IF grant THEN m.term ELSE term[j], granted |-> grant]
    IN IF AskAtOnce /\ CanReply(m.src)
       THEN HandlePreVoteReply(reply, msgs \ {m})
       ELSE /\ msgs' = Answer(m, {reply})
            /\ UNCHANGED <<role, term, votedFor, votes, preVotes, log, snapIdx, snapTerm, snapReq,
                           commit, nextIndex, matchIndex, elapsed, timeout, leaseAge, replyAge,
                           ledFor>>

HandleRequestVote(m) ==
    LET j == m.dst
        recent == Recent(j)
        higher == m.term > term[j]
        t == Max(term[j], m.term)
        vf == IF higher THEN Nil ELSE votedFor[j]
        grant == m.term >= term[j] /\ vf \in {Nil, m.src} /\ UpToDate(j, m)
    IN /\ IF recent /\ ~m.transfer /\ higher
          THEN \* Ignored: the reply, of a lower term, changes nothing at the candidate.
               /\ msgs' = msgs \ {m}
               /\ UNCHANGED <<role, term, votedFor, votes, preVotes, nextIndex, matchIndex, elapsed,
                              leaseAge, replyAge, ledFor>>
          ELSE /\ role' = [role EXCEPT ![j] = IF higher THEN "Follower" ELSE @]
               /\ term' = [term EXCEPT ![j] = t]
               /\ votedFor' = [votedFor EXCEPT ![j] = IF grant THEN m.src ELSE vf]
               /\ votes' = [votes EXCEPT ![j] = IF higher THEN {} ELSE @]
               /\ preVotes' = [preVotes EXCEPT ![j] = IF higher \/ grant THEN {} ELSE @]
               /\ leaseAge' = [leaseAge EXCEPT ![j] = IF higher THEN Tmin ELSE @]
               /\ LeaderState(j, role[j] = "Leader" /\ ~higher)
               /\ elapsed' = [elapsed EXCEPT ![j] = IF grant THEN 0 ELSE @]
               /\ msgs' = Answer(m, {[type |-> "RVR", kind |-> "vote", src |-> j, dst |-> m.src,
                                       term |-> t, granted |-> grant]})
       /\ UNCHANGED <<log, snapIdx, snapTerm, snapReq, commit, timeout>>

HandleVoteReply(m) ==
    LET i == m.dst
        vs == votes[i] \cup {m.src}
    IN /\ msgs' = msgs \ {m}
       /\ IF role[i] = "Candidate" /\ m.term = term[i] /\ m.granted
          THEN IF Majority(vs)
               THEN \* become_leader
                    /\ role' = [role EXCEPT ![i] = "Leader"]
                    /\ votes' = [votes EXCEPT ![i] = {}]
                    /\ preVotes' = [preVotes EXCEPT ![i] = {}]
                    /\ log' = [log EXCEPT ![i] = Append(@, Entry(term[i], FALSE))]
                    /\ nextIndex' = [nextIndex EXCEPT ![i] =
                                       [j \in Server |-> IF j = i THEN 0 ELSE LastIdx(i) + 2]]
                    /\ matchIndex' = [matchIndex EXCEPT ![i] =
                                       [j \in Server |->
                                          IF j # i /\ MatchFromSnapshot THEN snapIdx[i] ELSE 0]]
                    /\ replyAge' = [replyAge EXCEPT ![i] = NoReplies]
                    /\ ledFor' = [ledFor EXCEPT ![i] = 0]
                    /\ UNCHANGED <<term, votedFor, leaseAge>>
               ELSE /\ votes' = [votes EXCEPT ![i] = vs]
                    /\ UNCHANGED <<preVotes, role, term, votedFor, log, nextIndex, matchIndex,
                                   leaseAge, replyAge, ledFor>>
          ELSE IF m.term > term[i]
          THEN HigherTerm(i, m.term) /\ UNCHANGED log
          ELSE UNCHANGED <<role, term, votedFor, votes, preVotes, log, nextIndex, matchIndex,
                           leaseAge, replyAge, ledFor>>
    /\ UNCHANGED <<snapIdx, snapTerm, snapReq, commit, elapsed, timeout>>

\* Merge entries ents starting at position q of lg (handle_append_entries).
RECURSIVE Merge(_, _, _)
Merge(lg, q, ents) ==
    IF ents = <<>> THEN lg
    ELSE IF q > Len(lg) THEN lg \o ents
    ELSE IF lg[q].term = Head(ents).term THEN Merge(lg, q + 1, Tail(ents))
    ELSE SubSeq(lg, 1, q - 1) \o ents

HandleAppendEntries(m) ==
    LET j == m.dst
    IN /\ IF m.term < term[j]
          THEN /\ msgs' = Answer(m, {[type |-> "AER", kind |-> m.kind, src |-> j, dst |-> m.src,
                                       term |-> term[j], success |-> FALSE, match |-> 0]})
               /\ UNCHANGED <<role, term, votedFor, votes, preVotes, log, commit, nextIndex, matchIndex,
                              elapsed, leaseAge, replyAge, ledFor>>
          ELSE LET ok == /\ m.prev >= snapIdx[j] /\ m.prev <= LastIdx(j)
                         /\ TermAt(j, m.prev) = m.prevTerm
                   match == m.prev + Len(m.entries)
               IN /\ role' = [role EXCEPT ![j] = "Follower"]
                  /\ term' = [term EXCEPT ![j] = m.term]
                  /\ votedFor' = [votedFor EXCEPT ![j] = IF m.term > term[j] THEN Nil ELSE @]
                  /\ votes' = [votes EXCEPT ![j] = {}]
                  /\ preVotes' = [preVotes EXCEPT ![j] = {}]
                  /\ LeaderState(j, FALSE)
                  /\ elapsed' = [elapsed EXCEPT ![j] = 0]
                  /\ leaseAge' = [leaseAge EXCEPT ![j] = 0]
                  /\ log' = [log EXCEPT ![j] =
                               IF ok THEN Merge(@, m.prev - snapIdx[j] + 1, m.entries) ELSE @]
                  /\ commit' = [commit EXCEPT ![j] =
                                  IF ok THEN Max(@, Min(m.commit, match)) ELSE @]
                  /\ msgs' = Answer(m, {[type |-> "AER", kind |-> m.kind, src |-> j,
                                          dst |-> m.src, term |-> m.term, success |-> ok,
                                          match |-> IF ok THEN match ELSE commit[j]]})
       /\ UNCHANGED <<snapIdx, snapTerm, snapReq, timeout>>

HandleAppendReply(m) ==
    LET i == m.dst
        j == m.src
        mi == IF m.success \/ RefusalHint
              THEN Max(matchIndex[i][j], m.match) ELSE matchIndex[i][j]
        nx == IF m.success THEN Max(nextIndex[i][j], m.match + 1)
              ELSE LET n1 == IF nextIndex[i][j] > snapIdx[i] + 1 THEN nextIndex[i][j] - 1
                             ELSE IF snapIdx[i] > 0 THEN snapIdx[i]
                             ELSE nextIndex[i][j]
                   IN Max(n1, mi + 1)
        ci == NewCommit(i, [matchIndex[i] EXCEPT ![j] = mi])
        rest == msgs \ {m}
        \* The reply leaves the peer behind: send it the rest at once.
        more == IF nx <= LastIdx(i) THEN ToPeer(rest, i, j, FALSE, log[i], nx, ci) ELSE {}
    IN /\ IF role[i] = "Leader" /\ m.term = term[i]
          THEN /\ matchIndex' = [matchIndex EXCEPT ![i][j] = mi]
               /\ nextIndex' = [nextIndex EXCEPT ![i][j] = nx]
               /\ replyAge' = [replyAge EXCEPT ![i][j] = 0]
               /\ commit' = [commit EXCEPT ![i] = ci]
               /\ msgs' = rest \cup more
               /\ UNCHANGED <<role, term, votedFor, votes, preVotes, leaseAge, ledFor>>
          ELSE /\ msgs' = rest
               /\ UNCHANGED commit
               /\ IF m.term > term[i]
                  THEN HigherTerm(i, m.term)
                  ELSE UNCHANGED <<role, term, votedFor, votes, preVotes, leaseAge, nextIndex,
                                   matchIndex, replyAge, ledFor>>
       /\ UNCHANGED <<log, snapIdx, snapTerm, snapReq, elapsed, timeout>>

HandleInstallSnapshot(m) ==
    LET j == m.dst
    IN /\ IF m.term < term[j]
          THEN /\ msgs' = Answer(m, {[type |-> "ISR", kind |-> m.kind, src |-> j, dst |-> m.src,
                                       term |-> term[j], idx |-> snapIdx[j]]})
               /\ UNCHANGED <<role, term, votedFor, votes, preVotes, log, snapIdx, snapTerm, snapReq,
                              commit, nextIndex, matchIndex, elapsed, leaseAge, replyAge, ledFor>>
          ELSE LET newer == m.idx > snapIdx[j]
                   holds == m.idx <= LastIdx(j) /\ TermAt(j, m.idx) = m.sterm
               IN /\ role' = [role EXCEPT ![j] = "Follower"]
                  /\ term' = [term EXCEPT ![j] = m.term]
                  /\ votedFor' = [votedFor EXCEPT ![j] = IF m.term > term[j] THEN Nil ELSE @]
                  /\ votes' = [votes EXCEPT ![j] = {}]
                  /\ preVotes' = [preVotes EXCEPT ![j] = {}]
                  /\ LeaderState(j, FALSE)
                  /\ elapsed' = [elapsed EXCEPT ![j] = 0]
                  /\ leaseAge' = [leaseAge EXCEPT ![j] = 0]
                  /\ log' = [log EXCEPT ![j] =
                               IF ~newer THEN @
                               ELSE IF holds THEN SubSeq(@, m.idx - snapIdx[j] + 1, Len(@))
                               ELSE <<>>]
                  /\ snapIdx' = [snapIdx EXCEPT ![j] = IF newer THEN m.idx ELSE @]
                  /\ snapTerm' = [snapTerm EXCEPT ![j] = IF newer THEN m.sterm ELSE @]
                  /\ snapReq' = [snapReq EXCEPT ![j] = IF newer THEN m.sreq ELSE @]
                  /\ commit' = [commit EXCEPT ![j] = IF newer THEN Max(@, m.idx) ELSE @]
                  /\ msgs' = Answer(m, {[type |-> "ISR", kind |-> m.kind, src |-> j,
                                          dst |-> m.src, term |-> m.term,
                                          idx |-> IF newer THEN m.idx ELSE snapIdx[j]]})
       /\ UNCHANGED <<timeout>>

HandleSnapshotReply(m) ==
    LET i == m.dst
        j == m.src
    IN /\ msgs' = msgs \ {m}
       /\ IF role[i] = "Leader" /\ m.term = term[i]
          THEN /\ nextIndex' = [nextIndex EXCEPT ![i][j] = Max(@, m.idx + 1)]
               /\ matchIndex' = [matchIndex EXCEPT ![i][j] = Max(@, m.idx)]
               /\ replyAge' = [replyAge EXCEPT ![i][j] = 0]
               /\ UNCHANGED <<role, term, votedFor, votes, preVotes, leaseAge, ledFor>>
          ELSE IF m.term > term[i]
               THEN HigherTerm(i, m.term)
               ELSE UNCHANGED <<role, term, votedFor, votes, preVotes, leaseAge, nextIndex,
                                matchIndex, replyAge, ledFor>>
    /\ UNCHANGED <<log, snapIdx, snapTerm, snapReq, commit, elapsed, timeout>>

Receive(m) ==
    /\ CASE m.type = "PV" -> HandlePreVote(m)
         [] m.type = "PVR" -> HandlePreVoteReply(m, msgs \ {m})
         [] m.type = "RV" -> HandleRequestVote(m)
         [] m.type = "RVR" -> HandleVoteReply(m)
         [] m.type = "AE" -> HandleAppendEntries(m)
         [] m.type = "AER" -> HandleAppendReply(m)
         [] m.type = "IS" -> HandleInstallSnapshot(m)
         [] m.type = "ISR" -> HandleSnapshotReply(m)
    /\ UNCHANGED <<due, phase, faulty, timeoutNows, compactions>>

\* The client's request reaches leader i, which appends it and sends
\* heartbeats (handle_client_requests).
ClientRequest(i) ==
    /\ role[i] = "Leader"
    /\ faulty \/ ~HasFault
    /\ ~snapReq[i] /\ ~HasReq(log[i])
    /\ ~\E j \in Server : Committed(j)
    /\ LET lg == Append(log[i], Entry(term[i], TRUE))
       IN /\ log' = [log EXCEPT ![i] = lg]
          /\ msgs' = msgs \cup Heartbeats(i, lg)
    /\ UNCHANGED <<role, term, votedFor, votes, preVotes, snapIdx, snapTerm, snapReq, commit,
                   nextIndex, matchIndex, elapsed, timeout, leaseAge, replyAge, ledFor,
                   due, phase, faulty, timeoutNows, compactions>>

Compact(i) ==
    /\ compactions < MaxCompactions
    /\ compactions' = compactions + 1
    /\ Quiet
    /\ commit[i] > snapIdx[i]
    /\ LET k == commit[i] - snapIdx[i]
       IN /\ snapTerm' = [snapTerm EXCEPT ![i] = log[i][k].term]
          /\ snapReq' = [snapReq EXCEPT ![i] = @ \/ HasReq(SubSeq(log[i], 1, k))]
          /\ log' = [log EXCEPT ![i] = SubSeq(@, k + 1, Len(@))]
          /\ snapIdx' = [snapIdx EXCEPT ![i] = commit[i]]
    /\ UNCHANGED <<role, term, votedFor, votes, preVotes, commit, nextIndex, matchIndex, elapsed,
                   timeout, leaseAge, replyAge, ledFor, due, phase, msgs, faulty,
                   timeoutNows>>

Fault ==
    /\ HasFault
    /\ ~faulty
    /\ faulty' = TRUE
    \* What is in flight to a server now unreachable is lost.
    /\ msgs' = {m \in msgs : m.dst \notin Unreachable}
    /\ UNCHANGED <<role, term, votedFor, votes, preVotes, log, snapIdx, snapTerm, snapReq, commit,
                   nextIndex, matchIndex, elapsed, timeout, leaseAge, replyAge, ledFor,
                   due, phase, timeoutNows, compactions>>

Next ==
    \/ Tick
    \/ \E i \in Server : NodeTick(i) \/ TimeoutNow(i) \/ ClientRequest(i) \/ Compact(i)
    \/ \E m \in msgs : Receive(m)
    \/ Fault

\* Fairness: time passes, every node runs its tick handler, every link
\* delivers what is sent on it, the client sends its request to a leader,
\* and the fault (if any) happens. TimeoutNow and Compact may never happen.
Fairness ==
    /\ WF_vars(Tick)
    /\ \A i \in Server : WF_vars(NodeTick(i))
    /\ \A i, j \in Server : WF_vars(\E m \in msgs : m.src = i /\ m.dst = j /\ Receive(m))
    /\ WF_vars(\E i \in Server : ClientRequest(i))
    /\ WF_vars(Fault)

Spec == Init /\ [][Next]_vars /\ Fairness

----------------------------------------------------------------------------
(* Properties *)

\* Sanity: one leader per term at a time.
OneLeaderPerTerm ==
    \A i, j \in Server : role[i] = "Leader" /\ role[j] = "Leader" /\ term[i] = term[j] => i = j

\* Diagnostic: the terms stay within MaxTermBound (the model's state space is
\* finite only if they do).
TermsBounded == \A i \in Server : term[i] <= MaxTermBound

\* A leader is eventually elected.
LeaderElected == <>(\E i \in Server : role[i] = "Leader")

\* Eventually a server leads for good, with every healthy server in its
\* term. (With Unreachable, server 1 may be that leader: it reaches the
\* others and hears their replies.)
StableLeader ==
    <>[](\E i \in Server : role[i] = "Leader" /\ \A j \in Healthy : term[j] = term[i])

\* The client's request is eventually committed, by a healthy server.
RequestCommitted == <>(\E i \in Healthy : Committed(i))

\* Every server eventually holds the request committed: every follower
\* catches up.
AllCatchUp == <>(\A i \in Server : Committed(i))
=============================================================================
