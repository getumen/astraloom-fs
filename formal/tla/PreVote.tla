------------------------------ MODULE PreVote ------------------------------
(* PreVote (Raft dissertation 9.6) as RaftCore and MultiRaft do it
   (dfs/raftstore/src/raft.rs, multi.rs): a server whose election timer fires
   asks the others whether they would vote for it in the next term, and takes
   that term only with a majority of them. Raft.tla shows that elections are
   safe whenever they begin, and RaftLiveness.tla that there is a leader in the
   end; this model shows what PreVote is for: that a server which was away does
   not disturb a leader that works.

   Leader leads in term 2. The servers of Loyal, with it a majority, hear from
   it as long as it runs. The others are away: they hear from it or not, at any
   time, restart, and may still be in term 1. All have the same log, so that
   nothing but PreVote and the leader's contact holds anybody back. With MayFail
   the leader can stop for good; then the others can elect another one.

   - Timeout: start_pre_vote. Nothing changes but preVotes, which is not
     persisted.
   - HandlePreVote: handle_pre_vote changes nothing. It refuses if the server
     leads or heard from the leader of its term recently (leader_recent), and
     if it could not vote in that term; the refusal has its term.
   - HandlePreVoteReply: a majority starts the election (start_election); a
     refusal of a higher term makes the server a follower of that term.
   - The rest is Raft's: handle_request_vote with the same contact,
     handle_vote_reply, a heartbeat and its reply (handle_append_entries,
     handle_append_reply), which ends the rule of a leader of a lower term.

   There is no time: contact ends at any moment (Silence), but for the servers
   of Loyal only once the leader has stopped. That is the assumption: heartbeats
   arrive within the shortest election timeout.

   A message stays in `messages` for ever: it can arrive late, again, after
   later ones, or never.

   Variants, each FALSE breaks the code in one place:
   AskFirst   an election begins with a PreVote;
   Contact    who hears from a leader refuses a PreVote. *)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS Servers, Leader, Loyal, Nil, MaxTerm, MayFail, AskFirst, Contact

ASSUME /\ Leader \in Servers /\ Loyal \subseteq Servers \ {Leader}
       /\ 2 * Cardinality(Loyal \cup {Leader}) > Cardinality(Servers)

VARIABLES term, vote, role, votes, preVotes, heard, messages, failed, elected
vars == <<term, vote, role, votes, preVotes, heard, messages, failed, elected>>

Away == Servers \ (Loyal \cup {Leader})
Majority(S) == 2 * Cardinality(S) > Cardinality(Servers)
Runs(i) == ~(failed /\ i = Leader)

Msg(type, i, j, t, ok) == [type |-> type, src |-> i, dst |-> j, term |-> t, ok |-> ok]
ToAll(type, i, t) == {Msg(type, i, j, t, TRUE) : j \in Servers \ {i}}
Send(ms) == messages' = messages \cup ms

Init ==
    /\ term \in {t \in [Servers -> {1, 2}] : \A i \in Servers \ Away : t[i] = 2}
    /\ vote = [i \in Servers |-> IF i \in Away THEN Nil ELSE Leader]
    /\ role = [i \in Servers |-> IF i = Leader THEN "Leader" ELSE "Follower"]
    /\ votes = [i \in Servers |-> {}]
    /\ preVotes = [i \in Servers |-> {}]
    /\ heard = [i \in Servers |-> i \in Loyal]
    /\ messages = {}
    /\ failed = FALSE
    /\ elected = {<<2, Leader>>}

\* i becomes a follower of term t >= term[i]. h: it hears from the leader of t.
Follow(i, t, h) ==
    /\ role' = [role EXCEPT ![i] = "Follower"]
    /\ term' = [term EXCEPT ![i] = t]
    /\ vote' = [vote EXCEPT ![i] = IF t > term[i] THEN Nil ELSE @]
    /\ votes' = [votes EXCEPT ![i] = {}]
    /\ preVotes' = [preVotes EXCEPT ![i] = {}]
    /\ heard' = [heard EXCEPT ![i] = h]

\* start_election
Campaign(i) ==
    /\ role' = [role EXCEPT ![i] = "Candidate"]
    /\ term' = [term EXCEPT ![i] = @ + 1]
    /\ vote' = [vote EXCEPT ![i] = i]
    /\ votes' = [votes EXCEPT ![i] = {i}]
    /\ preVotes' = [preVotes EXCEPT ![i] = {}]
    /\ heard' = [heard EXCEPT ![i] = FALSE]
    /\ Send(ToAll("RequestVote", i, term[i] + 1))

Timeout(i) ==
    /\ role[i] # "Leader" /\ ~heard[i] /\ term[i] < MaxTerm
    /\ IF AskFirst
         THEN /\ preVotes' = [preVotes EXCEPT ![i] = {i}]
              /\ Send(ToAll("PreVote", i, term[i] + 1))
              /\ UNCHANGED <<term, vote, role, votes, heard>>
         ELSE Campaign(i)
    /\ UNCHANGED <<failed, elected>>

\* The last contact is longer ago than the shortest election timeout.
Silence(i) ==
    /\ heard[i] /\ (i \in Loyal => failed)
    /\ heard' = [heard EXCEPT ![i] = FALSE]
    /\ UNCHANGED <<term, vote, role, votes, preVotes, messages, failed, elected>>

Restart(i) ==
    /\ i \in Away
    /\ role' = [role EXCEPT ![i] = "Follower"]
    /\ votes' = [votes EXCEPT ![i] = {}]
    /\ preVotes' = [preVotes EXCEPT ![i] = {}]
    /\ heard' = [heard EXCEPT ![i] = FALSE]
    /\ UNCHANGED <<term, vote, messages, failed, elected>>

Heartbeat(i) ==
    /\ role[i] = "Leader"
    /\ Send(ToAll("Append", i, term[i]))
    /\ UNCHANGED <<term, vote, role, votes, preVotes, heard, failed, elected>>

Fail ==
    /\ MayFail /\ ~failed
    /\ failed' = TRUE
    /\ UNCHANGED <<term, vote, role, votes, preVotes, heard, messages, elected>>

Recent(i) == role[i] = "Leader" \/ heard[i]
MayVote(i, m) ==
    m.term > term[i] \/ (m.term = term[i] /\ vote[i] \in {Nil, m.src})

HandlePreVote(i, m) ==
    LET ok == ~(Contact /\ Recent(i)) /\ MayVote(i, m)
    IN /\ Send({Msg("PreVoteReply", i, m.src, IF ok THEN m.term ELSE term[i], ok)})
       /\ UNCHANGED <<term, vote, role, votes, preVotes, heard, elected>>

HandlePreVoteReply(i, m) ==
    LET ps == preVotes[i] \cup {m.src}
        counts == m.ok /\ preVotes[i] # {} /\ m.term = term[i] + 1
    IN /\ IF counts /\ Majority(ps) THEN Campaign(i)
          ELSE IF counts
          THEN /\ preVotes' = [preVotes EXCEPT ![i] = ps]
               /\ UNCHANGED <<term, vote, role, votes, heard, messages>>
          ELSE IF ~m.ok /\ m.term > term[i]
          THEN Follow(i, m.term, FALSE) /\ UNCHANGED messages
          ELSE UNCHANGED <<term, vote, role, votes, preVotes, heard, messages>>
       /\ UNCHANGED elected

HandleRequestVote(i, m) ==
    LET ignored == Recent(i) /\ m.term > term[i]
        ok == ~ignored /\ MayVote(i, m)
        higher == ~ignored /\ m.term > term[i]
    IN /\ term' = [term EXCEPT ![i] = IF higher THEN m.term ELSE @]
       /\ vote' = [vote EXCEPT ![i] = IF ok THEN m.src ELSE IF higher THEN Nil ELSE @]
       /\ role' = [role EXCEPT ![i] = IF higher THEN "Follower" ELSE @]
       /\ votes' = [votes EXCEPT ![i] = IF higher THEN {} ELSE @]
       /\ preVotes' = [preVotes EXCEPT ![i] = IF higher \/ ok THEN {} ELSE @]
       /\ heard' = [heard EXCEPT ![i] = IF higher THEN FALSE ELSE @]
       /\ Send({Msg("VoteReply", i, m.src, term'[i], ok)})
       /\ UNCHANGED elected

HandleVoteReply(i, m) ==
    LET vs == votes[i] \cup {m.src}
    IN /\ IF role[i] = "Candidate" /\ m.term = term[i] /\ m.ok
          THEN /\ role' = [role EXCEPT ![i] = IF Majority(vs) THEN "Leader" ELSE @]
               /\ votes' = [votes EXCEPT ![i] = IF Majority(vs) THEN {} ELSE vs]
               /\ preVotes' = [preVotes EXCEPT ![i] = IF Majority(vs) THEN {} ELSE @]
               /\ elected' = IF Majority(vs) THEN elected \cup {<<term[i], i>>} ELSE elected
               /\ UNCHANGED <<term, vote, heard>>
          ELSE /\ IF m.term > term[i]
                  THEN Follow(i, m.term, FALSE)
                  ELSE UNCHANGED <<term, vote, role, votes, preVotes, heard>>
               /\ UNCHANGED elected
       /\ UNCHANGED messages

HandleAppend(i, m) ==
    /\ IF m.term >= term[i]
         THEN Follow(i, m.term, TRUE)
         ELSE UNCHANGED <<term, vote, role, votes, preVotes, heard>>
    /\ Send({Msg("AppendReply", i, m.src, term'[i], m.term >= term[i])})
    /\ UNCHANGED elected

HandleAppendReply(i, m) ==
    /\ IF m.term > term[i]
         THEN Follow(i, m.term, FALSE)
         ELSE UNCHANGED <<term, vote, role, votes, preVotes, heard>>
    /\ UNCHANGED <<messages, elected>>

Receive(m) ==
    /\ Runs(m.dst)
    /\ CASE m.type = "PreVote" -> HandlePreVote(m.dst, m)
         [] m.type = "PreVoteReply" -> HandlePreVoteReply(m.dst, m)
         [] m.type = "RequestVote" -> HandleRequestVote(m.dst, m)
         [] m.type = "VoteReply" -> HandleVoteReply(m.dst, m)
         [] m.type = "Append" -> HandleAppend(m.dst, m)
         [] m.type = "AppendReply" -> HandleAppendReply(m.dst, m)
    /\ UNCHANGED failed

Next ==
    \/ \E i \in Servers : Runs(i) /\ (Timeout(i) \/ Silence(i) \/ Restart(i) \/ Heartbeat(i))
    \/ Fail
    \/ \E m \in messages : Receive(m)

Spec == Init /\ [][Next]_vars

----------------------------------------------------------------------------
\* As long as the leader runs, it leads, and nobody goes to a higher term.
LeaderStays == ~failed => role[Leader] = "Leader"
TermStays == ~failed => \A i \in Servers : term[i] <= 2

OneLeader == \A a, b \in elected : a[1] = b[1] => a[2] = b[2]

\* Not so, or PreVote would hold up every election.
NeverElected == elected = {<<2, Leader>>}

Symmetry == Permutations(Loyal) \cup Permutations(Away)
=============================================================================
