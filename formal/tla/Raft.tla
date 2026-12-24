------------------------------- MODULE Raft -------------------------------
(* Leader election, log replication, commitment, linearizable reads,
   membership changes and snapshots of the Raft in
   dfs/raftstore/src/raft.rs, as RaftCore does them:

   - start_pre_vote, handle_pre_vote: a member whose timer fires first asks
     whether a majority would vote for it. The question and its answer
     change nothing that this model has, and only hold elections back: here
     an election begins at any time, also without them, so what holds here
     holds with them. What they are for is in PreVote.tla;
   - handle_pre_vote_reply: a refusal has the term of who refuses, and if
     that is higher it makes the receiver a follower of the term, with no
     vote (LearnTerm);
   - start_election: a member that may begin an election increments its term, votes
     for itself (both persisted) and sends RequestVote to its peers; the
     only member of its configuration becomes leader at once;
   - handle_request_vote: a higher term makes the receiver a follower of
     that term with no vote; the vote is granted if the term is not stale,
     the receiver has not voted for another candidate in the term and the
     candidate's log is at least as up to date (persisted before replying).
     A server that heard from a leader within the minimum election timeout,
     or is the leader, ignores a RequestVote of a higher term that is not a
     leadership transfer (Raft dissertation 4.2.3): the model has no time,
     and that is a lost message here;
   - handle_vote_reply: a candidate counts granted votes of its term and
     becomes leader with a majority of its configuration (of both halves of
     a joint one); become_leader appends a NoOp of its term; a reply of a
     higher term makes the receiver a follower;
   - check_quorum: a leader that has not heard a reply of its term from a
     majority of its configuration within an election timeout steps down,
     keeping its term (any time, here: the model has no time);
   - append_commands: a leader appends a client command;
   - a leader that appends an entry (a NoOp, a client command or a
     configuration entry) then runs advance_commit, so the only voter of its
     configuration commits the entry at once, non-voting peers or not;
   - replication_for: the leader sends a peer prev = nextIndex - 1 and the
     entries after it, with its commit index; a peer whose nextIndex is in
     the snapshot gets the snapshot (snapshot_args). With PartialAppends the
     model sends any prefix of those entries, none included: RaftNode sends
     all of them, or none as a heartbeat while an AppendEntries is in
     flight, and a request sent earlier carries a prefix of what the leader
     holds now;
   - handle_append_entries: a request of a stale term is refused; any other
     makes the receiver a follower of the term. If the entry at prev has
     prev's term, the entries are compared in order; at the first that is
     missing or has another term the log is cut there and the rest is
     appended (matching entries and a longer log are kept); a refusal
     carries the follower's commit index. The commit index
     moves up to min(leaderCommit, prev + number of entries): only the entries
     the request covers are known to match the leader's (CommitToPrefix);
   - handle_append_reply and advance_commit: a reply of the leader's term
     raises nextIndex to match + 1 and matchIndex to match (success; a
     reply that crossed a later one does not lower them), or
     decrements nextIndex, to the snapshot's last index below the first
     entry after it, but never below the follower's commit index + 1, which
     a refusal carries and which raises matchIndex (failure); a reply of a
     higher term makes the leader a
     follower. The leader then takes the largest index stored on a majority
     of its configuration (its own last index counted) and commits it if it
     is newer than its commit index and of the current term;
   - handle_timeout_now: a TimeoutNow RPC of the receiver's term, from
     another voter of its configuration (the leader), makes a voter that is
     not the leader a candidate of the next term at once, sending
     RequestVote marked as a transfer; any other TimeoutNow is refused;
   - restart: a crashed node comes back as a follower with its persisted
     term, vote, log and snapshot (RaftNode::load_state), its configuration
     that of its log (RaftCore::new), its peers the other members;
     commit index, votes and leader state start over.

   A server applies the entries it commits in the same step
   (RaftNode::apply_logs), so its commit index is also its applied index.

   Membership (joint consensus, one server at a time). A server's
   configuration is that of the last configuration entry in its log,
   committed or not, or its snapshot's: it changes when such an entry is
   appended, received, cut, or replaced by a snapshot (refresh_config), and
   a restarted server takes it from its log and snapshot:
   - begin_add: a leader with no change in progress whose last
     configuration entry is committed makes a server a non-voting member: it
     gets entries and is not counted;
   - promote_if_caught_up: once the server's acknowledged index reaches the
     leader's commit index in CatchUpRounds successful rounds, the leader
     appends C-old,new with it; abandon_add drops it instead (a timeout);
   - begin_remove: a leader with no change in progress, whose last
     configuration entry is committed, and a simple configuration of more
     than one member appends C-old,new without it;
   - finalize_if_committed: once C-old,new is committed, the leader appends
     C-new;
   - applying C-new ends the change, and a leader not in it steps down
     (apply_membership). A leader elected in a joint configuration finishes
     the change; a leader that steps down drops its change.
   Peers are the other members and the non-voting members
   (update_peer_tracking).

   Snapshots:
   - compact: a server compacts its log up to its applied index; the
     snapshot holds its state machine and the configuration as of its last
     index, stored with it in one batch;
   - handle_install_snapshot: a request of a term not below the receiver's
     makes it a follower of the term. A snapshot newer than its own
     replaces the entries it covers: a receiver holding the snapshot's last
     entry keeps the entries after it, and its state machine if it applied
     past the snapshot; otherwise its log is discarded and its state machine
     is the snapshot's. Its configuration is then that of the entries kept,
     or the snapshot's;
   - handle_install_snapshot_reply: the leader sets the peer's nextIndex
     and matchIndex after the snapshot (and does not advance its commit
     index).

   Messages can be lost, reordered (any message in flight can be delivered
   next) and repeated (up to MaxDuplicates deliveries keep the message in
   flight). At most MaxInFlight messages are in flight at a time.

   ReadIndex (RaftCore::register_read, PendingRead, and RaftNode's
   handling of pending reads):

   - ReadIndex: a leader registers a read at index max(commit index, index
     of its NoOp) and starts a new read round; AppendEntries and
     InstallSnapshot carry the sender's round and replies echo it;
   - a successful AppendEntries reply, or an InstallSnapshot reply, of the
     leader's term acks the reads of that term whose round is not above the
     reply's;
   - a read is confirmed once its acks form a majority (a joint one during
     a change) of the leader's configuration at the time of the last ack;
     it stays confirmed when the configuration changes after (PendingRead
     ::ack latches `confirmed`): those acks show that no leader of a later
     term existed when the round was sent (dissertation 6.4), whatever
     configuration follows;
   - a confirmed read is served by its node as soon as the node's
     applied index reaches the read's index, whatever the node's role by
     then (RaftNode::check_read_indices);
   - a leader that steps down fails its reads, and a restart loses them.

   Not modelled: client replies, more than one server added or removed at
   once.

   Variants, each FALSE breaks the code in one place:
   LogConfig             a configuration takes effect when its entry is
                         stored, not when it is applied (stored
                         separately then, and taken over by a leader that
                         applies a C-old,new it did not start), and a
                         change starts only once the last one is committed;
   PersistVote           the vote survives a restart;
   CheckLogOnVote        a vote needs an up-to-date candidate log;
   LeaderNoOp            a new leader appends a NoOp of its term;
   CommitCurrentTermOnly a leader commits an index only if its entry is of
                         the leader's term;
   ReadAfterNoOp         a read's index is at least the leader's NoOp;
   ReadRounds            only replies to requests built after a read was
                         registered confirm it;
   ResumeChange          a leader elected in a joint configuration
                         finishes the change;
   KeepSuffix            installing a snapshot keeps the entries after its
                         last one if the receiver holds that one;
   SnapshotConfig        a snapshot carries its configuration;
   SendStoredSnapshot    a leader sends its stored snapshot, not its live
                         state machine;
   PeersFromConfig       a restarted server's peers are the members of its
                         configuration, not its command-line peers;
   JoinNotVoter          a server started to join is not a voter until a
                         configuration in its log or snapshot names it;
   CommitToPrefix        a follower commits only up to the last entry the
                         AppendEntries covers, not to its last index;
   PartialAppends        (a bound, not a guard) AppendEntries may carry any
                         prefix of the entries after prev, none included;
                         otherwise it carries all of them. *)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS Servers, Nil,
          MaxTerm, MaxLogLen, MaxRequests, MaxRestarts, MaxDuplicates,
          MaxInFlight, MaxReads, QuorumStepDown,
          InitMembers, MaxConfigChanges, MaxSnapshots, CatchUpRounds,
          LogConfig, ResumeChange, KeepSuffix, SnapshotConfig,
          SendStoredSnapshot, PeersFromConfig, JoinNotVoter,
          PersistVote, CheckLogOnVote, LeaderNoOp, CommitCurrentTermOnly,
          ReadAfterNoOp, ReadRounds, CommitToPrefix, PartialAppends

VARIABLES
    srv,        \* per server: its RaftCore and what RaftNode keeps for it
    messages,   \* in flight
    counts,     \* client requests, restarts, duplicates, reads, changes,
                \* snapshots so far
    elected,    \* ghost: <<term, leader>> of every election
    committed,  \* ghost: <<index, entry, term>> ever committed
    served      \* ghost: <<index, need>> of every served read
vars == <<srv, messages, counts, elected, committed, served>>

----------------------------------------------------------------------------
(* Entries and configurations *)

\* An entry: its term, a value (0 for a NoOp and a configuration, n for the
\* n-th client request) and, for a configuration entry, <<"J", old, new>>
\* (BeginJointConsensus) or <<"F", new, new>> (FinalizeConfiguration).
Entry(t, v) == [term |-> t, val |-> v, cfg |-> <<>>]
CfgEntry(t, kind, old, new) == [term |-> t, val |-> 0, cfg |-> <<kind, old, new>>]

\* A configuration: Simple when old = new, Joint otherwise.
Cfg(old, new) == [old |-> old, new |-> new]
Members(c) == c.old \cup c.new
IsJoint(c) == c.old # c.new
\* has_joint_majority: a majority of each of old and new.
Maj(M, S) == 2 * Cardinality(S \cap M) > Cardinality(M)
JointQuorum(c, S) == Maj(c.old, S) /\ Maj(c.new, S)
EntryCfg(e) == Cfg(e.cfg[2], e.cfg[3])

\* The configuration a server starts with (RaftNode::initial_config): an
\* initial member's is the initial members, its peers on the command line and
\* itself. A server outside InitMembers is started to join (--join): it has
\* no members, so it neither campaigns nor counts itself until a
\* configuration in its log or snapshot names it. Without JoinNotVoter it
\* starts, as the code did, as a voter of its command-line peers and itself,
\* here a wrong list: one initial member.
JoinSeed == CHOOSE m \in InitMembers : TRUE
InitCfgOf(i) == IF i \in InitMembers THEN InitMembers
                ELSE IF JoinNotVoter THEN {} ELSE {JoinSeed, i}
InitPeersOf(i) == InitCfgOf(i) \ {i}

Min(a, b) == IF a < b THEN a ELSE b
Max(S) == CHOOSE x \in S : \A y \in S : y <= x
NoChange == [kind |-> "None"]

----------------------------------------------------------------------------
(* A server's log: the entries after its snapshot point. *)

LastIndex(s) == s.snap + Len(s.log)
\* The term of index n, snap <= n <= LastIndex(s).
TermAt(s, n) == IF n = s.snap THEN s.snapTerm ELSE s.log[n - s.snap].term
LastTerm(s) == TermAt(s, LastIndex(s))
EntryAt(s, n) == s.log[n - s.snap]

\* The positions in s.log of its configuration entries.
CfgPositions(s) == {p \in 1..Len(s.log) : s.log[p].cfg # <<>>}
\* The configuration as of index n (snap <= n <= LastIndex(s)): that of the
\* last configuration entry up to n, or the snapshot's (RaftCore::config_at).
CfgAt(s, n) ==
    LET ps == {p \in CfgPositions(s) : p <= n - s.snap}
    IN IF ps = {} THEN s.snapCfg ELSE EntryCfg(s.log[Max(ps)])
LogCfg(s) == CfgAt(s, LastIndex(s))
\* The index of the last configuration entry, or the snapshot's last index
\* (RaftCore::config_index).
CfgIndex(s) == IF CfgPositions(s) = {} THEN s.snap ELSE s.snap + Max(CfgPositions(s))

\* A server as RaftNode::new starts it from what it persisted (load_state):
\* a follower with nothing committed beyond its snapshot, and no membership
\* change in progress. p holds what it persisted: term, vote, log and
\* snapshot (snap, snapTerm, and snapCfg, the configuration as of snap, or
\* the initial one without a snapshot), and smOK (ghost): its state machine
\* holds exactly the entries it applied (snapshots included). Its
\* configuration is that of its log (RaftCore::new), or, without LogConfig,
\* the one it stored when it last applied a configuration entry (p.config);
\* its peers are the other members.
Boot(i, p) ==
    LET config == IF LogConfig THEN LogCfg(p) ELSE p.config
        peers == IF PeersFromConfig THEN Members(config) \ {i} ELSE InitPeersOf(i)
    IN [term |-> p.term, vote |-> p.vote, log |-> p.log, snap |-> p.snap,
        snapTerm |-> p.snapTerm, snapCfg |-> p.snapCfg, config |-> config,
        smOK |-> p.smOK,
        role |-> "Follower", commit |-> p.snap, voters |-> {},
        peers |-> peers,
        next |-> [j \in Servers \ {i} |->
                    IF j \in peers THEN p.snap + Len(p.log) + 1 ELSE 0],
        match |-> [j \in Servers \ {i} |-> 0],
        nonVoting |-> {}, change |-> NoChange, finalized |-> FALSE,
        progress |-> [j \in {} |-> 0],
        readRound |-> 0, reads |-> {}]

Init ==
    /\ srv = [i \in Servers |->
                Boot(i, [term |-> 0, vote |-> Nil, log |-> <<>>, snap |-> 0,
                         snapTerm |-> 0, snapCfg |-> Cfg(InitCfgOf(i), InitCfgOf(i)),
                         config |-> Cfg(InitCfgOf(i), InitCfgOf(i)), smOK |-> TRUE])]
    /\ messages = {}
    /\ counts = [requests |-> 0, restarts |-> 0, duplicates |-> 0, reads |-> 0,
                 changes |-> 0, snapshots |-> 0]
    /\ elected = {}
    /\ committed = {}
    /\ served = {}

----------------------------------------------------------------------------
(* Steps of one server, as functions of its state s. *)

(* update_peer_tracking: the peers are the members and non-voting members
   other than the server; a new peer starts after the last entry, known to
   hold nothing. *)
UpdatePeers(s, i) ==
    LET ps == (Members(s.config) \cup s.nonVoting) \ {i}
    IN [s EXCEPT
          !.peers = ps,
          !.next = [j \in Servers \ {i} |->
                      IF j \notin ps THEN 0
                      ELSE IF j \in s.peers THEN s.next[j]
                      ELSE LastIndex(s) + 1],
          !.match = [j \in Servers \ {i} |->
                       IF j \in ps /\ j \in s.peers THEN s.match[j] ELSE 0]]

(* refresh_config: the configuration of the log, after entries were appended
   or cut or a snapshot installed. *)
Reconfig(s, i) ==
    IF LogConfig /\ LogCfg(s) # s.config
      THEN UpdatePeers([s EXCEPT !.config = LogCfg(s)], i) ELSE s

(* step_down to term t: a leader also drops its membership change, its
   non-voting members and its reads (RaftCore::step_down, on_stepped_down). *)
StepDownTo(s, i, t) ==
    LET s1 == [s EXCEPT !.role = "Follower",
                        !.term = IF t > s.term THEN t ELSE @,
                        !.vote = IF t > s.term THEN Nil ELSE @]
        s2 == [s1 EXCEPT !.change = NoChange, !.finalized = FALSE,
                         !.nonVoting = {}, !.progress = [j \in {} |-> 0],
                         !.reads = {}]
    IN IF s.role # "Leader" THEN s1
       ELSE IF s.nonVoting # {} THEN UpdatePeers(s2, i) ELSE s2

(* apply_membership, for the entry e at index n. Applying the C-new of the
   leader's change (after its C-old,new) ends the change, and a leader not
   in it steps down. Without LogConfig a
   configuration takes effect here, when its entry is applied, and a leader
   that applies C-old,new of a change it did not start (it was elected
   before applying it) takes the change over, dropping servers it was
   adding. *)
ApplyEntry(s, i, e, n) ==
    IF e.cfg = <<>> \/ (LogConfig /\ e.cfg[1] = "J") THEN s
    ELSE IF e.cfg[1] = "J"
    THEN LET takeOver == s.role = "Leader" /\ s.change.kind # "Joint"
         IN UpdatePeers(
              [s EXCEPT !.config = EntryCfg(e),
                        !.nonVoting = IF takeOver THEN {} ELSE @ \ e.cfg[3],
                        !.progress = IF takeOver THEN [k \in {} |-> 0] ELSE @,
                        !.change = IF takeOver
                                     THEN [kind |-> "Joint", index |-> n, target |-> e.cfg[3]]
                                     ELSE @], i)
    ELSE LET s0 == IF LogConfig THEN s ELSE UpdatePeers([s EXCEPT !.config = EntryCfg(e)], i)
             s1 == IF s0.change.kind = "Joint" /\ n > s0.change.index
                     THEN [s0 EXCEPT !.change = NoChange, !.finalized = FALSE]
                     ELSE s0
         IN IF i \notin e.cfg[3] /\ s1.role = "Leader"
              THEN StepDownTo(s1, i, s1.term) ELSE s1

(* apply_logs: the entries after index n up to the commit index, in order. *)
RECURSIVE ApplyFrom(_, _, _)
ApplyFrom(s, i, n) ==
    IF n >= s.commit THEN s
    ELSE ApplyFrom(IF n + 1 > s.snap THEN ApplyEntry(s, i, EntryAt(s, n + 1), n + 1) ELSE s,
                   i, n + 1)

\* The entries a server in term t commits moving its commit index from
\* `from` to its current one.
Commits(s, from, t) == {<<n, EntryAt(s, n), t>> : n \in (from + 1)..s.commit}

(* advance_commit: the highest index stored on a majority of the
   configuration (both of a joint one), counting the leader's last index and
   the match index of every member that is a peer, if it is of the term. *)
AdvanceCommit(s, i) ==
    LET present == {k \in Members(s.config) : k = i \/ k \in s.peers} \cup {i}
        stored(k) == IF k = i THEN LastIndex(s) ELSE s.match[k]
        Ns == {n \in {stored(k) : k \in present} :
                 JointQuorum(s.config, {k \in present : stored(k) >= n})}
    IN IF Ns = {} THEN s
       ELSE LET N == Max(Ns)
            IN IF /\ N > s.commit
                  /\ N <= LastIndex(s)
                  /\ EntryAt(s, N).term = s.term \/ ~CommitCurrentTermOnly
               THEN [s EXCEPT !.commit = N] ELSE s

(* become_leader: a NoOp of the term; a leader elected in a joint
   configuration finishes the change (if ResumeChange), appending C-new once
   C-old,new (the last configuration entry, or, without LogConfig, an
   index the code did not know, 0) is committed. *)
BecomeLeader(s, i) ==
    LET l1 == IF LeaderNoOp THEN Append(s.log, Entry(s.term, 0)) ELSE s.log
        last == s.snap + Len(l1)
        s1 == [s EXCEPT
                 !.role = "Leader", !.log = l1,
                 !.next = [j \in Servers \ {i} |-> IF j \in s.peers THEN last + 1 ELSE 0],
                 !.match = [j \in Servers \ {i} |-> 0],
                 !.finalized = FALSE,
                 !.change = IF IsJoint(s.config) /\ ResumeChange
                              THEN [kind |-> "Joint",
                                    index |-> IF LogConfig THEN CfgIndex(s) ELSE 0,
                                    target |-> s.config.new]
                              ELSE NoChange]
    IN AdvanceCommit(s1, i)

\* check_read_indices: a confirmed read whose index the node has applied is
\* served.
Ready(s, r) == r.confirmed /\ s.commit >= r.index
Serve(s) == [s EXCEPT !.reads = {r \in @ : ~Ready(s, r)}]
ServedBy(s) == {<<r.index, r.need>> : r \in {r \in s.reads : Ready(s, r)}}

\* The server state `s1` after a step that moved its commit index from c0 in
\* term t: the entries applied, reads served, and the ghost commits.
Committing(i, s1, c0, t) ==
    LET s2 == ApplyFrom(s1, i, c0)
    IN /\ srv' = [srv EXCEPT ![i] = Serve(s2)]
       /\ served' = served \cup ServedBy(s2)
       /\ committed' = committed \cup
                         (IF s1.commit > c0 THEN Commits(s1, c0, t) ELSE {})

----------------------------------------------------------------------------
(* Steps a server takes on its own. *)

(* A server that is not in the last configuration of its log campaigns as long as
   it does not know that this one is committed, if it is in the one before
   (dissertation, 4.2.2): it may be the only one that has the entry, and then
   nobody else gets its vote. Its own vote does not count. *)
MayCampaign(s, i) ==
    \/ i \in Members(s.config)
    \/ LogConfig /\ i \in Members(CfgAt(s, s.commit))

(* tick, then start_election: a member whose timer fires; a single member
   becomes leader at once. *)
Timeout(i) ==
    LET s == srv[i]
        s1 == [s EXCEPT !.role = "Candidate", !.term = @ + 1, !.vote = i,
                        !.voters = {i}]
    IN /\ s.role \in {"Follower", "Candidate"}
       /\ MayCampaign(s, i)
       /\ s.term < MaxTerm
       /\ IF Members(s.config) = {i}
            THEN LET s2 == BecomeLeader(s1, i)
                 IN /\ Committing(i, s2, s.commit, s2.term)
                    /\ elected' = elected \cup {<<s2.term, i>>}
                    /\ UNCHANGED messages
            ELSE /\ srv' = [srv EXCEPT ![i] = s1]
                 /\ messages' = messages \cup
                       {[type |-> "RequestVote", term |-> s.term + 1, src |-> i,
                         dst |-> j, lastIndex |-> LastIndex(s),
                         lastTerm |-> LastTerm(s)] : j \in s.peers}
                 /\ UNCHANGED <<elected, committed, served>>
       /\ UNCHANGED counts

(* handle_pre_vote_reply, with a refusal of a higher term. The model has no
   message for it: it may be old, so its term is any up to that of a server. *)
LearnTerm(i) ==
    /\ \E j \in Servers : \E t \in (srv[i].term + 1)..srv[j].term :
         srv' = [srv EXCEPT ![i] = StepDownTo(srv[i], i, t)]
    /\ UNCHANGED <<messages, counts, elected, committed, served>>

(* handle_timeout_now: a TimeoutNow of the receiver's term from another
   voter of its configuration, to a voter that is not the leader, starts an
   election at once. That is an election timeout of a server with other
   members; its RequestVote is marked as a transfer, which only a receiver
   that heard from a leader recently tells apart (it ignores the others, as
   a lost message). *)
TimeoutNow(i) ==
    \* The code's guard (handle_timeout_now): the sender is another voter of
    \* the receiver's configuration and the message carries the receiver's
    \* term, so the sender was in that term when it sent it and is in it or
    \* a later one now; the receiver is a voter that is not the leader
    \* (Timeout). The model has no TimeoutNow message, so any such voter
    \* stands for the sender.
    /\ \E j \in Members(srv[i].config) \ {i} : srv[j].term >= srv[i].term
    /\ Timeout(i)

(* check_quorum: a leader that has not heard from a majority of its
   configuration within an election timeout steps down, keeping its term.
   The model has no time: any leader whose configuration it does not form a
   majority of alone may do so at any time. QuorumStepDown = FALSE leaves
   the action out, to bound a large configuration. *)
CheckQuorum(i) ==
    LET s == srv[i]
    IN /\ s.role = "Leader"
       /\ ~JointQuorum(s.config, {i})
       /\ QuorumStepDown
       /\ srv' = [srv EXCEPT ![i] = StepDownTo(s, i, s.term)]
       /\ UNCHANGED <<messages, counts, elected, committed, served>>

(* append_commands: a client request; the leader then commits what a
   majority stores (advance_commit), so the only voter commits it at once,
   non-voting peers or not. *)
ClientRequest(i) ==
    LET s == srv[i]
        s1 == [s EXCEPT !.log = Append(@, Entry(s.term, counts.requests + 1))]
        s2 == AdvanceCommit(s1, i)
    IN /\ s.role = "Leader"
       /\ counts.requests < MaxRequests
       /\ counts' = [counts EXCEPT !.requests = @ + 1]
       /\ Committing(i, s2, s.commit, s.term)
       /\ UNCHANGED <<messages, elected>>

(* replication_for: entries, or the snapshot to a peer whose next index is
   in it. *)
SendAppendEntries(i, j) ==
    LET s == srv[i]
        prev == s.next[j] - 1
    IN /\ s.role = "Leader"
       /\ j \in s.peers
       /\ j \in Members(s.config) \cup s.nonVoting
       /\ IF s.next[j] <= s.snap
            THEN /\ messages' = messages \cup
                       {[type |-> "InstallSnapshot", term |-> s.term, src |-> i,
                         dst |-> j, index |-> s.snap, snapTerm |-> s.snapTerm,
                         config |-> s.snapCfg,
                         data |-> IF SendStoredSnapshot THEN s.snap ELSE s.commit,
                         round |-> s.readRound]}
                 /\ UNCHANGED srv
          ELSE IF prev > LastIndex(s)
            THEN /\ srv' = [srv EXCEPT ![i].next[j] = LastIndex(s) + 1]
                 /\ UNCHANGED messages
            ELSE /\ \E k \in IF PartialAppends THEN 0..(LastIndex(s) - prev)
                                ELSE {LastIndex(s) - prev} :
                      messages' = messages \cup
                       {[type |-> "AppendEntries", term |-> s.term,
                         src |-> i, dst |-> j, prevIndex |-> prev,
                         prevTerm |-> TermAt(s, prev),
                         entries |-> SubSeq(s.log, prev - s.snap + 1, prev - s.snap + k),
                         commit |-> s.commit, round |-> s.readRound]}
                 /\ UNCHANGED srv
       /\ UNCHANGED <<counts, elected, committed, served>>

(* A crash and restart: the persisted term, vote, log, snapshot and
   configuration. *)
Restart(i) ==
    LET s == srv[i]
    IN /\ counts.restarts < MaxRestarts
       /\ counts' = [counts EXCEPT !.restarts = @ + 1]
       /\ srv' = [srv EXCEPT ![i] =
                    Boot(i, [s EXCEPT !.vote = IF PersistVote THEN @ ELSE Nil])]
       /\ UNCHANGED <<messages, elected, committed, served>>

(* create_snapshot: compacts the log up to the applied (commit) index. *)
Snapshot(i) ==
    LET s == srv[i]
    IN /\ counts.snapshots < MaxSnapshots
       /\ s.commit > s.snap
       /\ counts' = [counts EXCEPT !.snapshots = @ + 1]
       /\ srv' = [srv EXCEPT ![i] =
                    [s EXCEPT !.snap = s.commit, !.snapTerm = TermAt(s, s.commit),
                              !.snapCfg = IF ~SnapshotConfig THEN @
                                          ELSE IF LogConfig THEN CfgAt(s, s.commit)
                                          ELSE s.config,
                              !.log = SubSeq(s.log, s.commit - s.snap + 1, Len(s.log))]]
       /\ UNCHANGED <<messages, elected, committed, served>>

----------------------------------------------------------------------------
(* Membership changes, on the leader. *)

(* handle_add_servers_request: the server joins as a non-voting member. *)
BeginAdd(i, j) ==
    LET s == srv[i]
    IN /\ s.role = "Leader"
       /\ counts.changes < MaxConfigChanges
       /\ s.change = NoChange
       /\ LogConfig => CfgIndex(s) <= s.commit
       /\ j \notin Members(s.config)
       /\ counts' = [counts EXCEPT !.changes = @ + 1]
       /\ srv' = [srv EXCEPT ![i] =
                    UpdatePeers([s EXCEPT
                                   !.change = [kind |-> "Adding", server |-> j],
                                   !.nonVoting = @ \cup {j},
                                   !.progress = [k \in DOMAIN s.progress \cup {j} |->
                                                   IF k = j THEN [match |-> 0, rounds |-> 0]
                                                   ELSE s.progress[k]]], i)]
       /\ UNCHANGED <<messages, elected, committed, served>>

(* handle_remove_servers_request: appends C-old,new. *)
BeginRemove(i, j) ==
    LET s == srv[i]
        old == s.config.new
        s1 == Reconfig([s EXCEPT !.log = Append(@, CfgEntry(s.term, "J", old, old \ {j}))], i)
    IN /\ s.role = "Leader"
       /\ counts.changes < MaxConfigChanges
       /\ s.change = NoChange
       /\ LogConfig => CfgIndex(s) <= s.commit
       /\ ~IsJoint(s.config)
       /\ j \in old
       /\ Cardinality(old) > 1
       /\ counts' = [counts EXCEPT !.changes = @ + 1]
       /\ Committing(i, AdvanceCommit([s1 EXCEPT !.change = [kind |-> "Joint",
                                                             index |-> LastIndex(s1),
                                                             target |-> old \ {j}]], i),
                     s.commit, s.term)
       /\ UNCHANGED <<messages, elected>>

(* tick: check_promote_non_voting_members, promote_non_voting_members *)
Promote(i) ==
    LET s == srv[i]
        j == s.change.server
        old == s.config.new
        s1 == Reconfig([s EXCEPT !.log = Append(@, CfgEntry(s.term, "J", old, old \cup {j})),
                                 !.nonVoting = IF LogConfig THEN @ \ {j} ELSE @], i)
    IN /\ s.role = "Leader"
       /\ s.change.kind = "Adding"
       /\ j \in DOMAIN s.progress
       /\ s.progress[j].match >= s.commit
       /\ s.progress[j].rounds >= CatchUpRounds
       /\ ~IsJoint(s.config)
       /\ Committing(i, AdvanceCommit([s1 EXCEPT !.change = [kind |-> "Joint",
                                                             index |-> LastIndex(s1),
                                                             target |-> old \cup {j}],
                                                  !.progress = [k \in {} |-> 0]], i),
                     s.commit, s.term)
       /\ UNCHANGED <<messages, counts, elected>>

(* tick: a server that did not catch up in time is dropped. *)
Abandon(i) ==
    LET s == srv[i]
    IN /\ s.role = "Leader"
       /\ s.change.kind = "Adding"
       /\ srv' = [srv EXCEPT ![i] =
                    UpdatePeers([s EXCEPT !.nonVoting = {}, !.progress = [k \in {} |-> 0],
                                          !.change = NoChange], i)]
       /\ UNCHANGED <<messages, counts, elected, committed, served>>

(* tick: check_finalize_joint_consensus appends C-new once C-old,new is
   committed. *)
Finalize(i) ==
    LET s == srv[i]
    IN /\ s.role = "Leader"
       /\ s.change.kind = "Joint"
       /\ ~s.finalized
       /\ s.commit >= s.change.index
       /\ Committing(i, AdvanceCommit(Reconfig([s EXCEPT
                                                   !.log = Append(@, CfgEntry(s.term, "F",
                                                                              s.change.target,
                                                                              s.change.target)),
                                                   !.finalized = TRUE], i), i),
                     s.commit, s.term)
       /\ UNCHANGED <<messages, counts, elected>>

----------------------------------------------------------------------------
(* Deliveries. `rest` is the set of messages in flight after m is delivered
   (m itself stays when it is repeated). *)

(* handle_request_vote *)
HandleRequestVote(i, m, rest) ==
    LET s == srv[i]
        higher == m.term > s.term
        s1 == IF higher THEN StepDownTo(s, i, m.term) ELSE s
        upToDate == \/ m.lastTerm > LastTerm(s)
                    \/ /\ m.lastTerm = LastTerm(s)
                       /\ m.lastIndex >= LastIndex(s)
        grant == /\ m.term >= s.term
                 /\ s1.vote \in {Nil, m.src}
                 /\ upToDate \/ ~CheckLogOnVote
    IN /\ srv' = [srv EXCEPT ![i] = [s1 EXCEPT !.vote = IF grant THEN m.src ELSE @]]
       /\ messages' = rest \cup
             {[type |-> "RequestVoteReply", term |-> s1.term, granted |-> grant,
               src |-> i, dst |-> m.src]}
       /\ UNCHANGED <<elected, committed, served>>

(* handle_vote_reply *)
HandleVoteReply(i, m, rest) ==
    LET s == srv[i]
        s1 == [s EXCEPT !.voters = @ \cup {m.src}]
    IN /\ messages' = rest
       /\ IF s.role = "Candidate" /\ m.term = s.term /\ m.granted
          THEN IF JointQuorum(s.config, s1.voters)
                 THEN LET s2 == BecomeLeader(s1, i)
                      IN /\ Committing(i, s2, s.commit, s.term)
                         /\ elected' = elected \cup {<<s.term, i>>}
                 ELSE /\ srv' = [srv EXCEPT ![i] = s1]
                      /\ UNCHANGED <<elected, committed, served>>
          ELSE IF m.term > s.term
          THEN /\ srv' = [srv EXCEPT ![i] = StepDownTo(s, i, m.term)]
               /\ UNCHANGED <<elected, committed, served>>
          ELSE UNCHANGED <<srv, elected, committed, served>>

\* The log after appending entries e after prev: cut at the first entry that
\* is missing or has another term, then append the rest.
Merge(l, prev, e) ==
    LET diff == {p \in 1..Len(e) : prev + p > Len(l) \/ l[prev + p].term # e[p].term}
    IN IF diff = {} THEN l
       ELSE LET p == CHOOSE p \in diff : \A q \in diff : p <= q
            IN SubSeq(l, 1, prev + p - 1) \o SubSeq(e, p, Len(e))

(* handle_append_entries *)
HandleAppendEntries(i, m, rest) ==
    LET s == srv[i]
    IN IF m.term < s.term
       THEN /\ messages' = rest \cup
                  {[type |-> "AppendEntriesReply", term |-> s.term,
                    success |-> FALSE, match |-> 0, src |-> i, dst |-> m.src,
                    round |-> m.round]}
            /\ UNCHANGED <<srv, elected, committed, served>>
       ELSE
         LET s1 == StepDownTo(s, i, m.term)
             ok == /\ m.prevIndex >= s.snap
                   /\ m.prevIndex <= LastIndex(s)
                   /\ TermAt(s, m.prevIndex) = m.prevTerm
             l1 == IF ok THEN Merge(s.log, m.prevIndex - s.snap, m.entries) ELSE s.log
             s2 == IF ok THEN Reconfig([s1 EXCEPT !.log = l1], i) ELSE s1
             covered == IF CommitToPrefix THEN m.prevIndex + Len(m.entries)
                        ELSE LastIndex(s2)
             c1 == IF ok /\ Min(m.commit, covered) > s.commit
                     THEN Min(m.commit, covered) ELSE s.commit
             \* A refusal carries the follower's commit index: its entries
             \* up to there are the leader's (LeaderCompleteness).
             match == IF ok THEN m.prevIndex + Len(m.entries) ELSE s.commit
         IN /\ Committing(i, [s2 EXCEPT !.commit = c1], s.commit, m.term)
            /\ messages' = rest \cup
                  {[type |-> "AppendEntriesReply", term |-> m.term, success |-> ok,
                    match |-> match, src |-> i, dst |-> m.src, round |-> m.round]}
            /\ UNCHANGED elected

\* The peer a reply comes from, if the leader tracks it (peer_index).
Known(s, j) == j \in s.peers /\ j \in Members(s.config) \cup s.nonVoting

\* PendingRead::ack for the leader's reads.
AckReads(s, m) ==
    {IF r.term = m.term /\ (m.round >= r.round \/ ~ReadRounds)
       THEN [r EXCEPT !.acks = @ \cup {m.src},
                      !.confirmed = @ \/ JointQuorum(s.config, r.acks \cup {m.src})]
       ELSE r : r \in s.reads}

(* handle_append_reply, catch-up progress, read acks, then advance_commit *)
HandleAppendReply(i, m, rest) ==
    LET s == srv[i]
        j == m.src
    IN /\ messages' = rest
       /\ IF s.role = "Leader" /\ m.term = s.term
          THEN
            LET known == Known(s, j)
                s1 == IF ~known THEN s
                      ELSE IF m.success
                      THEN [s EXCEPT
                              !.next[j] = Max({@, m.match + 1}),
                              !.match[j] = Max({@, m.match}),
                              !.progress = [k \in DOMAIN s.progress |->
                                 IF k = j
                                   THEN [match |-> Max({s.progress[k].match, m.match}),
                                         rounds |-> Min(s.progress[k].rounds + 1,
                                                        CatchUpRounds)]
                                   ELSE s.progress[k]],
                              !.reads = AckReads(s, m)]
                      ELSE LET match == Max({s.match[j], m.match})
                               back == IF s.next[j] > s.snap + 1 THEN s.next[j] - 1
                                       ELSE IF s.snap > 0 THEN s.snap ELSE s.next[j]
                           IN [s EXCEPT !.match[j] = match,
                                        !.next[j] = Max({back, match + 1})]
            IN /\ Committing(i, AdvanceCommit(s1, i), s.commit, s.term)
               /\ UNCHANGED elected
          ELSE IF m.term > s.term
          THEN /\ srv' = [srv EXCEPT ![i] = StepDownTo(s, i, m.term)]
               /\ UNCHANGED <<elected, committed, served>>
          ELSE UNCHANGED <<srv, elected, committed, served>>

(* InstallSnapshot (install_snapshot): a snapshot newer than the
   receiver's. If the receiver holds its last entry, the entries after it
   are kept, and a state machine that applied past it is kept too;
   otherwise the snapshot replaces the log, and the state machine and the
   configuration are the snapshot's. m.data is the index the state machine
   sent reflects. *)
HandleInstallSnapshot(i, m, rest) ==
    LET s == srv[i]
        s1 == IF m.term >= s.term THEN StepDownTo(s, i, m.term) ELSE s
        holds == /\ KeepSuffix
                 /\ m.index <= LastIndex(s)
                 /\ TermAt(s, m.index) = m.snapTerm
        keepState == holds /\ s.commit >= m.index
        s2 == [s1 EXCEPT
                 !.snap = m.index, !.snapTerm = m.snapTerm,
                 !.snapCfg = IF SnapshotConfig THEN m.config ELSE @,
                 !.log = IF holds THEN SubSeq(s.log, m.index - s.snap + 1, Len(s.log))
                         ELSE <<>>,
                 !.commit = IF keepState THEN s.commit ELSE m.index,
                 !.config = IF LogConfig \/ keepState THEN @ ELSE m.config,
                 !.smOK = IF keepState THEN @ ELSE m.data = m.index]
        s3 == IF LogConfig THEN Reconfig(s2, i)
              ELSE IF ~keepState THEN UpdatePeers(s2, i) ELSE s2
    IN /\ srv' = [srv EXCEPT ![i] = IF m.term >= s.term /\ m.index > s.snap THEN s3 ELSE s1]
       /\ messages' = rest \cup
             {[type |-> "InstallSnapshotReply", term |-> s1.term, src |-> i,
               dst |-> m.src, index |-> srv'[i].snap, round |-> m.round]}
       /\ UNCHANGED <<elected, committed, served>>

(* The leader records the peer's snapshot point, unless a later reply
   already took the peer further. *)
HandleInstallSnapshotReply(i, m, rest) ==
    LET s == srv[i]
        j == m.src
    IN /\ messages' = rest
       /\ IF s.role = "Leader" /\ m.term = s.term
          THEN /\ Committing(i, IF Known(s, j)
                                  THEN [s EXCEPT !.next[j] = Max({@, m.index + 1}),
                                                 !.match[j] = Max({@, m.index}),
                                                 !.reads = AckReads(s, m)]
                                  ELSE s, s.commit, s.term)
               /\ UNCHANGED elected
          ELSE IF m.term > s.term
          THEN /\ srv' = [srv EXCEPT ![i] = StepDownTo(s, i, m.term)]
               /\ UNCHANGED <<elected, committed, served>>
          ELSE UNCHANGED <<srv, elected, committed, served>>

Receive(m, repeat) ==
    LET i == m.dst
        rest == IF repeat THEN messages ELSE messages \ {m}
    IN /\ repeat => counts.duplicates < MaxDuplicates
       /\ counts' = [counts EXCEPT !.duplicates = IF repeat THEN @ + 1 ELSE @]
       /\ CASE m.type = "RequestVote" -> HandleRequestVote(i, m, rest)
            [] m.type = "RequestVoteReply" -> HandleVoteReply(i, m, rest)
            [] m.type = "AppendEntries" -> HandleAppendEntries(i, m, rest)
            [] m.type = "AppendEntriesReply" -> HandleAppendReply(i, m, rest)
            [] m.type = "InstallSnapshot" -> HandleInstallSnapshot(i, m, rest)
            [] m.type = "InstallSnapshotReply" -> HandleInstallSnapshotReply(i, m, rest)

(* A lost message. *)
Drop(m) ==
    /\ messages' = messages \ {m}
    /\ UNCHANGED <<srv, counts, elected, committed, served>>

----------------------------------------------------------------------------
(* ReadIndex *)

\* The highest index committed anywhere so far: a read registered now must
\* see it.
MaxCommitted == IF committed = {} THEN 0 ELSE Max({c[1] : c \in committed})

\* The index of the NoOp leader s appended in its term: the first entry of
\* its term in its log.
NoOpIndex(s) ==
    LET own == {n \in (s.snap + 1)..LastIndex(s) : EntryAt(s, n).term = s.term}
    IN IF own = {} THEN 0 ELSE CHOOSE n \in own : \A k \in own : n <= k

(* register_read *)
ReadIndex(i) ==
    LET s == srv[i]
        index == IF ReadAfterNoOp THEN Max({s.commit, NoOpIndex(s)}) ELSE s.commit
        s1 == [s EXCEPT !.readRound = @ + 1,
                        !.reads = @ \cup
                          {[term |-> s.term, round |-> s.readRound + 1,
                            index |-> index, need |-> MaxCommitted,
                            acks |-> {i},
                            confirmed |-> JointQuorum(s.config, {i})]}]
    IN /\ s.role = "Leader"
       /\ counts.reads < MaxReads
       /\ counts' = [counts EXCEPT !.reads = @ + 1]
       \* A leader that is a majority alone serves the read at once
       \* (check_read_indices on GetReadIndex).
       /\ srv' = [srv EXCEPT ![i] = Serve(s1)]
       /\ served' = served \cup ServedBy(s1)
       /\ UNCHANGED <<messages, elected, committed>>

Next ==
    \/ \E i \in Servers : \/ ReadIndex(i) \/ Timeout(i) \/ TimeoutNow(i) \/ CheckQuorum(i)
                         \/ LearnTerm(i)
                         \/ ClientRequest(i) \/ Restart(i) \/ Snapshot(i)
                         \/ Promote(i) \/ Abandon(i) \/ Finalize(i)
    \/ \E i, j \in Servers : \/ SendAppendEntries(i, j) \/ BeginAdd(i, j)
                            \/ BeginRemove(i, j)
    \/ \E m \in messages, repeat \in BOOLEAN : Receive(m, repeat)
    \/ \E m \in messages : Drop(m)

Spec == Init /\ [][Next]_vars

\* The bounds TLC explores within (terms are bounded by the actions).
Bounded ==
    /\ \A i \in Servers : LastIndex(srv[i]) <= MaxLogLen
    /\ Cardinality(messages) <= MaxInFlight

----------------------------------------------------------------------------
TypeOK ==
    \A i \in Servers :
      LET s == srv[i] IN
      /\ s.term \in 0..MaxTerm
      /\ s.vote \in Servers \cup {Nil}
      /\ s.role \in {"Follower", "Candidate", "Leader"}
      /\ s.commit \in s.snap..LastIndex(s)
      /\ s.role = "Leader" =>
           \A j \in s.peers : s.next[j] \in 1..(LastIndex(s) + 1)

\* At most one leader is elected in a term.
ElectionSafety ==
    \A e1, e2 \in elected : e1[1] = e2[1] => e1[2] = e2[2]

\* Two logs with an entry of the same index and term are equal up to it
\* (as far as both still hold entries).
LogMatching ==
    \A i, j \in Servers :
      LET a == srv[i]
          b == srv[j]
          from == Max({a.snap, b.snap}) + 1
      IN \A n \in from..Min(LastIndex(a), LastIndex(b)) :
           EntryAt(a, n).term = EntryAt(b, n).term =>
             \A k \in from..n : EntryAt(a, k) = EntryAt(b, k)

\* A leader of a term at or after the term an entry was committed in holds
\* it, or a snapshot past it.
LeaderCompleteness ==
    \A c \in committed : \A i \in Servers :
      LET s == srv[i] IN
      s.role = "Leader" /\ s.term >= c[3] /\ c[1] > s.snap =>
        LastIndex(s) >= c[1] /\ EntryAt(s, c[1]) = c[2]

\* No two servers ever commit (and so apply) different entries at an index.
StateMachineSafety ==
    \A c1, c2 \in committed : c1[1] = c2[1] => c1[2] = c2[2]

\* A served read sees every entry committed before it was registered.
ReadFresh == \A r \in served : r[1] >= r[2]

\* A snapshot holds committed entries only: its last entry was committed.
SnapshotCommitted ==
    \A i \in Servers :
      srv[i].snap > 0 =>
        \E c \in committed : c[1] = srv[i].snap /\ c[2].term = srv[i].snapTerm

\* Every state machine holds exactly the entries its server applied: a
\* snapshot sent is the state at its last index.
SnapshotData == \A i \in Servers : srv[i].smOK

\* A server replicates to (and, as leader, counts) every member of its
\* configuration.
PeersCoverConfig == \A i \in Servers : Members(srv[i].config) \ {i} \subseteq srv[i].peers

\* A server's configuration is that of the last configuration entry in its
\* log, or its snapshot's (checked on the code by raft/conformance.rs).
ConfigFromLog == LogConfig => \A i \in Servers : srv[i].config = LogCfg(srv[i])

\* A snapshot's configuration is that of the last configuration entry
\* committed up to its last index, or the initial one if there is none.
SnapshotConfigCommitted ==
    \A i \in Servers :
      LET s == srv[i]
          cs == {c \in committed : c[2].cfg # <<>> /\ c[1] <= s.snap}
      IN s.snap > 0 =>
           IF cs = {}
             THEN s.snapCfg \in {Cfg(InitMembers, InitMembers), Cfg(InitCfgOf(i), InitCfgOf(i))}
             ELSE s.snapCfg = EntryCfg((CHOOSE c \in cs : \A d \in cs : d[1] <= c[1])[2])

\* A leader in a joint configuration is finishing the change: it will
\* append C-new once C-old,new is committed.
LeaderFinishesChange ==
    \A i \in Servers :
      srv[i].role = "Leader" /\ IsJoint(srv[i].config) => srv[i].change.kind = "Joint"

----------------------------------------------------------------------------
\* Servers outside InitMembers start differently (to join): only the
\* initial members are interchangeable.
Symmetry == Permutations(InitMembers)
=============================================================================
