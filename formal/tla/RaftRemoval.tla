----------------------------- MODULE RaftRemoval -----------------------------
(* Deleting the replica of a node that was removed from a range
   (dfs/raftstore/src/multi.rs, is_removed), on top of Raft.tla.

   A replica may be deleted, with its log, term and vote, if the last
   configuration in its log is committed, as far as it knows, and does not
   have it. A node that does not know is told so by any other whose committed
   configuration does not have it, with the term and index of the last entry
   that is committed there. It may be deleted if the last configuration in its
   own log is at or below that index, or of an earlier term, and so cannot be
   committed any more. The code also waits until no leader has talked to it for a while;
   here it happens at any time, also while a leader is adding the node again.

   A node without a replica is `gone`: it does not vote, as it has forgotten
   how it did, and it takes a log only from its first entry. (The code gets a
   snapshot instead, which stands for the first entries.) It is not a member
   of anything then: it never comes back with the members that the range had
   at first.

   Variants, each FALSE breaks one rule:
   Committed     the configuration that a deletion goes by is committed;
   Later         what a node was told counts only if its log has no later
                 configuration, by that comparison;
   NoVote        a node without a replica does not vote;
   NeverAsFirst  a replica that is deleted does not come back as one of the
                 first members, with an empty log.
   No counterexample is known for Committed.

   The run starts when the leader S1 has removed S3, and S2 knows that it is
   committed. S3 does not: it was not sent the last entry (Begun). From there one more change can be made: S3 is added
   again, or S2 is removed too. NotBegun is violated from Raft's own initial
   state, which shows that Begun can be reached (RaftRemoval-Start.cfg). *)
EXTENDS Raft

CONSTANTS S1, S2, S3, MaxDeletions, Committed, Later, NoVote, NeverAsFirst

VARIABLES gone, deletions,
    told  \* per node: term and index of the last committed entry, without it
          \* in the configuration, that it was told of

rvars == <<vars, gone, deletions, told>>

All == {S1, S2, S3}
NoMembers == Cfg({}, {})

Fresh(i) ==
    LET c == IF NeverAsFirst THEN NoMembers ELSE Cfg(All, All)
    IN Boot(i, [term |-> 0, vote |-> Nil, log |-> <<>>, snap |-> 0,
                snapTerm |-> 0, snapCfg |-> c, config |-> c, smOK |-> TRUE])

Delete(i) ==
    LET s == srv[i] IN
    /\ i \notin gone
    /\ deletions < MaxDeletions
    /\ s.role # "Leader"
    /\ \/ /\ i \notin Members(s.config)
          /\ Committed => CfgIndex(s) <= s.commit
       \/ /\ told[i] # <<0, 0>>
          /\ Later => \/ told[i][2] >= CfgIndex(s)
                      \/ told[i][1] > TermAt(s, CfgIndex(s))
    /\ deletions' = deletions + 1
    /\ gone' = IF NeverAsFirst THEN gone \cup {i} ELSE gone
    /\ srv' = [srv EXCEPT ![i] = Fresh(i)]
    /\ UNCHANGED <<messages, counts, elected, committed, served, told>>

S12 == {S1, S2}
BegunLog == <<Entry(1, 0), CfgEntry(1, "J", All, S12), CfgEntry(1, "F", S12, S12)>>

\* What S3 has of it: the leader stopped sending when it added the last entry.
BegunLogOf(i) == IF i = S3 THEN SubSeq(BegunLog, 1, 2) ELSE BegunLog
BegunCommit(i) == IF i = S3 THEN 1 ELSE 3

BegunInit ==
    LET base(i) == Boot(i, [term |-> 1, vote |-> S1, log |-> BegunLogOf(i), snap |-> 0,
                            snapTerm |-> 0, snapCfg |-> Cfg(All, All),
                            config |-> Cfg(All, All), smOK |-> TRUE])
        leader == [base(S1) EXCEPT !.role = "Leader", !.commit = 3, !.voters = S12,
                                   !.next = [j \in {S2, S3} |-> IF j = S2 THEN 4 ELSE 0],
                                   !.match = [j \in {S2, S3} |-> IF j = S2 THEN 3 ELSE 0]]
    IN /\ srv = [i \in Servers |-> IF i = S1 THEN leader ELSE [base(i) EXCEPT !.commit = BegunCommit(i)]]
       /\ messages = {}
       /\ counts = [requests |-> 0, restarts |-> 0, duplicates |-> 0, reads |-> 0,
                    changes |-> 1, snapshots |-> 0]
       /\ elected = {<<1, S1>>}
       /\ committed = {<<n, BegunLog[n], 1>> : n \in 1..3}
       /\ served = {}

\* What the later steps of the leader and the others can see of that state.
Begun ==
    /\ messages = {}
    /\ srv[S1].role = "Leader" /\ srv[S1].change = NoChange
    /\ srv[S1].match[S2] = 3
    /\ \A i \in All : /\ srv[i].log = BegunLogOf(i) /\ srv[i].commit = BegunCommit(i)
                      /\ srv[i].vote = S1 /\ srv[i].term = 1
NotBegun == ~Begun

RInit == BegunInit /\ gone = {} /\ deletions = 0 /\ told = [i \in Servers |-> <<0, 0>>]

\* A leader stops sending to a node once the configuration without it is in its
\* log, so that one may not know. When it asks, or wants votes, whoever has a
\* committed configuration without it says so. `told` stays when the replica is
\* deleted: the answer can also arrive when there is a new one.
Tell(i, j) ==
    LET s == srv[i] IN
    /\ i \notin gone
    /\ j \notin Members(s.config)
    /\ CfgIndex(s) <= s.commit
    /\ s.commit > told[j][2]
    /\ told' = [told EXCEPT ![j] = <<TermAt(s, s.commit), s.commit>>]
    /\ UNCHANGED <<vars, gone, deletions>>

\* A step of Raft. What a node without a replica gets makes it one only if it
\* has entries then.
Step ==
    /\ Next
    /\ NoVote => \A i \in gone : srv'[i].vote = Nil
    /\ gone' = {i \in gone : LastIndex(srv'[i]) = 0}
    /\ UNCHANGED <<deletions, told>>

RNext == \/ Step
         \/ \E i \in Servers : Delete(i)
         \/ \E i, j \in Servers : Tell(i, j)
RSpec == RInit /\ [][RNext]_rvars
StartSpec == Init /\ gone = {} /\ deletions = 0 /\ told = [i \in Servers |-> <<0, 0>>] /\ [][RNext]_rvars
\* What is committed is on a majority of the members as of the last committed
\* entry. This goes by `committed`, not by what the nodes know: the only one that
\* knows of a commit can be the one that it removed. Raft's own invariants do not
\* need it, as a node without a replica does not vote; but one more lost disk
\* could then lose the entry. While the members change, those to come count:
\* the leader commits with them alone once it has their configuration in its log.
OnAMajority ==
    LET cfgs == {c \in committed : c[2].cfg # <<>>}
        now == CHOOSE c \in cfgs : \A d \in cfgs : d[1] <= c[1]
        cfg == EntryCfg(now[2])
        have(c) == {i \in Servers : /\ LastIndex(srv[i]) >= c[1]
                                    /\ TermAt(srv[i], c[1]) = c[2].term}
        most(X, of) == 2 * Cardinality(X \cap of) > Cardinality(of)
    IN cfgs # {} =>
          \A c \in committed : most(have(c), cfg.new)
=============================================================================
