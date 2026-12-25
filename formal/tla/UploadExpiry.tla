-------------------------- MODULE UploadExpiry --------------------------
(* Aborting uploads in parts that nobody goes on with
   (dfs/metaserver/src/meta/sweep.rs: aborts; meta/step.rs: AbortOld;
   meta.rs: Create, Seal, Compose, Abort).

   One upload of one path. Beginning it seals a write that records it. A part
   is staged, and later sealed if the record is still there; the client is
   then told that the part is stored. Completing or aborting the upload
   removes all its writes in one step.

   A sweep looks at the writes and plans what to abort: a part that was not
   finished within S ticks, by itself, and the upload with all its writes, if
   the last of them is older than U ticks. It does each thing at any time
   later, when more parts may have come, so the step looks at the times again.
   Clients do nothing after LastUse, so that the time can pass which the
   sweep waits for.

   Variants: Trusts does not look again; Alone aborts finished parts by
   themselves, like other writes; FromBegin counts the age from the beginning
   of the upload; ByGateway takes the time of a finished part from a gateway
   whose clock is behind; Spares never aborts what belongs to an upload. Each
   breaks a property. *)
EXTENDS Naturals
CONSTANTS Parts, S, U, LastUse, Trusts, Alone, FromBegin, ByGateway, Spares

Record == "record"
Upload == "upload"  \* in a plan: all writes of the upload
Writes == Parts \cup {Record}
None == [state |-> "none", at |-> 0]

VARIABLES
    now,     \* the clock of the leaders
    upload,  \* "new", "open", "ended" (by the client), "expired"
    write,   \* the staged writes
    told,    \* parts of which the client was told that they are stored
    last,    \* when the upload was begun or its last part was finished
    plan,    \* what the sweep is going to abort
    looked   \* when it decided that (0 with an empty plan)
vars == <<now, upload, write, told, last, plan, looked>>

Init ==
    /\ now = 0
    /\ upload = "new"
    /\ write = [w \in Writes |-> None]
    /\ told = {}
    /\ last = 0
    /\ plan = {}
    /\ looked = 0

Is(w, state) == write[w].state = state
There == {w \in Writes : ~Is(w, "none")}

Begin ==
    /\ now <= LastUse
    /\ upload = "new"
    /\ upload' = "open"
    /\ write' = [write EXCEPT ![Record] = [state |-> "sealed", at |-> now]]
    /\ last' = now
    /\ UNCHANGED <<now, told, plan, looked>>

\* The gateway has seen the record before, which may be gone by now.
Stage(p) ==
    /\ now <= LastUse
    /\ upload # "new"
    /\ Is(p, "none")
    /\ p \notin told
    /\ write' = [write EXCEPT ![p] = [state |-> "staged", at |-> now]]
    /\ UNCHANGED <<now, upload, told, last, plan, looked>>

Seal(p) ==
    /\ now <= LastUse
    /\ Is(p, "staged")
    /\ Is(Record, "sealed")
    /\ write' = [write EXCEPT ![p] =
                    [state |-> "sealed", at |-> IF ByGateway THEN 0 ELSE now]]
    /\ told' = told \cup {p}
    /\ last' = now
    /\ UNCHANGED <<now, upload, plan, looked>>

\* It is completed, or aborted by the client.
End ==
    /\ now <= LastUse
    /\ upload = "open"
    /\ upload' = "ended"
    /\ write' = [w \in Writes |-> None]
    /\ UNCHANGED <<now, told, last, plan, looked>>

Tick ==
    /\ now < LastUse + U + 1
    /\ now' = now + 1
    /\ UNCHANGED <<upload, write, told, last, plan, looked>>

\* Whether all of `writes` are older than `limit` at `time`.
Old(writes, limit, time) == \A w \in writes : time > write[w].at + limit

Due ==
    LET lone == {p \in Parts : Is(p, "staged") \/ (Alone /\ Is(p, "sealed"))}
        aged == IF FromBegin THEN There \cap {Record} ELSE There
    IN  IF Spares THEN {}
        ELSE {p \in lone : Old({p}, S, now)}
             \cup {u \in {Upload} : aged # {} /\ Old(aged, U, now)}

Look ==
    /\ plan = {}
    /\ Due # {}
    /\ plan' = Due
    /\ looked' = now
    /\ UNCHANGED <<now, upload, write, told, last>>

Abort(x) ==
    LET these == IF x = Upload THEN There ELSE {x} \cap There
        limit == IF x = Upload THEN U ELSE S
        aged == IF FromBegin /\ x = Upload THEN these \cap {Record} ELSE these
        gone == IF Trusts \/ Old(aged, limit, looked) THEN these ELSE {}
    IN  /\ x \in plan
        /\ plan' = plan \ {x}
        /\ looked' = IF plan' = {} THEN 0 ELSE looked
        /\ write' = [w \in Writes |-> IF w \in gone THEN None ELSE write[w]]
        /\ upload' = IF Record \in gone THEN "expired" ELSE upload
        /\ UNCHANGED <<now, told, last>>

Sweep == Look \/ \E x \in Parts \cup {Upload} : Abort(x)

Next ==
    \/ Begin \/ End \/ Tick \/ Sweep
    \/ \E p \in Parts : Stage(p) \/ Seal(p)

Spec == Init /\ [][Next]_vars /\ WF_vars(Tick) /\ WF_vars(Sweep)

\* While an upload is open, every part is there that the client was told of.
Whole == upload = "open" => Is(Record, "sealed") /\ \A p \in told : Is(p, "sealed")

\* An upload expires only if it got nothing for more than U ticks.
Spared == [][upload' = "expired" /\ upload # "expired" => now > last + U]_vars

\* Whatever clients leave is gone in the end.
Reclaimed == <>[](There = {})
=============================================================================
