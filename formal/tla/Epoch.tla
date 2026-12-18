------------------------------ MODULE Epoch ------------------------------
EXTENDS Naturals, FiniteSets
CONSTANTS Workers, Terms, Atomic
VARIABLES known, high, pc, seen, request
vars == <<known, high, pc, seen, request>>

Init == /\ known = 0 /\ high = 0
        /\ pc = [w \in Workers |-> "idle"]
        /\ seen = [w \in Workers |-> 0]
        /\ request = [w \in Workers |-> 0]

Start(w, t) == /\ pc[w] = "idle"
               /\ pc' = [pc EXCEPT ![w] = "loaded"]
               /\ seen' = [seen EXCEPT ![w] = known]
               /\ request' = [request EXCEPT ![w] = t]
               /\ UNCHANGED <<known, high>>

Finish(w) == /\ pc[w] = "loaded"
             /\ LET candidate == request[w]
                    new == IF Atomic THEN
                              IF candidate > known THEN candidate ELSE known
                           ELSE IF candidate > seen[w] THEN candidate ELSE known
                IN /\ known' = new
                   /\ high' = IF new > high THEN new ELSE high
             /\ pc' = [pc EXCEPT ![w] = "idle"]
             /\ UNCHANGED <<seen, request>>

Next == \E w \in Workers: (\E t \in Terms: Start(w,t)) \/ Finish(w)
Spec == Init /\ [][Next]_vars
TypeOK == /\ known \in Terms /\ high \in Terms
          /\ pc \in [Workers -> {"idle", "loaded"}]
          /\ seen \in [Workers -> Terms] /\ request \in [Workers -> Terms]
Monotonic == known = high
=============================================================================
