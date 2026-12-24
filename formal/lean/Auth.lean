/-
What the S3 gateway decides about a request: who sent it (authentication), what
it does, and whether it may (authorization).

The functions of the first part are those of dfs/common/src/auth/decide.rs, one
for one. `main` prints their answers for every input, and the test of that file
compares them with its own. For `inTime` and `isCovered`, whose inputs have no
bound, the table has a sample, and Verus proves that the code gives the same for
every input (Unbounded.lean). The theorems are about these functions, so they hold
for the code as far as that comparison goes, and as far as the gateway uses the
functions as `gateway` below does.

Assumed: HMAC-SHA256 cannot be forged (a signature that is right was made with
the secret), and what is signed is the canonical request with the values of the
signed headers. Not modelled: parsing, the evaluation of the policies of roles
and buckets (their answers are inputs here; Policy.lean), OIDC, and TLS.
-/
namespace Auth

/-! ## The functions of decide.rs -/

inductive Method | Get | Put | Post | Delete | Head | Other
  deriving Repr, DecidableEq
inductive Target | Root | Bucket | Object
  deriving Repr, DecidableEq

structure Shape where
  method : Method
  target : Target
  policy : Bool
  acl : Bool
  cors : Bool
  delete : Bool
  uploads : Bool
  tagging : Bool
  attributes : Bool
  uploadId : Bool
  partNumber : Bool
  copySource : Bool

inductive Operation
  | NotAllowed | ListBuckets | ListObjects | ListUploads | HeadBucket | CreateBucket
  | DeleteBucket | GetBucketPolicy | PutBucketPolicy | DeleteBucketPolicy | GetBucketAcl
  | PutBucketAcl | GetBucketCors | PutBucketCors | DeleteBucketCors | DeleteObjects
  | GetObject | HeadObject | PutObject | CopyObject | DeleteObject | GetObjectAcl
  | PutObjectAcl | GetObjectTagging | PutObjectTagging | DeleteObjectTagging
  | GetObjectAttributes | CreateUpload | UploadPart | CopyPart | CompleteUpload
  | AbortUpload | ListParts
  deriving Repr, DecidableEq

open Operation in
def operation (s : Shape) : Operation :=
  match s.target with
  | .Root => match s.method with
    | .Get => ListBuckets
    | _ => NotAllowed
  | .Bucket =>
    if s.policy then match s.method with
      | .Get => GetBucketPolicy | .Put => PutBucketPolicy | .Delete => DeleteBucketPolicy
      | _ => NotAllowed
    else if s.acl then match s.method with
      | .Get => GetBucketAcl | .Put => PutBucketAcl | _ => NotAllowed
    else if s.cors then match s.method with
      | .Get => GetBucketCors | .Put => PutBucketCors | .Delete => DeleteBucketCors
      | _ => NotAllowed
    else if s.tagging then NotAllowed
    else match s.method with
      | .Post => if s.delete then DeleteObjects else NotAllowed
      | .Get => if s.uploads then ListUploads else ListObjects
      | .Put => CreateBucket | .Delete => DeleteBucket | .Head => HeadBucket
      | .Other => NotAllowed
  | .Object =>
    if s.acl then match s.method with
      | .Get => GetObjectAcl | .Put => PutObjectAcl | _ => NotAllowed
    else if s.tagging then match s.method with
      | .Get => GetObjectTagging | .Put => PutObjectTagging | .Delete => DeleteObjectTagging
      | _ => NotAllowed
    else if s.uploadId then match s.method with
      | .Put => if s.partNumber then (if s.copySource then CopyPart else UploadPart)
                else NotAllowed
      | .Post => CompleteUpload | .Delete => AbortUpload | .Get => ListParts
      | _ => NotAllowed
    else match s.method with
      | .Post => if s.uploads then CreateUpload else NotAllowed
      | .Get => if s.attributes then GetObjectAttributes else GetObject
      | .Head => HeadObject
      | .Put => if s.copySource then CopyObject else PutObject
      | .Delete => DeleteObject
      | .Other => NotAllowed

inductive Level | None | Read | Write | Admin
  deriving Repr, DecidableEq

def Level.rank : Level → Nat
  | .None => 0 | .Read => 1 | .Write => 2 | .Admin => 3

def Level.max (a b : Level) : Level := if a.rank ≤ b.rank then b else a

def level (named all : Option Level) : Level :=
  Level.max (named.getD .None) (all.getD .None)

open Operation in
def needs : Operation → Level
  | NotAllowed | ListBuckets => .None
  | ListObjects | ListUploads | HeadBucket | GetObject | HeadObject | GetObjectAcl
  | GetObjectTagging | GetObjectAttributes | ListParts => .Read
  | DeleteObjects | PutObject | CopyObject | DeleteObject | PutObjectAcl
  | PutObjectTagging | DeleteObjectTagging | CreateUpload | UploadPart | CopyPart
  | CompleteUpload | AbortUpload => .Write
  | CreateBucket | DeleteBucket | GetBucketPolicy | PutBucketPolicy | DeleteBucketPolicy
  | GetBucketAcl | PutBucketAcl | GetBucketCors | PutBucketCors | DeleteBucketCors => .Admin

def copies : Operation → Bool
  | .CopyObject | .CopyPart => true
  | _ => false

def onPolicy : Operation → Bool
  | .GetBucketPolicy | .PutBucketPolicy | .DeleteBucketPolicy => true
  | _ => false

inductive Caller
  | Key (bucket source : Level)
  | Role (target source : Bool)

def Caller.target (op : Operation) : Caller → Bool
  | .Key bucket _ => decide ((needs op).rank ≤ bucket.rank)
  | .Role target _ => target

def Caller.source : Caller → Bool
  | .Key _ source => decide (Level.Read.rank ≤ source.rank)
  | .Role _ source => source

def permits (op : Operation) (c : Caller) (denied sourceDenied : Bool) : Bool :=
  c.target op && (onPolicy op || !denied) && (!copies op || (c.source && !sourceDenied))

def skew : Int := 900
def maxExpires : Int := 604800

def inTime (signedAt now : Int) (expires : Option Int) : Bool :=
  decide (signedAt ≤ now + skew) &&
  match expires with
  | some e => decide (0 < e) && decide (e ≤ maxExpires) && decide (now ≤ signedAt + e)
  | none => decide (now ≤ signedAt + skew)

def coveredElsewhere (header : String) : Bool :=
  header = "x-amz-content-sha256" || header = "x-amz-date" || header = "x-amz-security-token"

def isAmz (header : String) : Bool := "x-amz-".toList.isPrefixOf header.toList

def isCovered (header : String) (signed : Bool) : Bool :=
  signed || coveredElsewhere header || !(header = "host" || isAmz header)

/-! ## Authorization

What the operations do is written down here once more, by itself: `needs` is
right if it asks for enough for that. -/

/-- It shows something of what is in the bucket. -/
def reads : Operation → Bool
  | .ListObjects | .ListUploads | .HeadBucket | .GetObject | .HeadObject | .GetObjectAcl
  | .GetObjectTagging | .GetObjectAttributes | .ListParts => true
  | _ => false

/-- It changes the objects of the bucket, or its uploads. -/
def writes : Operation → Bool
  | .DeleteObjects | .PutObject | .CopyObject | .DeleteObject | .PutObjectAcl
  | .PutObjectTagging | .DeleteObjectTagging | .CreateUpload | .UploadPart | .CopyPart
  | .CompleteUpload | .AbortUpload => true
  | _ => false

/-- It is about the bucket itself or its settings. -/
def configures : Operation → Bool
  | .CreateBucket | .DeleteBucket | .GetBucketPolicy | .PutBucketPolicy
  | .DeleteBucketPolicy | .GetBucketAcl | .PutBucketAcl | .GetBucketCors
  | .PutBucketCors | .DeleteBucketCors => true
  | _ => false

/-- Every operation does one of these, but for the list of buckets, which is cut
to those of the caller (`shown`), and what is not allowed for anybody. -/
theorem effects_are_complete (op : Operation) :
    reads op ∨ writes op ∨ configures op ∨ op = .ListBuckets ∨ op = .NotAllowed := by
  cases op <;> simp [reads, writes, configures]

/-- A key without a level in a bucket does nothing there. -/
theorem no_level_no_effect (op) (source denied sourceDenied)
    (h : permits op (.Key .None source) denied sourceDenied = true) :
    reads op = false ∧ writes op = false ∧ configures op = false := by
  cases op <;> simp_all [permits, Caller.target, needs, Level.rank, reads, writes, configures]

/-- A key that reads changes nothing. -/
theorem read_changes_nothing (op) (source denied sourceDenied)
    (h : permits op (.Key .Read source) denied sourceDenied = true) :
    writes op = false ∧ configures op = false := by
  cases op <;> simp_all [permits, Caller.target, needs, Level.rank, writes, configures]

/-- A key that writes does not touch the bucket itself. -/
theorem write_does_not_configure (op) (source denied sourceDenied)
    (h : permits op (.Key .Write source) denied sourceDenied = true) :
    configures op = false := by
  cases op <;> simp_all [permits, Caller.target, needs, Level.rank, configures]

/-- A copy needs to read its source, and the policy there not to forbid it. -/
theorem copies_only_what_it_reads (op) (c : Caller) (denied sourceDenied)
    (copy : copies op = true) (h : permits op c denied sourceDenied = true) :
    c.source = true ∧ sourceDenied = false := by
  simp_all [permits]

/-- A denial by the bucket's policy wins, whoever asks. -/
theorem denial_wins (op) (c : Caller) (sourceDenied) (other : onPolicy op = false) :
    permits op c true sourceDenied = false := by
  simp [permits, other]

/-- A session does only what the policies of its role allow. -/
theorem role_has_to_allow (op) (source denied sourceDenied) :
    permits op (.Role false source) denied sourceDenied = false := by
  simp [permits, Caller.target]

/-- A higher level allows no less. -/
theorem levels_are_ordered (op) (a b source source' : Level) (denied sourceDenied)
    (hb : a.rank ≤ b.rank) (hs : source.rank ≤ source'.rank)
    (h : permits op (.Key a source) denied sourceDenied = true) :
    permits op (.Key b source') denied sourceDenied = true := by
  simp only [permits, Caller.target, Caller.source, Bool.and_eq_true, Bool.or_eq_true,
    decide_eq_true_eq] at *
  obtain ⟨⟨h1, h2⟩, h3⟩ := h
  exact ⟨⟨Nat.le_trans h1 hb, h2⟩, h3.imp id fun ⟨h, d⟩ => ⟨Nat.le_trans h hs, d⟩⟩

/-- The rules forbid nothing without a reason: an administrator may do
everything that no policy denies. -/
theorem admin_may (op) : permits op (.Key .Admin .Admin) false false = true := by
  cases op <;> decide

/-- What a key has for a bucket it has by name or for all buckets. -/
theorem level_is_granted (named all : Option Level) (l : Level) (h : level named all = l)
    (some_level : l ≠ .None) : named = some l ∨ all = some l := by
  subst h
  rcases named with _ | (_ | _ | _ | _) <;> rcases all with _ | (_ | _ | _ | _) <;>
    simp_all [level, Level.max, Level.rank]

theorem no_grant_no_level : level none none = .None := by decide

/-- Requests by GET and HEAD change nothing, whoever sends them. -/
theorem get_and_head_are_safe (s : Shape) (h : s.method = .Get ∨ s.method = .Head) :
    writes (operation s) = false ∧
      (operation s = .CreateBucket → False) ∧ (operation s = .DeleteBucket → False) := by
  rcases h with h | h <;> simp only [operation, h] <;>
    (repeat' split) <;> simp [writes]

/-- Of a request to delete many objects those are deleted that may be. -/
def deleted (keys : List String) (c : String → Caller) (denied : String → Bool) : List String :=
  keys.filter fun k => permits .DeleteObject (c k) (denied k) false

theorem deletes_only_permitted (keys c denied k) (h : k ∈ deleted keys c denied) :
    permits .DeleteObject (c k) (denied k) false = true := by
  simp_all [deleted]

/-- The buckets that a list shows to a key. -/
def shown (buckets : List String) (levelOf : String → Level) : List String :=
  buckets.filter fun b => decide (Level.Read.rank ≤ (levelOf b).rank)

theorem shows_only_granted (buckets levelOf b) (h : b ∈ shown buckets levelOf) :
    levelOf b ≠ .None := by
  intro none
  simp [shown, none, Level.rank] at h

/-! ## Time -/

/-- A signature counts for a limited time: of a presigned URL for as long as it
says and at most a week, and else for a quarter of an hour. -/
theorem old_signatures_do_not_count (signedAt now : Int) (expires : Option Int)
    (h : inTime signedAt now expires = true) :
    now - signedAt ≤ (expires.getD skew) ∧ now - signedAt ≤ maxExpires := by
  cases expires <;>
    simp only [inTime, Bool.and_eq_true, decide_eq_true_eq] at h <;>
    simp only [skew, maxExpires, Option.getD] at h ⊢ <;> omega

theorem signatures_are_not_from_the_future (signedAt now : Int) (expires : Option Int)
    (h : inTime signedAt now expires = true) : signedAt - now ≤ skew := by
  cases expires <;>
    simp only [inTime, Bool.and_eq_true, decide_eq_true_eq] at h <;>
    simp only [skew, maxExpires] at h ⊢ <;> omega

/-! ## What is signed

Whoever has a signed request, such as a presigned URL, cannot give it another
meaning: two requests that are the same in what is signed, and are not refused,
are the same operation, and have the same `x-amz-` headers. -/

structure Request where
  method : Method
  target : Target
  /-- The flags of the query, by name. -/
  query : String → Bool
  headers : List (String × String)
  signedNames : List String

def Request.signedPart (r : Request) : Method × Target × (String → Bool) × List String ×
    List (String × String) :=
  (r.method, r.target, r.query, r.signedNames, r.headers.filter (·.1 ∈ r.signedNames))

/-- Whether the gateway goes on with it: `is_covered` for every header. -/
def Request.covered (r : Request) : Prop :=
  ∀ h ∈ r.headers, isCovered h.1 (h.1 ∈ r.signedNames) = true

def copySource : String := "x-amz-copy-source"

def Request.shape (r : Request) : Shape where
  method := r.method
  target := r.target
  policy := r.query "policy"
  acl := r.query "acl"
  cors := r.query "cors"
  delete := r.query "delete"
  uploads := r.query "uploads"
  tagging := r.query "tagging"
  attributes := r.query "attributes"
  uploadId := r.query "uploadId"
  partNumber := r.query "partNumber"
  copySource := r.headers.any (·.1 = copySource)

theorem amz_headers_are_signed (r r' : Request) (same : r.signedPart = r'.signedPart)
    (ok : r.covered) (h : String × String) (there : h ∈ r.headers)
    (amz : isAmz h.1 = true) (here : coveredElsewhere h.1 = false) :
    h ∈ r'.headers := by
  have signed : h.1 ∈ r.signedNames := by
    have := ok h there
    simpa [isCovered, amz, here] using this
  simp only [Request.signedPart, Prod.mk.injEq] at same
  have : h ∈ r.headers.filter (·.1 ∈ r.signedNames) := by simp [there, signed]
  rw [same.2.2.2.2] at this
  exact (List.mem_filter.mp this).1

theorem a_signature_is_for_one_operation (r r' : Request)
    (same : r.signedPart = r'.signedPart) (ok : r.covered) (ok' : r'.covered) :
    operation r.shape = operation r'.shape := by
  have copy : r.headers.any (·.1 = copySource) = r'.headers.any (·.1 = copySource) := by
    have amz : isAmz copySource = true := by decide
    have here : coveredElsewhere copySource = false := by decide
    rw [Bool.eq_iff_iff]
    simp only [List.any_eq_true, decide_eq_true_eq]
    constructor
    · rintro ⟨h, there, name⟩
      exact ⟨h, amz_headers_are_signed r r' same ok h there (name ▸ amz) (name ▸ here), name⟩
    · rintro ⟨h, there, name⟩
      exact ⟨h, amz_headers_are_signed r' r same.symm ok' h there (name ▸ amz) (name ▸ here), name⟩
  simp only [Request.signedPart, Prod.mk.injEq] at same
  obtain ⟨m, t, q, _, _⟩ := same
  simp only [Request.shape, m, t, q, copy]

/-- Without `covered` this is wrong: a presigned URL to put an object becomes one
that copies any object that its maker can read. -/
theorem without_covered_it_is_not :
    ∃ r r' : Request, r.signedPart = r'.signedPart ∧
      operation r.shape = .PutObject ∧ operation r'.shape = .CopyObject := by
  let put : Request := ⟨.Put, .Object, fun _ => false, [("host", "h")], ["host"]⟩
  refine ⟨put, { put with headers := put.headers ++ [(copySource, "/private/x")] }, ?_, ?_, ?_⟩
  · simp [Request.signedPart, put, copySource]
  · decide
  · decide

/-! ## Authentication

A request names an access key, and may have a session token, which has a secret
of its own. Keys for signing are derived from the secret and the date and kept
in a cache. `resolve` says which secret and who it is. -/

section Authentication
variable {Id Token Secret Date Key Msg Sig Who : Type}
variable [DecidableEq Id] [DecidableEq Secret] [DecidableEq Date] [DecidableEq Sig]

structure Signed (Id Token Date Msg Sig : Type) where
  id : Id
  token : Option Token
  date : Date
  msg : Msg
  sig : Sig

/-- What is given: the keys and tokens, and the two uses of HMAC. -/
structure World (Id Token Secret Date Key Msg Sig Who : Type) where
  resolve : Id → Option Token → Option (Secret × Who)
  derive : Secret → Date → Key
  sign : Key → Msg → Sig

/-- One request, with a cache by `name`: the new cache, and who it is from. -/
def authenticate {Name : Type} [DecidableEq Name]
    (w : World Id Token Secret Date Key Msg Sig Who) (name : Id → Secret → Name)
    (cache : List ((Name × Date) × Key)) (r : Signed Id Token Date Msg Sig) :
    List ((Name × Date) × Key) × Option Who :=
  match w.resolve r.id r.token with
  | none => (cache, none)
  | some (secret, who) =>
    match cache.lookup (name r.id secret, r.date) with
    | some key => (cache, if w.sign key r.msg = r.sig then some who else none)
    | none =>
      (((name r.id secret, r.date), w.derive secret r.date) :: cache,
        if w.sign (w.derive secret r.date) r.msg = r.sig then some who else none)

/-- The cache after some requests. -/
def after {Name : Type} [DecidableEq Name]
    (w : World Id Token Secret Date Key Msg Sig Who) (name : Id → Secret → Name)
    (rs : List (Signed Id Token Date Msg Sig)) : List ((Name × Date) × Key) :=
  rs.foldl (fun cache r => (authenticate w name cache r).1) []

/-- The name in the code: the secret itself. -/
def bySecret (_ : Id) (secret : Secret) : Secret := secret

private def Right (w : World Id Token Secret Date Key Msg Sig Who)
    (cache : List ((Secret × Date) × Key)) : Prop :=
  ∀ s d k, cache.lookup (s, d) = some k → k = w.derive s d

omit [DecidableEq Id] in
private theorem right_step (w : World Id Token Secret Date Key Msg Sig Who)
    (cache : List ((Secret × Date) × Key)) (right : Right w cache)
    (r : Signed Id Token Date Msg Sig) : Right w (authenticate w bySecret cache r).1 := by
  unfold authenticate
  split
  · exact right
  · split
    · exact right
    · intro s d k h
      simp only [List.lookup_cons, bySecret] at h
      split at h
      · rename_i eq
        have eq := LawfulBEq.eq_of_beq eq
        simp only [Prod.mk.injEq] at eq
        simp only [Option.some.injEq] at h
        rw [← h, eq.1, eq.2]
      · exact right s d k h

omit [DecidableEq Id] in
private theorem right_after (w : World Id Token Secret Date Key Msg Sig Who)
    (rs : List (Signed Id Token Date Msg Sig)) : Right w (after w bySecret rs) := by
  unfold after
  suffices ∀ cache, Right w cache →
      Right w (rs.foldl (fun cache r => (authenticate w bySecret cache r).1) cache) from
    this [] (by intro s d k h; simp at h)
  induction rs with
  | nil => exact fun _ right => right
  | cons r rs ih => exact fun cache right => ih _ (right_step w cache right r)

omit [DecidableEq Id] in
/-- Whatever requests came before: a request is taken for one of `who` exactly if
what it names is a secret of `who`, and the signature is the one that this
secret gives. -/
theorem authentic (w : World Id Token Secret Date Key Msg Sig Who)
    (before : List (Signed Id Token Date Msg Sig)) (r : Signed Id Token Date Msg Sig)
    (who : Who) :
    (authenticate w bySecret (after w bySecret before) r).2 = some who ↔
      ∃ secret, w.resolve r.id r.token = some (secret, who) ∧
        r.sig = w.sign (w.derive secret r.date) r.msg := by
  have right := right_after w before
  unfold authenticate
  split
  · rename_i h; simp [h]
  · rename_i secret who' h
    have key : ∀ k, k = w.derive secret r.date →
        ((if w.sign k r.msg = r.sig then some who' else none) = some who ↔
          ∃ s, w.resolve r.id r.token = some (s, who) ∧ r.sig = w.sign (w.derive s r.date) r.msg) := by
      rintro k rfl
      rw [h]
      constructor
      · intro taken
        split at taken
        · rename_i sig
          cases taken
          exact ⟨secret, rfl, sig.symm⟩
        · cases taken
      · rintro ⟨s, same, sig⟩
        cases same
        simp [sig]
    split
    · rename_i k hit
      exact key k (right _ _ _ hit)
    · exact key _ rfl

end Authentication

/-- With a cache by the access key's id this is wrong: with a session of one's
own, whose secret one knows, one request under the id of another key leaves a key
in the cache with which the next one, without the token, is taken for the
other's. -/
theorem a_cache_by_id_is_not_authentic :
    ∃ (w : World String String Nat Unit Nat Nat Nat String)
      (before : List (Signed String String Unit Nat Nat)) (r : Signed String String Unit Nat Nat),
      (authenticate w (fun id _ => id) (after w (fun id _ => id) before) r).2 = some "admin" ∧
      ¬ ∃ secret, w.resolve r.id r.token = some (secret, "admin") ∧
          r.sig = w.sign (w.derive secret r.date) r.msg := by
  -- The administrator's secret is 1, that of the session 2.
  let w : World String String Nat Unit Nat Nat Nat String :=
    { resolve := fun id token => match id, token with
        | _, some "mine" => some (2, "guest")
        | "root", none => some (1, "admin")
        | _, _ => none
      derive := fun secret _ => secret
      sign := fun key msg => key * 1000 + msg }
  refine ⟨w, [⟨"root", some "mine", (), 5, 2005⟩], ⟨"root", none, (), 7, 2007⟩, by decide, ?_⟩
  rintro ⟨secret, h, sig⟩
  simp only [w, Option.some.injEq, Prod.mk.injEq] at h sig
  omega

/-! ## Both together -/

/-- What the gateway does with a request: the operation that it runs, if any. -/
def gateway (who : Option Caller) (r : Request) (signedAt now : Int) (expires : Option Int)
    (denied sourceDenied : Bool) : Option Operation :=
  match who with
  | none => none
  | some caller =>
    if inTime signedAt now expires = false then none
    else if r.headers.any (fun h => !isCovered h.1 (h.1 ∈ r.signedNames)) then none
    else if permits (operation r.shape) caller denied sourceDenied then some (operation r.shape)
    else none

/-- It runs an operation only for somebody whom it knows, in time, with all that
matters signed, and only the one that is permitted. -/
theorem runs_only_what_is_authorized (who r signedAt now expires denied sourceDenied op)
    (h : gateway who r signedAt now expires denied sourceDenied = some op) :
    ∃ caller, who = some caller ∧ inTime signedAt now expires = true ∧ r.covered ∧
      op = operation r.shape ∧ permits op caller denied sourceDenied = true := by
  unfold gateway at h
  split at h
  · simp at h
  · rename_i caller
    split at h
    · simp at h
    · rename_i time
      split at h
      · simp at h
      · rename_i cover
        split at h
        · rename_i may
          simp only [Option.some.injEq] at h
          refine ⟨caller, rfl, by simpa using time, ?_, h.symm, h ▸ may⟩
          intro x hx
          simp only [List.any_eq_true, not_exists, not_and] at cover
          have := cover x hx
          simpa using this
        · simp at h

end Auth

/-! What the theorems rest on: `check.sh` refuses `sorryAx`, and axioms other than
the three of Lean's own logic. -/
open Auth in
section
#print axioms effects_are_complete
#print axioms no_level_no_effect
#print axioms read_changes_nothing
#print axioms write_does_not_configure
#print axioms copies_only_what_it_reads
#print axioms denial_wins
#print axioms role_has_to_allow
#print axioms levels_are_ordered
#print axioms admin_may
#print axioms level_is_granted
#print axioms no_grant_no_level
#print axioms get_and_head_are_safe
#print axioms deletes_only_permitted
#print axioms shows_only_granted
#print axioms old_signatures_do_not_count
#print axioms signatures_are_not_from_the_future
#print axioms amz_headers_are_signed
#print axioms a_signature_is_for_one_operation
#print axioms without_covered_it_is_not
#print axioms authentic
#print axioms a_cache_by_id_is_not_authentic
#print axioms runs_only_what_is_authorized
end

/-! ## The table for the comparison with decide.rs -/
open Auth

def last {α} [Repr α] (a : α) : String := ((toString (repr a)).splitOn ".").getLast!
def bit (b : Bool) : String := if b then "1" else "0"

def table : Array String := Id.run do
  let mut out := #[]
  let mut ops : Array Operation := #[]
  let bools := [false, true]
  let levels := [Level.None, .Read, .Write, .Admin]
  for m in [Method.Get, .Put, .Post, .Delete, .Head, .Other] do
    for t in [Target.Root, .Bucket, .Object] do
      for flags in [0:1024] do
        let on := fun i => flags.testBit i
        let op := operation ⟨m, t, on 0, on 1, on 2, on 3, on 4, on 5, on 6, on 7, on 8, on 9⟩
        out := out.push s!"op {last m} {last t} {flags} {last op}"
        if !ops.contains op then ops := ops.push op
  for op in ops do
    let keys := levels.flatMap fun b => levels.map fun s => Caller.Key b s
    let roles := bools.flatMap fun t => bools.map fun s => Caller.Role t s
    let mut line := s!"may {last op} "
    for c in keys ++ roles do
      for d in bools do
        for s in bools do
          line := line ++ bit (permits op c d s)
    out := out.push line
  let grants := none :: levels.map some
  for named in grants do
    for all in grants do
      out := out.push s!"level {last (level named all)}"
  let now : Int := 10000000
  for expires in [none, some (-1), some 0, some 1, some 604800, some 604801] do
    for b in [(-900 : Int), 0, 1, 900, 604800, 604801] do
      for ago in [b - 1, b, b + 1] do
        out := out.push s!"time {ago} {expires.getD (-2)} {bit (inTime (now - ago) now expires)}"
  for h in ["host", "x-amz-date", "x-amz-content-sha256", "x-amz-security-token",
      "x-amz-copy-source", "x-amz-", "x-am", "range"] do
    out := out.push s!"header {h} {bit (isCovered h false)}{bit (isCovered h true)}"
  return out

def main (args : List String) : IO Unit :=
  IO.FS.writeFile args.head! (String.join (table.toList.map (· ++ "\n")))
