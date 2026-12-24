/-
How the policies of roles and buckets are evaluated: which names a pattern
stands for, and what the statements that apply say together.

`glob` and `verdict` are those of dfs/common/src/auth/pattern.rs, whose test
compares its answers with the table of `main`. For `verdict` these are all the
steps of the fold that it is (`verdict_is_a_fold`), and so its answers for every
list. The code of `glob` there is another (a loop, for its worst case): that it
gives the same for every pattern and text is proved by Verus (Unbounded.lean).

Not modelled: the parsing of the policies, which refuses what it does not know,
and their principals and conditions.
-/
namespace Policy

/-- Whether a pattern, with `*` for any text and `?` for any character, stands
for a text. -/
def glob : List Char → List Char → Bool
  | [], t => t.isEmpty
  | p :: ps, [] => p = '*' && glob ps []
  | p :: ps, c :: ts =>
    if p = '*' then glob ps (c :: ts) || glob (p :: ps) ts
    else (p = '?' || p = c) && glob ps ts
termination_by p t => p.length + t.length

/-- What patterns mean, said without a search. -/
inductive Fits : List Char → List Char → Prop
  | nil : Fits [] []
  | any (s : List Char) {ps t} : Fits ps t → Fits ('*' :: ps) (s ++ t)
  | one {c ps t} : Fits ps t → Fits ('?' :: ps) (c :: t)
  | same {c ps t} : c ≠ '*' → Fits ps t → Fits (c :: ps) (c :: t)

private theorem glob_sound (p t : List Char) (h : glob p t = true) : Fits p t := by
  fun_induction glob p t with
  | case1 t => cases t with
    | nil => exact .nil
    | cons => simp at h
  | case2 p ps ih =>
    simp only [Bool.and_eq_true, decide_eq_true_eq] at h
    obtain ⟨rfl, h⟩ := h
    exact .any [] (ih h)
  | case3 ps c ts ih₁ ih₂ =>
    simp only [Bool.or_eq_true] at h
    rcases h with h | h
    · exact .any [] (ih₁ h)
    · generalize hq : ('*' :: ps) = q at *
      cases ih₂ h with
      | any s h' => cases hq; exact .any (c :: s) h'
      | nil => cases hq
      | one => cases hq
      | same hne => cases hq; exact absurd rfl hne
  | case4 p ps c ts hp ih =>
    simp only [Bool.and_eq_true, Bool.or_eq_true, decide_eq_true_eq] at h
    obtain ⟨rfl | rfl, h⟩ := h
    · exact .one (ih h)
    · exact .same hp (ih h)

private theorem glob_any (ps t : List Char) (h : glob ps t = true) :
    ∀ s, glob ('*' :: ps) (s ++ t) = true := by
  intro s
  induction s with
  | nil => cases t <;> simp [glob, h]
  | cons c s ih => simp [glob, ih]

private theorem glob_complete (p t : List Char) (h : Fits p t) : glob p t = true := by
  induction h with
  | nil => simp [glob]
  | any s _ ih => exact glob_any _ _ ih s
  | one _ ih => simp [glob, ih]
  | same hne _ ih => simp [glob, hne, ih]

/-- The search finds a pattern to fit exactly if it does. -/
theorem glob_is_fits (p t : List Char) : glob p t = true ↔ Fits p t :=
  ⟨glob_sound p t, glob_complete p t⟩

def Plain (p : List Char) : Prop := ∀ c ∈ p, c ≠ '*' ∧ c ≠ '?'

/-- A name stands only for itself, whatever other characters it has. -/
theorem a_name_is_itself (p t : List Char) (hp : Plain p) : glob p t = true ↔ p = t := by
  induction p generalizing t with
  | nil => cases t <;> simp [glob]
  | cons c p ih =>
    have hc := hp c (by simp)
    have ih := fun t => ih t (fun x hx => hp x (by simp [hx]))
    cases t with
    | nil => simp [glob, hc.1]
    | cons d t => simp [glob, hc.1, hc.2, ih]

/-- `bucket/*` stands for all the objects of the bucket, and for no others:
whatever characters their keys have. -/
theorem a_prefix_is_a_prefix (p t : List Char) (hp : Plain p) :
    glob (p ++ ['*']) t = true ↔ p <+: t := by
  induction p generalizing t with
  | nil =>
    have := glob_any [] [] (by simp [glob]) t
    simpa using this
  | cons c p ih =>
    have hc := hp c (by simp)
    have ih := fun t => ih t (fun x hx => hp x (by simp [hx]))
    cases t with
    | nil => simp [glob, hc.1]
    | cons d t => simp [glob, hc.1, hc.2, ih, List.cons_prefix_cons]

inductive Effect | Allow | Deny
  deriving Repr, DecidableEq
inductive Verdict | None | Allowed | Denied
  deriving Repr, DecidableEq

/-- What the statements that apply to a request say together. -/
def verdict : List Effect → Verdict
  | [] => .None
  | .Deny :: _ => .Denied
  | .Allow :: rest => if verdict rest = .Denied then .Denied else .Allowed

/-- What it is with one more statement that applies. -/
def Verdict.with : Verdict → Effect → Verdict
  | .Denied, _ | _, .Deny => .Denied
  | _, .Allow => .Allowed

/-- The code goes through the statements once. -/
theorem verdict_is_a_fold (l : List Effect) : l.foldl Verdict.with .None = verdict l := by
  have denied : ∀ l : List Effect, l.foldl Verdict.with .Denied = .Denied := by
    intro l; induction l with
    | nil => rfl
    | cons e l ih => cases e <;> simpa [Verdict.with] using ih
  have allowed : ∀ l : List Effect,
      l.foldl Verdict.with .Allowed = if verdict l = .Denied then .Denied else .Allowed := by
    intro l; induction l with
    | nil => rfl
    | cons e l ih => cases e <;> simp [Verdict.with, verdict, ih, denied]
  cases l with
  | nil => rfl
  | cons e l => cases e <;> simp [Verdict.with, verdict, allowed, denied]

/-- One denial is enough, wherever it stands. -/
theorem a_denial_wins (l : List Effect) : verdict l = .Denied ↔ .Deny ∈ l := by
  induction l with
  | nil => simp [verdict]
  | cons e l ih => cases e <;> simp [verdict, ← ih]

/-- Nothing is allowed that no statement allows. -/
theorem allowed_by_some (l : List Effect) :
    verdict l = .Allowed ↔ .Allow ∈ l ∧ .Deny ∉ l := by
  have h := a_denial_wins l
  cases l with
  | nil => simp [verdict]
  | cons e l => cases e with
    | Deny => simp [verdict]
    | Allow =>
      have h' := a_denial_wins l
      by_cases hd : verdict l = .Denied <;> simp_all [verdict]

/-- The order of the statements does not matter. -/
theorem order_does_not_matter (l l' : List Effect) (h : l.Perm l') : verdict l = verdict l' := by
  have hd := (a_denial_wins l).trans (h.mem_iff.trans (a_denial_wins l').symm)
  have ha : verdict l = .Allowed ↔ verdict l' = .Allowed := by
    rw [allowed_by_some, allowed_by_some, h.mem_iff, h.mem_iff]
  cases hl : verdict l <;> cases hl' : verdict l' <;> simp_all

end Policy

/-! What the theorems rest on (see Auth.lean). -/
open Policy in
section
#print axioms glob_is_fits
#print axioms a_name_is_itself
#print axioms a_prefix_is_a_prefix
#print axioms verdict_is_a_fold
#print axioms a_denial_wins
#print axioms allowed_by_some
#print axioms order_does_not_matter
end

/-! ## The table -/
open Policy

/-- All lists of up to `n` of `items`, the short ones first. -/
def lists {α : Type} (items : List α) : Nat → List (List α)
  | 0 => [[]]
  | n + 1 =>
    let shorter := lists items n
    shorter ++ (shorter.filter (·.length = n)).flatMap fun l => items.map (l ++ [·])

def bit (b : Bool) : String := if b then "1" else "0"

def name : Effect → String | .Allow => "A" | .Deny => "D"
def said : Verdict → String | .None => "none" | .Allowed => "allowed" | .Denied => "denied"

def table : List String :=
  let texts := lists ['a', 'b', '\n'] 4
  let patterns := lists ['a', 'b', '*', '?'] 4
  patterns.map (fun p =>
    s!"glob {String.ofList p} {String.join (texts.map fun t => bit (glob p t))}")
  ++ ([Verdict.None, .Allowed, .Denied].flatMap fun v => [Effect.Allow, .Deny].map fun e =>
    s!"with {said v} {name e} {said (v.with e)}")
  ++ (lists [Effect.Allow, Effect.Deny] 4).map fun l =>
    s!"verdict {String.join (l.map name)} {said (verdict l)}"

def main (args : List String) : IO Unit :=
  IO.FS.writeFile args.head! (String.join (table.map (· ++ "\n")))
