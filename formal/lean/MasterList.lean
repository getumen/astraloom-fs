/-
How ChunkServers and clients find the Masters (docs/finding_masters.md): the
decisions, for lists of any length and any number of messages. Who asks whom,
and that everybody learns the list in the end, is in formal/tla/MasterList.tla.
-/

namespace MasterList

/-! ## The list that the metadata has -/

abbrev Id := Nat
abbrev Address := String

/-- What the metadata has about a Master. It stays when the Master is
forgotten; only `listed` changes. -/
structure Record where
  disk : Nat
  address : Address
  listed : Bool
deriving DecidableEq

structure Metadata where
  number : Nat
  records : Id → Option Record

/-- What readers see of it. -/
def shown (r : Option Record) : Option Address :=
  r.bind fun r => if r.listed then some r.address else none

def Metadata.list (m : Metadata) : Id → Option Address := fun id => shown (m.records id)

inductive Write where
  /-- Master `id` writes itself in, from the disk and the address it has. -/
  | alive (id : Id) (disk : Nat) (address : Address)
  /-- An operator has the cluster forget Master `id`; `silent`: it has not
  written itself in for as long as it takes to count as dead. -/
  | forget (id : Id) (silent : Bool)

def Metadata.put (m : Metadata) (id : Id) (r : Record) : Metadata where
  number := if shown (some r) = m.list id then m.number else m.number + 1
  records := fun i => if i = id then some r else m.records i

/-- The metadata after a write, and whether the write is accepted. -/
def Metadata.write (m : Metadata) : Write → Metadata × Bool
  | .alive id disk address =>
    match m.records id with
    | some r => if r.disk = disk then (m.put id ⟨disk, address, true⟩, true) else (m, false)
    | none => (m.put id ⟨disk, address, true⟩, true)
  | .forget id silent =>
    match m.records id with
    | some r => if silent then (m.put id { r with listed := false }, true) else (m, false)
    | none => (m, false)

def Metadata.writes (m : Metadata) (ws : List Write) : Metadata :=
  ws.foldl (fun m w => (m.write w).1) m

theorem put_list (m : Metadata) (id : Id) (r : Record) :
    (m.put id r).list = fun i => if i = id then shown (some r) else m.list i := by
  funext i
  by_cases h : i = id <;> simp [Metadata.list, Metadata.put, h]

theorem put_number (m : Metadata) (id : Id) (r : Record) :
    ((m.put id r).number = m.number ∧ (m.put id r).list = m.list) ∨
      ((m.put id r).number = m.number + 1 ∧ (m.put id r).list ≠ m.list) := by
  by_cases h : shown (some r) = m.list id
  · left
    refine ⟨by simp [Metadata.put, h], ?_⟩
    rw [put_list]
    funext i
    by_cases hi : i = id
    · simp [hi, h]
    · simp [hi]
  · right
    refine ⟨by simp [Metadata.put, h], fun same => h ?_⟩
    have := congrFun same id
    rw [put_list] at this
    simpa using this

/-- The number rises exactly when the list changes. -/
theorem number_rises_with_the_list (m : Metadata) (w : Write) :
    ((m.write w).1.number = m.number ∧ (m.write w).1.list = m.list) ∨
      ((m.write w).1.number = m.number + 1 ∧ (m.write w).1.list ≠ m.list) := by
  cases w <;> simp only [Metadata.write] <;> split <;> (try split) <;>
    first
      | exact put_number _ _ _
      | exact Or.inl ⟨rfl, rfl⟩

theorem number_never_falls (m : Metadata) (ws : List Write) :
    m.number ≤ (m.writes ws).number := by
  induction ws generalizing m with
  | nil => exact Nat.le_refl _
  | cons w ws ih =>
    have := ih (m.write w).1
    simp only [Metadata.writes, List.foldl_cons] at this ⊢
    rcases number_rises_with_the_list m w with h | h <;> omega

/-- Two lists that the metadata has had with the same number are the same. -/
theorem one_list_per_number (m : Metadata) (ws : List Write)
    (same : (m.writes ws).number = m.number) : (m.writes ws).list = m.list := by
  induction ws generalizing m with
  | nil => rfl
  | cons w ws ih =>
    have up := number_never_falls (m.write w).1 ws
    simp only [Metadata.writes, List.foldl_cons] at same up ⊢
    rcases number_rises_with_the_list m w with h | h
    · rw [← h.2]
      exact ih _ (by simp only [Metadata.writes]; omega)
    · omega

theorem write_keeps_disk (m : Metadata) (w : Write) (id : Id) (r : Record)
    (h : m.records id = some r) :
    ∃ r', (m.write w).1.records id = some r' ∧ r'.disk = r.disk := by
  cases w with
  | alive i disk address =>
    by_cases hi : id = i
    · subst hi
      by_cases hd : r.disk = disk <;> simp [Metadata.write, Metadata.put, h, hd]
    · cases hr : m.records i with
      | none => simp [Metadata.write, Metadata.put, hr, hi, h]
      | some q => by_cases hd : q.disk = disk <;> simp [Metadata.write, Metadata.put, hr, hd, hi, h]
  | forget i silent =>
    by_cases hi : id = i
    · subst hi
      cases silent <;> simp [Metadata.write, Metadata.put, h]
    · cases hr : m.records i with
      | none => simp [Metadata.write, hr, h]
      | some q => cases silent <;> simp [Metadata.write, Metadata.put, hr, hi, h]

/-- An id belongs to one disk for ever, whatever is written, also if its Master
is forgotten in between: with another disk it is refused. -/
theorem an_id_has_one_disk (m : Metadata) (ws : List Write) (id : Id) (r : Record)
    (disk : Nat) (address : Address) (h : m.records id = some r) (other : disk ≠ r.disk) :
    ((m.writes ws).write (.alive id disk address)).2 = false := by
  have kept : ∃ r', (m.writes ws).records id = some r' ∧ r'.disk = r.disk := by
    clear other
    induction ws generalizing m r with
    | nil => exact ⟨r, h, rfl⟩
    | cons w ws ih =>
      obtain ⟨r1, h1, d1⟩ := write_keeps_disk m w id r h
      obtain ⟨r2, h2, d2⟩ := ih (m.write w).1 r1 h1
      exact ⟨r2, h2, d2.trans d1⟩
  obtain ⟨r', h', d'⟩ := kept
  have : ¬ r'.disk = disk := fun e => other (e.symm.trans d')
  simp [Metadata.write, h', this]

/-- A Master that is accepted is in the list, also after it was forgotten. -/
theorem accepted_is_listed (m : Metadata) (id : Id) (disk : Nat) (address : Address)
    (h : (m.write (.alive id disk address)).2 = true) :
    (m.write (.alive id disk address)).1.list id = some address := by
  cases hr : m.records id with
  | none => simp [Metadata.write, hr, put_list, shown]
  | some r =>
    by_cases hd : r.disk = disk
    · simp [Metadata.write, hr, hd, put_list, shown]
    · simp [Metadata.write, hr, hd] at h

/-- A Master that has been heard of lately cannot be forgotten. -/
theorem only_silent_ones_are_forgotten (m : Metadata) (id : Id) :
    (m.write (.forget id false)).1 = m := by
  cases hr : m.records id <;> simp [Metadata.write, hr]

/-- A write about one Master changes nothing for the others. -/
theorem others_stay (m : Metadata) (id other : Id) (h : other ≠ id) (disk : Nat)
    (address : Address) (silent : Bool) :
    (m.write (.alive id disk address)).1.list other = m.list other ∧
      (m.write (.forget id silent)).1.list other = m.list other := by
  cases hr : m.records id with
  | none => simp [Metadata.write, hr, put_list, h]
  | some r =>
    constructor
    · by_cases hd : r.disk = disk <;> simp [Metadata.write, hr, hd, put_list, h]
    · cases silent <;> simp [Metadata.write, hr, put_list, h]

/-! ## What a reader takes -/

/-- A list as a Master sends it. `L` is what is in it. -/
structure View (L : Type) where
  cluster : Nat
  number : Nat
  list : L

variable {L : Type}

/-- What a reader has after it hears `heard`. -/
def adopt : Option (View L) → View L → Option (View L)
  | none, heard => some heard
  | some held, heard =>
    if heard.cluster = held.cluster ∧ held.number < heard.number then some heard else some held

def hear (held : Option (View L)) (views : List (View L)) : Option (View L) :=
  views.foldl adopt held

/-- A reader stays with the cluster it has first heard of. -/
theorem stays_in_its_cluster (held : View L) (views : List (View L)) :
    ∃ now, hear (some held) views = some now ∧ now.cluster = held.cluster ∧
      held.number ≤ now.number := by
  induction views generalizing held with
  | nil => exact ⟨held, rfl, rfl, Nat.le_refl _⟩
  | cons v vs ih =>
    simp only [hear, List.foldl_cons, adopt]
    split
    · rename_i h
      obtain ⟨now, e, c, n⟩ := ih v
      exact ⟨now, e, c.trans h.1, by omega⟩
    · exact ih held

/-- What it has is what it had, or something that it heard. -/
theorem makes_nothing_up (held : View L) (views : List (View L)) (now : View L)
    (h : hear (some held) views = some now) : now = held ∨ now ∈ views := by
  induction views generalizing held with
  | nil => left; simpa [hear] using h.symm
  | cons v vs ih =>
    simp only [hear, List.foldl_cons, adopt] at h
    split at h
    · rcases ih v h with e | e <;> simp [e]
    · rcases ih held h with e | e <;> simp [e]

/-- It is not behind anything that it has heard from its cluster. -/
theorem is_not_behind (held : View L) (views : List (View L)) (now v : View L)
    (h : hear (some held) views = some now) (mem : v ∈ views)
    (own : v.cluster = held.cluster) : v.number ≤ now.number := by
  induction views generalizing held with
  | nil => cases mem
  | cons w ws ih =>
    simp only [hear, List.foldl_cons, adopt] at h
    split at h
    · rename_i taken
      rcases List.mem_cons.mp mem with e | e
      · subst e
        obtain ⟨n, e, _, le⟩ := stays_in_its_cluster v ws
        have : n = now := Option.some.inj (e.symm.trans h)
        exact this ▸ le
      · exact ih w h e (own.trans taken.1.symm)
    · rename_i kept
      rcases List.mem_cons.mp mem with e | e
      · subst e
        obtain ⟨n, e, _, le⟩ := stays_in_its_cluster held ws
        have : n = now := Option.some.inj (e.symm.trans h)
        subst this
        have : ¬ held.number < v.number := fun lt => kept ⟨own, lt⟩
        omega
      · exact ih held h e own

/-- What other clusters say changes nothing, wherever it comes in between. -/
theorem other_clusters_change_nothing (held : View L) (views : List (View L)) :
    hear (some held) views =
      hear (some held) (views.filter fun v => v.cluster = held.cluster) := by
  induction views generalizing held with
  | nil => rfl
  | cons v vs ih =>
    by_cases own : v.cluster = held.cluster
    · by_cases newer : held.number < v.number
      · simpa [hear, adopt, own, newer] using ih v
      · simpa [hear, adopt, own, newer] using ih held
    · simpa [hear, adopt, own] using ih held

/-! ## Both together -/

/-- `v` is a list that the metadata of `cluster` had at some time, if `ws` is all
that was ever written, from `m` on. -/
def Had (m : Metadata) (ws : List Write) (cluster : Nat)
    (v : View (Id → Option Address)) : Prop :=
  v.cluster = cluster ∧
    ∃ k, v.number = (m.writes (ws.take k)).number ∧ v.list = (m.writes (ws.take k)).list

private theorem later (m : Metadata) (ws : List Write) (i j : Nat) (h : i ≤ j) :
    ∃ more, m.writes (ws.take j) = (m.writes (ws.take i)).writes more := by
  refine ⟨(ws.take j).drop i, ?_⟩
  have : ws.take j = ws.take i ++ (ws.take j).drop i := by
    have := (List.take_append_drop i (ws.take j)).symm
    rwa [List.take_take, Nat.min_eq_left h] at this
  rw [Metadata.writes, Metadata.writes, Metadata.writes, ← List.foldl_append, ← this]

/-- Two lists of one cluster with the same number are the same. -/
theorem same_number_same_view (m : Metadata) (ws : List Write) (cluster : Nat)
    (a b : View (Id → Option Address)) (ha : Had m ws cluster a) (hb : Had m ws cluster b)
    (same : a.number = b.number) : a = b := by
  obtain ⟨ca, i, na, la⟩ := ha
  obtain ⟨cb, j, nb, lb⟩ := hb
  have lists : a.list = b.list := by
    rcases Nat.le_total i j with h | h
    · obtain ⟨more, e⟩ := later m ws i j h
      rw [e] at nb lb
      rw [la, lb]
      exact (one_list_per_number _ more (by omega)).symm
    · obtain ⟨more, e⟩ := later m ws j i h
      rw [e] at na la
      rw [la, lb]
      exact one_list_per_number _ more (by omega)
  cases a; cases b
  simp_all

/-- A reader that starts with nothing has, of all that it heard, the list with
the highest number: whatever the order, and however often each came. -/
theorem has_the_newest_it_heard (m : Metadata) (ws : List Write) (cluster : Nat)
    (views : List (View (Id → Option Address))) (some_heard : views ≠ [])
    (all : ∀ v ∈ views, Had m ws cluster v) :
    ∃ now ∈ views, hear none views = some now ∧ ∀ v ∈ views, v.number ≤ now.number := by
  cases views with
  | nil => exact absurd rfl some_heard
  | cons v vs =>
    obtain ⟨now, e, c, le⟩ := stays_in_its_cluster v vs
    refine ⟨now, ?_, e, ?_⟩
    · rcases makes_nothing_up v vs now e with h | h <;> simp [h]
    · intro w hw
      rcases List.mem_cons.mp hw with h | h
      · exact h ▸ le
      · exact is_not_behind v vs now w e h
          ((all w hw).1.trans (all v List.mem_cons_self).1.symm)

/-- Two readers that heard the same lists have the same one. -/
theorem same_heard_same_list (m : Metadata) (ws : List Write) (cluster : Nat)
    (one two : List (View (Id → Option Address)))
    (all : ∀ v ∈ one, Had m ws cluster v) (same : ∀ v, v ∈ one ↔ v ∈ two) :
    hear none one = hear none two := by
  by_cases h1 : one = []
  · have h2 : two = [] := List.eq_nil_iff_forall_not_mem.mpr fun v hv => by
      simpa [h1] using (same v).mpr hv
    rw [h1, h2]
  · have h2 : two ≠ [] := fun e => h1 <| List.eq_nil_iff_forall_not_mem.mpr fun v hv => by
      simpa [e] using (same v).mp hv
    have all2 : ∀ v ∈ two, Had m ws cluster v := fun v hv => all v ((same v).mpr hv)
    obtain ⟨a, ma, ea, na⟩ := has_the_newest_it_heard m ws cluster one h1 all
    obtain ⟨b, mb, eb, nb⟩ := has_the_newest_it_heard m ws cluster two h2 all2
    have le1 := nb a ((same a).mp ma)
    have le2 := na b ((same b).mpr mb)
    rw [ea, eb, same_number_same_view m ws cluster a b (all a ma) (all2 b mb) (by omega)]

/-- A reader that has heard the current list has it, whatever else it heard of
this cluster, before or after. -/
theorem who_heard_the_current_list_has_it (m : Metadata) (ws : List Write) (cluster : Nat)
    (views : List (View (Id → Option Address)))
    (all : ∀ v ∈ views, Had m ws cluster v)
    (heard : ⟨cluster, (m.writes ws).number, (m.writes ws).list⟩ ∈ views) :
    hear none views = some ⟨cluster, (m.writes ws).number, (m.writes ws).list⟩ := by
  obtain ⟨now, mem, e, newest⟩ :=
    has_the_newest_it_heard m ws cluster views (List.ne_nil_of_mem heard) all
  have le := newest _ heard
  obtain ⟨_, k, nk, _⟩ := all now mem
  have ge : now.number ≤ (m.writes ws).number := by
    obtain ⟨more, e⟩ := later m ws (min k ws.length) ws.length (Nat.min_le_right _ _)
    have up := number_never_falls (m.writes (ws.take (min k ws.length))) more
    rw [← e, List.take_length] at up
    have : ws.take (min k ws.length) = ws.take k := by
      rw [← List.take_take, List.take_length]
    rw [this] at up
    omega
  rw [e, same_number_same_view m ws cluster now _ (all now mem) (all _ heard)
    (Nat.le_antisymm ge le)]

/-! ## Whom a reader asks -/

/-- Without repetitions; the first of the same ones stays. -/
def once : List Address → List Address
  | [] => []
  | a :: rest => a :: (once rest).filter (· ≠ a)

/-- The addresses to ask: those of the list, then the seeds. -/
def targets (held seeds : List Address) : List Address := once (held ++ seeds)

private theorem mem_once (a : Address) (l : List Address) : a ∈ once l ↔ a ∈ l := by
  induction l with
  | nil => simp [once]
  | cons b rest ih =>
    by_cases h : a = b <;> simp [once, h, ih]

private theorem nodup_once (l : List Address) : (once l).Nodup := by
  induction l with
  | nil => simp [once]
  | cons b rest ih =>
    simp only [once, List.nodup_cons]
    exact ⟨by simp, ih.filter _⟩

/-- All of the list and all seeds are asked, and nobody else. -/
theorem asks_all (a : Address) (held seeds : List Address) :
    a ∈ targets held seeds ↔ a ∈ held ∨ a ∈ seeds := by
  simp [targets, mem_once]

/-- Nobody is asked twice, also if two Masters of the list, or a seed and one of
the list, have the same address. -/
theorem asks_nobody_twice (held seeds : List Address) : (targets held seeds).Nodup :=
  nodup_once _

private theorem once_append (l r : List Address) :
    once (l ++ r) = once l ++ (once r).filter (· ∉ l) := by
  induction l with
  | nil => exact (List.filter_eq_self.mpr (by simp)).symm
  | cons b rest ih =>
    simp only [List.cons_append, once, ih, List.filter_append, List.filter_filter]
    congr 2
    apply List.filter_congr
    intro x _
    by_cases h : x = b <;> simp [h]

/-- First those of the list, in its order, and then the seeds that are not in it. -/
theorem asks_the_list_first (held seeds : List Address) :
    targets held seeds = targets held [] ++ (once seeds).filter (· ∉ held) := by
  simp [targets, once_append held seeds]

end MasterList

#print axioms MasterList.put_list
#print axioms MasterList.put_number
#print axioms MasterList.number_rises_with_the_list
#print axioms MasterList.number_never_falls
#print axioms MasterList.one_list_per_number
#print axioms MasterList.write_keeps_disk
#print axioms MasterList.an_id_has_one_disk
#print axioms MasterList.accepted_is_listed
#print axioms MasterList.only_silent_ones_are_forgotten
#print axioms MasterList.others_stay
#print axioms MasterList.stays_in_its_cluster
#print axioms MasterList.makes_nothing_up
#print axioms MasterList.is_not_behind
#print axioms MasterList.other_clusters_change_nothing
#print axioms MasterList.same_number_same_view
#print axioms MasterList.has_the_newest_it_heard
#print axioms MasterList.same_heard_same_list
#print axioms MasterList.who_heard_the_current_list_has_it
#print axioms MasterList.asks_all
#print axioms MasterList.asks_nobody_twice
#print axioms MasterList.asks_the_list_first

/-! ## The table for the comparison with masters.rs -/
open MasterList

def bit (b : Bool) : String := if b then "1" else "0"
def text (r : Record) : String := s!"{r.disk} {r.address} {bit r.listed}"

/-- All lists of these names, by length and then in their order. -/
def lists (names : List Address) : Nat → List (List Address)
  | 0 => [[]]
  | n + 1 =>
    let shorter := lists names n
    shorter ++ (shorter.filter (·.length = n)).flatMap fun l => names.map fun a => l ++ [a]

def table : Array String := Id.run do
  let mut out := #[]
  let bools := [false, true]
  let mut records : List (Option Record) := [none]
  for disk in [1, 2] do
    for address in ["a", "b"] do
      for listed in bools do
        records := records ++ [some ⟨disk, address, listed⟩]
  for number in [0, 7] do
    for known in records do
      let m : Metadata := ⟨number, fun id => if id = 1 then known else none⟩
      let was := (known.map text).getD "none"
      let made := fun w =>
        let (m', taken) := m.write w
        if taken then s!"{m'.number} {((m'.records 1).map text).getD "none"}" else "refused"
      for disk in [1, 2] do
        for address in ["a", "b"] do
          out := out.push
            s!"write {number} {was}: alive {disk} {address}: {made (.alive 1 disk address)}"
      for silent in bools do
        out := out.push s!"write {number} {was}: forget {bit silent}: {made (.forget 1 silent)}"
  for held in [0:10] do
    for heard in [0:9] do
      let was := if held = 0 then none else some (View.mk ((held - 1) / 3) ((held - 1) % 3) "held")
      match adopt was ⟨heard / 3, heard % 3, "heard"⟩ with
      | some now => out := out.push s!"adopt {held} {heard}: {now.cluster} {now.number} {now.list}"
      | none => out := out.push s!"adopt {held} {heard}: nothing"
  for held in lists ["a", "b", "c"] 3 do
    for seeds in lists ["a", "b", "d"] 2 do
      let show_ := String.intercalate ","
      out := out.push s!"targets [{show_ held}] [{show_ seeds}]: {show_ (targets held seeds)}"
  return out

def main (args : List String) : IO Unit :=
  IO.FS.writeFile args.head! (String.join (table.toList.map (· ++ "\n")))
