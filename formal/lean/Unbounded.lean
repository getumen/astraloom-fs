/-
The functions of dfs/common/src/auth/unbounded.rs have inputs without a bound, so
no table compares them with those of Auth.lean and Policy.lean. Verus proves that
each gives for every input what its spec says. check.sh puts here before this text
the other two files, without their tables, and the specs, translated by
spec_to_lean.py. That the specs are the functions that the theorems are about is
proved here, also for every input.
-/

theorem in_time_is_the_same (signedAt now : Int) (expires : Option Int) :
    in_time_spec signedAt now expires = Auth.inTime signedAt now expires := by
  cases expires <;> grind [in_time_spec, Auth.inTime, Auth.skew, Auth.maxExpires]

theorem is_covered_is_the_same (header : String) (signed : Bool) :
    is_covered_spec header.toList signed = Auth.isCovered header signed := by
  have eq (s : String) : (header = s) ↔ header.toList = s.toList := String.toList_inj.symm
  have amz : Auth.isAmz header =
      decide (6 ≤ header.toList.length ∧ header.toList.take 6 = ['x', '-', 'a', 'm', 'z', '-']) := by
    rw [Bool.eq_iff_iff, decide_eq_true_iff, Auth.isAmz, List.isPrefixOf_iff_prefix,
      List.prefix_iff_eq_take]
    constructor
    · intro h
      have := congrArg List.length h
      simp only [List.length_take] at this
      exact ⟨by have : "x-amz-".toList.length = 6 := by decide
                omega, h.symm⟩
    · exact fun h => h.2.symm
  simp only [is_covered_spec, Auth.isCovered, Auth.coveredElsewhere, amz, eq]
  grind

theorem glob_is_the_same (p t : List Char) : glob_spec p t = Policy.glob p t := by
  fun_induction Policy.glob p t with
  | case1 t => cases t <;> simp [glob_spec]
  | case2 p ps ih => rw [glob_spec]; grind [List.head!]
  | case3 ps c ts ih₁ ih₂ => rw [glob_spec]; grind [List.head!]
  | case4 p ps c ts hp ih => rw [glob_spec]; grind [List.head!]

theorem under_is_the_same (host domain : List Char) :
    under_spec host domain = Auth.under host domain := by
  simp [under_spec, Auth.under]

theorem labels_is_the_same (p : List Char) : labels_spec p = Auth.labels p := by
  fun_induction Auth.labels p with
  | case1 => simp [labels_spec]
  | case2 c cs ih =>
    rw [labels_spec]
    cases cs <;> simp [ih, Auth.alphanumeric, List.head!, bne] <;> rfl

theorem is_name_is_the_same (p : List Char) : is_name_spec p = Auth.isName p := by
  cases p <;> simp [is_name_spec, Auth.isName, labels_is_the_same, List.head!, bne] <;> rfl

#print axioms in_time_is_the_same
#print axioms is_covered_is_the_same
#print axioms glob_is_the_same
#print axioms under_is_the_same
#print axioms labels_is_the_same
#print axioms is_name_is_the_same
