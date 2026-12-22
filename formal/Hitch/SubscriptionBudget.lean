/-! #207. Check every dimension of local admission before publishing the claim.
    A failed request leaves the old vector unchanged. -/
namespace Hitch.SubscriptionBudget

structure Usage where
  streams : Nat
  members : Nat
  bytes : Nat
  checks : Nat
  deriving DecidableEq, Repr

def empty : Usage := ⟨0,0,0,0⟩

def safe (u cap : Usage) : Prop :=
  u.streams ≤ cap.streams ∧ u.members ≤ cap.members ∧
  u.bytes ≤ cap.bytes ∧ u.checks ≤ cap.checks

def add (u v : Usage) : Usage :=
  ⟨u.streams + v.streams, u.members + v.members, u.bytes + v.bytes, u.checks + v.checks⟩

def release (u v : Usage) : Usage :=
  ⟨u.streams - v.streams, u.members - v.members, u.bytes - v.bytes, u.checks - v.checks⟩

def fits (u cap v : Usage) : Bool :=
  v.streams ≤ cap.streams - u.streams && v.members ≤ cap.members - u.members &&
  v.bytes ≤ cap.bytes - u.bytes && v.checks ≤ cap.checks - u.checks

def reserve (u cap v : Usage) : Usage :=
  if fits u cap v then add u v else u

theorem exact (u cap v : Usage) (h : safe u cap) :
    fits u cap v = true ↔ safe (add u v) cap := by
  simp [fits, safe, add] at *
  omega

theorem release_restores (u cap v : Usage) (ok : fits u cap v = true) :
    release (reserve u cap v) v = u := by
  simp [reserve, ok, release, add]

inductive Reachable (cap : Usage) : Usage → Prop
  | start : Reachable cap empty
  | attempt {u : Usage} (prev : Reachable cap u) (v : Usage) : Reachable cap (reserve u cap v)
  | refund {u : Usage} (prev : Reachable cap u) (v : Usage) (held : safe v u) :
      Reachable cap (release u v)

theorem reachable_safe {u cap : Usage} (h : Reachable cap u) : safe u cap := by
  induction h with
  | start => simp [safe, empty]
  | attempt _ v ih =>
    unfold reserve
    split
    · exact (exact _ _ _ ih).mp (by assumption)
    · exact ih
  | refund _ _ _ ih =>
    simp [safe, release] at *
    omega

theorem check_bound {u cap : Usage} (h : Reachable cap u) :
    u.checks ≤ cap.checks := (reachable_safe h).2.2.2

example : fits ⟨256,65536,100,3⟩ ⟨257,65537,100,4⟩ ⟨1,1,0,1⟩ = true := by decide
example : fits ⟨256,65536,100,3⟩ ⟨257,65537,100,4⟩ ⟨1,2,0,1⟩ = false := by decide
end Hitch.SubscriptionBudget
