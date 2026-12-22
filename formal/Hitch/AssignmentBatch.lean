import Hitch.Handoff

namespace Hitch.AssignmentBatch
open Handoff

/-- The input index stays attached through dispatch and result insertion. -/
def insert (out : Nat → Option State) (i : Nat) (value : Option State) (k : Nat) :=
  if k = i then value else out k

theorem index_exact (out : Nat → Option State) (i : Nat) (v : Option State) :
    insert out i v i = v := by simp [insert]

theorem independent (out : Nat → Option State) (i j : Nat) (a b : Option State)
    (unique : i ≠ j) :
    insert (insert out i a) j b = insert (insert out j b) i a := by
  funext k
  by_cases h : k = i
  · subst k; simp [insert, unique]
  · simp [insert, h]

def applyOne (st : Nat → State) (i : Nat) (r : Evidence) (now : Nat) (grant : Bool) :=
  fun k => if k = i then (release (st i) r now grant).getD (st i) else st k

theorem refines (st : Nat → State) (i : Nat) (r : Evidence) (now : Nat) (grant : Bool) :
    applyOne st i r now grant i = (release (st i) r now grant).getD (st i) := by
  simp [applyOne]

theorem no_ack (st : Nat → State) (i k : Nat) (r : Evidence) (now : Nat) (grant : Bool) :
    (applyOne st i r now grant k).next = (st k).next := by
  by_cases h : k = i
  · subst k
    rw [refines]
    cases hr : release (st i) r now grant with
    | none => rfl
    | some after => exact (release_preserves_progress hr).1
  · simp [applyOne, h]

structure Pin where
  incarnation : Nat
  revision : Nat
  generation : Nat
  consumer : Nat
  epoch : Nat
  deriving DecidableEq

def retry (original seen : Pin) (temporary live : Bool) : Option Pin :=
  if temporary ∧ live ∧ seen = original then some original else none

theorem only_original {original seen attempt : Pin} {temporary live : Bool}
    (ok : retry original seen temporary live = some attempt) :
    temporary ∧ live ∧ seen = original ∧ attempt = original := by
  unfold retry at ok
  split at ok
  · rename_i h
    exact ⟨h.1,h.2.1,h.2.2,(Option.some.inj ok).symm⟩
  · contradiction

theorem stale {original seen : Pin} (changed : original.epoch ≠ seen.epoch) :
    retry original seen true true = none := by
  have diff : seen ≠ original := fun h => changed (congrArg Pin.epoch h.symm)
  simp [retry, diff]

def fits (count bytes extra : Nat) : Bool :=
  decide (count < 256 ∧ bytes + extra ≤ 262144)

theorem bounded {count bytes extra : Nat} (h : fits count bytes extra) :
    count+1 ≤ 256 ∧ bytes + extra ≤ 262144 := by
  simp [fits] at h
  exact h

def confirmed (attempted replied ok : Bool) := attempted && replied && ok

theorem lost (a ok : Bool) : confirmed a false ok = false := by simp [confirmed]
end Hitch.AssignmentBatch
