import Std

namespace Hitch.SubscriptionSet.Split

-- HM-04. Project the split onto one resource. A floor is the maximum
-- individual request on each physical route (one for frame credit).
def distribute : List Nat → Nat → List Nat
  | [], _ => []
  | x :: xs, spare =>
    let part := spare / (xs.length + 1)
    (x + part) :: distribute xs (spare - part)

def divide (floors : List Nat) (budget : Nat) : Option (List Nat) :=
  if floors.sum ≤ budget then some (distribute floors (budget - floors.sum)) else none

inductive Covers : List Nat → List Nat → Prop where
  | nil : Covers [] []
  | cons {a b : Nat} {xs ys : List Nat} : a ≤ b → Covers xs ys → Covers (a :: xs) (b :: ys)

theorem routeFloors (xs : List Nat) (spare : Nat) :
    Covers xs (distribute xs spare) := by
  induction xs generalizing spare with
  | nil => exact .nil
  | cons a xs ih => exact .cons (Nat.le_add_right _ _) (ih _)

theorem routeCapacity (xs : List Nat) (spare : Nat) :
    (distribute xs spare).sum ≤ xs.sum + spare := by
  induction xs generalizing spare with
  | nil => simp [distribute]
  | cons a xs ih =>
    have b := Nat.div_le_self spare (xs.length + 1)
    have h := ih (spare - spare / (xs.length + 1))
    simp only [distribute,List.sum_cons]
    omega

theorem splitSafe (xs ys : List Nat) (b : Nat) (h : divide xs b = some ys) :
    Covers xs ys ∧ ys.sum ≤ b := by
  unfold divide at h
  split at h
  · cases h
    exact ⟨routeFloors _ _, by have := routeCapacity xs (b-xs.sum); omega⟩
  · contradiction

theorem splitPossible (xs : List Nat) (b : Nat) :
    (divide xs b).isSome = true ↔ xs.sum ≤ b := by
  simp [divide]

-- Each route's headroom is the sum of its member windows minus the
-- maximum window. Process them in nondecreasing order before divide.
def raiseBy : List Nat → Nat → List Nat
  | [], _ => []
  | h :: hs, spare =>
    let add := min h (spare / (hs.length + 1))
    add :: raiseBy hs (spare - add)

theorem withinSpare (hs : List Nat) (spare : Nat) :
    (raiseBy hs spare).sum ≤ spare := by
  induction hs generalizing spare with
  | nil => simp [raiseBy]
  | cons x xs ih =>
    let add := min x (spare / (xs.length + 1))
    have lim : add ≤ spare :=
      Nat.le_trans (Nat.min_le_right _ _) (Nat.div_le_self _ _)
    have tail := ih (spare - add)
    change add + (raiseBy xs (spare - add)).sum ≤ spare
    omega

private theorem minDemand (x : Nat) (xs : List Nat) (h : ∀ y ∈ xs, x ≤ y) :
    x * xs.length ≤ xs.sum := by
  induction xs with
  | nil => simp
  | cons y ys ih =>
    have head := h y (by simp)
    have tail := ih (fun z hz => h z (by simp [hz]))
    rw [List.length_cons,Nat.mul_succ,List.sum_cons]
    omega

-- With enough aggregate credit every physical stream can fit all of
-- its own member windows, even when the number per Store differs.
theorem fullCoverage (hs : List Nat) (spare : Nat)
    (ordered : hs.Pairwise (· ≤ ·)) (fits : hs.sum ≤ spare) :
    raiseBy hs spare = hs := by
  induction hs generalizing spare with
  | nil => rfl
  | cons x xs ih =>
    rw [List.pairwise_cons] at ordered
    rw [List.sum_cons] at fits
    have tail := minDemand x xs ordered.1
    have head : x ≤ spare / (xs.length + 1) := by
      apply (Nat.le_div_iff_mul_le (Nat.succ_pos _)).mpr
      rw [Nat.mul_succ]
      omega
    rw [raiseBy, Nat.min_eq_left head, ih _ ordered.2 (by omega)]

end Hitch.SubscriptionSet.Split
