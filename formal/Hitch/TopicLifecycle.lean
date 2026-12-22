/- #205, #206, #210. Natural revisions model non-wrapping checked counters.
   The observer supplies totals at a serialized cut. -/
namespace Hitch.TopicLifecycle

structure Route where
  revision : Nat
  partitions : Nat
  frozen : Bool
  pending : Nat
  protectedBytes : Nat
  deriving DecidableEq, Repr

def admits (s : Route) (pin : Nat) : Bool :=
  !s.frozen && s.revision == pin && s.partitions != 0

def switch (s : Route) (pin n : Nat) : Option Route :=
  if s.frozen && s.revision == pin && s.pending == 0 && s.protectedBytes == 0 &&
      (n == 0 || n >= s.partitions) then
    some { s with revision := s.revision + 1, partitions := n, frozen := false }
  else none

theorem replay_before_switch (s : Route) (pin n : Nat) (h : s.pending ≠ 0) :
    switch s pin n = none := by simp [switch, h]

theorem frozen_closed (s : Route) (pin : Nat) (h : s.frozen = true) :
    admits s pin = false := by simp [admits, h]

theorem retired_fenced (s t u : Route) (pin n : Nat)
    (retire : switch s pin 0 = some t)
    (create : switch { t with frozen := true } t.revision n = some u) :
    admits u s.revision = false := by
  unfold switch at retire create
  split at retire <;> simp_all
  rcases create with ⟨_, rfl⟩
  subst t
  simp [admits]; omega

def retain (used protectedBytes reclaim incoming quota : Nat) : Option Nat :=
  if reclaim + protectedBytes ≤ used ∧ used - reclaim + incoming ≤ quota
  then some (used - reclaim + incoming) else none

theorem admitted_capacity (u p r a q n : Nat) (h : retain u p r a q = some n) :
    n ≤ q := by unfold retain at h; split at h <;> simp_all

theorem protected_preserved (u p r a q n : Nat) (h : retain u p r a q = some n) :
    p + a ≤ n := by unfold retain at h; split at h <;> simp_all; omega

-- Distance between two immutable byte positions in the Store.
theorem rolling_length (start size : Nat) (a : start < 4294967296)
    (b : size ≤ 67108864) :
    ((start + size) % 4294967296 + 4294967296 - start) % 4294967296 = size := by
  omega

structure Owner where
  roster : Nat
  consumer : Nat
  epoch : Nat
  next : Nat
  deriving DecidableEq, Repr

def assign (s : Owner) (revision winner : Nat) : Owner :=
  if revision ≤ s.roster then s
  else { s with roster := revision, consumer := winner,
                 epoch := if winner = s.consumer then s.epoch else s.epoch + 1 }

theorem moved_fences (s : Owner) (r w : Nat) (newer : s.roster < r) (moved : w ≠ s.consumer) :
    s.epoch < (assign s r w).epoch ∧ (assign s r w).next = s.next := by
  simp [assign, Nat.not_le.mpr newer, moved]

theorem same_winner (s : Owner) (r : Nat) :
    (assign s r s.consumer).epoch = s.epoch := by simp [assign]; split <;> rfl

def update (revision incoming current delta snapshot : Nat) : Nat :=
  if incoming = revision + 1 then current + delta else snapshot

theorem gap_resnapshot (r i c d s : Nat) (gap : i ≠ r + 1) :
    update r i c d s = s := by simp [update, gap]

theorem aba_fenced (s : Owner) (r t w : Nat) (first : s.roster < r)
    (second : r < t) (moved : w ≠ s.consumer) :
    (assign (assign s r w) t s.consumer).epoch = s.epoch + 2 := by
  simp [assign, Nat.not_le.mpr first, Nat.not_le.mpr second, moved, Ne.symm moved]

theorem stale_roster (s : Owner) (r w : Nat) (stale : r ≤ s.roster) :
    assign s r w = s := by simp [assign, stale]

-- A cutover coordinator can be lost between commit and any delivery of
-- the decision. A completed serial is never an enabled install again.
def install (serial proposed : Nat) : Option Nat :=
  if proposed = serial + 1 then some proposed else none

theorem delayed_install_fenced (serial proposed : Nat) (stale : proposed ≤ serial) :
    install serial proposed = none := by
  unfold install
  split
  · omega
  · rfl

end Hitch.TopicLifecycle
