/- Issue #195. One authorized route and partition, with unbounded natural
   numbers and an explicit uint64 guard on the durable epoch. -/
namespace Hitch.Handoff

structure Evidence where
  principal : Nat
  consumer : Nat
  generation : Nat
  incarnation : Nat
  epoch : Nat
  deriving DecidableEq, Repr

structure State where
  owner : Option Evidence
  epoch : Nat
  deadline : Nat
  next : Nat
  tokens : List Nat
  receipt : Option Nat
  deriving DecidableEq, Repr

def permitted (s : State) (r : Evidence) (now : Nat) (access : Bool) : Prop :=
  access = true ∧ s.owner = some r ∧ s.epoch = r.epoch ∧ 0 < r.epoch ∧
  now < s.deadline ∧ s.epoch ≤ 2^64 - 3

instance (s : State) (r : Evidence) (now : Nat) (access : Bool) :
    Decidable (permitted s r now access) := by unfold permitted; infer_instance

def release (s : State) (r : Evidence) (now : Nat) (access : Bool) : Option State :=
  if permitted s r now access then
    some {s with owner := none, epoch := s.epoch + 1, deadline := 0,
                 tokens := [], receipt := none}
  else none

def recheck (observedEpoch now : Nat) (s : State) : Bool :=
  decide (s.epoch ≠ observedEpoch ∨ s.deadline ≤ now)

def available (s : State) (now : Nat) : Bool :=
  s.owner.isNone || decide (s.deadline ≤ now)

/-- Register with an empty channel. Applying a change can only set the
    pending bit. Arming must not erase the previous signal. -/
def arm (pending changed : Bool) := pending || changed

theorem release_requires_owner {s s' : State} {r : Evidence} {now : Nat} {access : Bool}
    (h : release s r now access = some s') :
    access = true ∧ s.owner = some r ∧ s.epoch = r.epoch ∧ 0 < r.epoch ∧
    now < s.deadline ∧ s.epoch ≤ 2^64 - 3 := by
  unfold release at h
  split at h
  · assumption
  · contradiction

theorem release_preserves_progress {s s' : State} {r : Evidence} {now : Nat} {access : Bool}
    (h : release s r now access = some s') :
    s'.next = s.next ∧ s'.owner = none ∧ s'.tokens = [] ∧ s'.receipt = none ∧
    s'.deadline = 0 ∧ s'.epoch = s.epoch + 1 := by
  unfold release at h
  split at h
  · cases h
    simp
  · contradiction

theorem retry_fenced (s : State) (r : Evidence) (now : Nat) (access : Bool)
    (later : r.epoch < s.epoch) : release s r now access = none := by
  have invalid : ¬ permitted s r now access := fun h => (Nat.ne_of_lt later) h.2.2.1.symm
  simp [release, invalid]

def pinMatches (pin : Option Nat) (s : State) : Bool :=
  pin.all (· == s.epoch)

theorem old_open_fenced {s s' : State} {r : Evidence} {now : Nat} {access : Bool}
    (h : release s r now access = some s') {observed : Nat} (prior : observed ≤ s.epoch) :
    pinMatches (some observed) s' = false := by
  obtain ⟨_, _, _, _, _, e⟩ := release_preserves_progress h
  simp [pinMatches, e]
  omega

theorem release_wakes {s s' : State} {r : Evidence} {now : Nat} {access : Bool}
    (h : release s r now access = some s') (atTime : Nat) :
    recheck s.epoch atTime s' = true ∧ available s' atTime = true := by
  obtain ⟨_, a, _, _, _, e⟩ := release_preserves_progress h
  simp [recheck, available, a, e]

theorem expired_available (s : State) (now : Nat) (expired : s.deadline ≤ now) :
    recheck s.epoch now s = true ∧ available s now = true := by
  simp [recheck, available, expired]

theorem signal_latched (changed : Bool) : arm true changed = true := by
  simp [arm]

end Hitch.Handoff
