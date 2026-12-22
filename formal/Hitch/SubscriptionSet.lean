/-! Issue #199. A physical stream reserves an upper bound before dispatch,
    then replaces it by the actual frame cost. One ordered command stream
    returns credit only for the member and sequence it names. -/
namespace Hitch.SubscriptionSet

structure Cost where
  frames : Nat
  events : Nat
  bytes : Nat
  deriving DecidableEq, Repr

def fits (free cost : Cost) : Bool :=
  cost.frames ≤ free.frames && cost.events ≤ free.events && cost.bytes ≤ free.bytes

def debit (free cost : Cost) : Cost :=
  ⟨free.frames - cost.frames, free.events - cost.events, free.bytes - cost.bytes⟩

def refund (free cost : Cost) : Cost :=
  ⟨free.frames + cost.frames, free.events + cost.events, free.bytes + cost.bytes⟩

theorem conservation (free cost : Cost) (h : fits free cost = true) :
    refund (debit free cost) cost = free := by
  cases free
  simp [fits] at h
  simp [refund, debit]
  omega

theorem shrink (free reserve actual : Cost)
    (h : fits free reserve = true) (ha : fits reserve actual = true) :
    refund (debit free reserve) (debit reserve actual) = debit free actual := by
  simp [fits] at h ha
  simp [refund, debit]
  omega

inductive Phase where
  | ready | held | parked | fenced | terminal
  deriving DecidableEq, Repr

structure Member where
  phase : Phase
  seq : Nat
  next : Nat
  epoch : Nat
  deriving DecidableEq, Repr

def credit (m : Member) (frame : Nat) (park : Bool) : Option Member :=
  if m.phase = .held ∧ frame = m.seq ∧ 0 < frame then
    some {m with phase := if park then .parked else .ready}
  else none

theorem credit_preserves_cursor {m m' : Member} {frame : Nat} {park : Bool}
    (h : credit m frame park = some m') :
    m'.next = m.next ∧ m'.epoch = m.epoch ∧ m'.seq = m.seq ∧
    m'.phase = (if park then .parked else .ready) := by
  unfold credit at h
  split at h
  · cases h
    simp
  · contradiction

theorem stale_credit_rejected (m : Member) (frame : Nat) (park : Bool)
    (stale : frame ≠ m.seq) : credit m frame park = none := by
  simp [credit, stale]

theorem credit_once {m m' : Member} {frame : Nat} {park : Bool}
    (h : credit m frame park = some m') (again : Bool) :
    credit m' frame again = none := by
  have step := (credit_preserves_cursor h).2.2.2
  cases park <;> simp [credit, step]

def issue (m : Member) : Option Member :=
  if m.phase = .ready ∧ m.seq < 2^64 - 1 then
    some {m with phase := .held, seq := m.seq + 1}
  else none

theorem parked_silent (m : Member) (p : m.phase = .parked) : issue m = none := by
  simp [issue, p]

theorem no_wrap (m : Member) (full : 2^64 - 1 ≤ m.seq) : issue m = none := by
  simp [issue, Nat.not_lt.mpr full]

/-- Distance from the next scan position in a fixed cyclic roster. -/
def distance (size start i : Nat) : Nat :=
  if start ≤ i then i - start else size - start + i

def advance (size i : Nat) := if i + 1 = size then 0 else i + 1

theorem fair_step (size start winner waiting : Nat)
    (hs : start < size) (hw : winner < size) (hi : waiting < size)
    (first : distance size start winner < distance size start waiting) :
    distance size (advance size winner) waiting < distance size start waiting := by
  unfold distance advance at *
  by_cases h : winner + 1 = size <;> simp only [h, ite_true, ite_false] <;>
    split at first <;> split at first <;> (repeat' split) <;> omega

-- HM-02. A received frame and a checked Refresh can update the pin.
-- Neither can change the caller's requested behavior under contention.
structure Opening where
  waitForAssignment : Bool
  epoch : Nat

def repin (o : Opening) (observed : Nat) : Opening := {o with epoch := observed}

def standby (o : Opening) (current : Nat) : Bool :=
  decide (o.epoch = current) && o.waitForAssignment

theorem reopen_wait (o : Opening) (seen inspected : Nat) :
    standby (repin (repin o seen) inspected) inspected = o.waitForAssignment := by
  simp [standby,repin]

theorem changed_fenced (o : Opening) (seen current : Nat) (changed : seen ≠ current) :
    standby (repin o seen) current = false := by
  simp [standby,repin,changed]

end Hitch.SubscriptionSet
