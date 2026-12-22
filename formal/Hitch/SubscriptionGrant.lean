import Hitch.SubscriptionSet

/-! #208. The destination count is deliberately absent from payload costs.
A notification is a control record. Only a grant can start a check. -/
namespace Hitch.SubscriptionSet.Grant

structure Request where
  attached : Bool
  pending : Bool
  held : Bool
  parked : Bool
  window : Cost
  deriving Repr

def eligible (free : Cost) (m : Request) : Bool :=
  m.attached && m.pending && !m.held && !m.parked && fits free m.window

def grant (free : Cost) (m : Request) : Option Cost :=
  if eligible free m then some (debit free m.window) else none

theorem exact (free : Cost) (m : Request) :
    (grant free m).isSome = true ↔
      m.attached = true ∧ m.pending = true ∧ m.held = false ∧ m.parked = false ∧
      m.window.frames ≤ free.frames ∧ m.window.events ≤ free.events ∧ m.window.bytes ≤ free.bytes := by
  simp [grant, eligible, fits, and_assoc]

theorem refund_idle (free : Cost) (m : Request) {remaining : Cost}
    (ok : grant free m = some remaining) : refund remaining m.window = free := by
  unfold grant at ok
  split at ok
  · rename_i h
    cases ok
    exact conservation _ _ (Bool.and_eq_true_iff.mp h).2
  · contradiction

theorem empty_frame_charged (free : Cost) (m : Request) {remaining : Cost}
    (ok : grant free m = some remaining) (one : m.window.frames = 1) :
    (refund remaining (debit m.window ⟨1,0,0⟩)).frames + 1 = free.frames := by
  have h := congrArg Cost.frames (refund_idle free m ok)
  simp [refund, debit, one] at *
  exact h

/-- Outstanding costs are retained by the client when transport state disappears. -/
structure Account where
  free : Nat
  pending : Nat
  held : Nat
  deriving Repr

def reconnect (a : Account) : Account := ⟨a.free + a.pending, 0, a.held⟩
def total (a : Account) := a.free + a.pending + a.held

inductive Step : Account → Account → Prop
  | reserve (a : Account) (n : Nat) (fits : n ≤ a.free) :
      Step a ⟨a.free - n,a.pending + n,a.held⟩
  | deliver (a : Account) (n k : Nat) (reserved : n ≤ a.pending) (fits : k ≤ n) :
      Step a ⟨a.free + (n-k),a.pending-n,a.held+k⟩
  | give (a : Account) (n : Nat) (held : n ≤ a.held) :
      Step a ⟨a.free+n,a.pending,a.held-n⟩
  | disconnect (a : Account) : Step a (reconnect a)
  | notice (a : Account) : Step a a

theorem step_safe {a b : Account} (h : Step a b) : total b = total a := by
  cases h <;> simp [total, reconnect] <;> omega

inductive Reachable (limit : Nat) : Account → Prop
  | initial : Reachable limit ⟨limit,0,0⟩
  | next {a b : Account} (before : Reachable limit a) (step : Step a b) : Reachable limit b

theorem conserved {limit : Nat} {a : Account} (h : Reachable limit a) :
    total a = limit := by
  induction h with
  | initial => simp [total]
  | next _ step ih => exact (step_safe step).trans ih

theorem no_reclaim (a : Account) : (reconnect a).held = a.held := rfl

example : grant ⟨1,1,328192⟩ ⟨true,true,false,false,⟨1,1,328192⟩⟩ = some ⟨0,0,0⟩ := by decide
example : grant ⟨1,1,328192⟩ ⟨true,true,true,false,⟨1,1,328192⟩⟩ = none := by decide
end Hitch.SubscriptionSet.Grant
