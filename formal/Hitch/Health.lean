namespace Hitch.Health

inductive Route where | live | ready | other
inductive Method where | get | head | other

def status (route : Route) (method : Method) (live active drain passed : Bool) : Nat :=
  match route, method with
  | .other, _ => 404
  | _, .other => 405
  | .live, _ => if live then 204 else 503
  | .ready, _ => if live && active && !drain && passed then 204 else 503

theorem ready_iff (l a d p : Bool) :
    status .ready .get l a d p = 204 ↔ l ∧ a ∧ ¬d ∧ p := by
  cases l <;> cases a <;> cases d <;> cases p <;> decide

theorem live_independent (l a d p : Bool) :
    status .live .get l a d p = if l then 204 else 503 := rfl

theorem head_get (r : Route) (l a d p : Bool) :
    status r .head l a d p = status r .get l a d p := by cases r <;> rfl

inductive Event where | request | finish | drain
structure State where
  draining : Bool := false
  running : Bool := false

/-- Age is measured in milliseconds from completion of the previous check. -/
def start (s : State) (age : Nat) (cached : Bool) : Bool :=
  !s.draining && !s.running && !(cached && age < 1000)

def step (s : State) (e : Event) : State :=
  match e with
  | .request => {s with running := s.running || start s 0 false}
  | .finish => {s with running := false}
  | .drain => {s with draining := true}

theorem drain_sticky (s : State) (events : List Event) (h : s.draining = true) :
    (events.foldl step s).draining = true := by
  induction events generalizing s with
  | nil => exact h
  | cons e es ih =>
    apply ih
    cases e <;> simp [step, h]

theorem no_overlap (s : State) (age : Nat) (cached : Bool) (h : s.running = true) :
    start s age cached = false := by simp [start, h]

theorem expiry (age : Nat) : start {} age true = true ↔ 1000 ≤ age := by
  simp [start]

example : status .ready .get true true true true = 503 := by decide
example : status .ready .head true true false true = 204 := by decide
example : (step {} .request).running = true := by decide

end Hitch.Health
