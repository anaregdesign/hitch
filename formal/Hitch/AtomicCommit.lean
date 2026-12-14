import Std

/-!
Issue #121. Two participants and one authoritative primary decision.
Each step is an ordered durable command. A receipt records a secondary
obligation, never a decision. The proof models a crash-only coordinator.
-/
namespace Hitch.AtomicCommit

/-- Identity abstracts the incarnation, Keyspace, coordinator and attempt.
The manifest binds the ordered keys and the effects on both participants. -/
structure Attempt where
  identity : Nat
  manifest : Nat
  start : Nat
  deriving DecidableEq

structure Receipt where
  attempt : Attempt
  minimum : Nat
  deriving DecidableEq

/-- Recomputed at the primary's decision slot, after any overlapping read,
retirement barrier, write, lock or topology change. -/
structure Validation where
  currentOwner : Bool
  writable : Bool
  phaseFloor : Nat
  readFence : Nat
  latest : Nat
  sourceFloor : Nat

def Permits (a : Attempt) (r : Receipt) (v : Validation) (ts : Nat) : Prop :=
  r.attempt = a ∧ v.currentOwner = true ∧ v.writable = true ∧
  v.phaseFloor < a.start ∧ v.latest ≤ a.start ∧ a.start < ts ∧
  v.readFence < ts ∧ v.sourceFloor < ts ∧ r.minimum ≤ ts

inductive Decision where
  | commit (ts : Nat)
  | abort
  deriving DecidableEq

inductive Secondary where
  | absent
  | held (r : Receipt)
  | installed (ts : Nat)
  | cancelled
  deriving DecidableEq

/-- issued is proof history for a genuine receipt. It remains in history
when the lock disappears. A delayed final command cannot query that lock.
After retirement the winning slot is ghost history too. -/
structure State where
  slot : Option Decision := none
  secondary : Secondary := .absent
  issued : Option Receipt := none
  retired : Bool := false
  deriving DecidableEq

def initial : State := {}

def lookup (s : State) := if s.retired then none else s.slot

def Settled (s : State) : Prop :=
  (s.slot = some .abort ∧ s.secondary = .cancelled) ∨
  ∃ ts, s.slot = some (.commit ts) ∧ s.secondary = .installed ts

/-- The secondary can arrive even after an abort on the primary. A
rollback marker or the retirement floor eventually prevents new work. -/
inductive Step (a : Attempt) : State → State → Prop where
  | prepare (s : State) (r : Receipt) (free : s.secondary = .absent)
      (first : s.issued = none) (same : r.attempt = a) (fresh : a.start < r.minimum) :
      Step a s {s with secondary := .held r, issued := some r}
  | finish (s : State) (r : Receipt) (v : Validation) (ts : Nat)
      (empty : s.slot = none) (genuine : s.issued = some r) (ok : Permits a r v ts) :
      Step a s {s with slot := some (.commit ts)}
  | rollback (s : State) (empty : s.slot = none) :
      Step a s {s with slot := some .abort}
  | install (s : State) (r : Receipt) (ts : Nat) (lock : s.secondary = .held r)
      (proof : s.slot = some (.commit ts)) (valid : r.minimum ≤ ts) :
      Step a s {s with secondary := .installed ts}
  | cancel (s : State) (proof : s.slot = some .abort) :
      Step a s {s with secondary := .cancelled}
  | retire (s : State) (resolved : Settled s) :
      Step a s {s with retired := true}

inductive Trace (a : Attempt) : State → State → Prop where
  | refl (s) : Trace a s s
  | next {s t u} : Trace a s t → Step a t u → Trace a s u

structure Consistent (a : Attempt) (s : State) : Prop where
  pending : ∀ r, s.slot = none → s.issued = some r → s.secondary = .held r
  committed : ∀ ts, s.slot = some (.commit ts) → ∃ r,
    s.issued = some r ∧ r.attempt = a ∧ a.start < ts ∧ r.minimum ≤ ts ∧
    (s.secondary = .held r ∨ s.secondary = .installed ts)
  published : ∀ ts, s.secondary = .installed ts → s.slot = some (.commit ts)
  collected : s.retired = true → Settled s

variable {a : Attempt} {s t u : State}

theorem initial_consistent (a : Attempt) : Consistent a initial := by
  constructor <;> simp [initial]

theorem preserve (h : Consistent a s) (step : Step a s t) : Consistent a t := by
  rcases h with ⟨pending, committed, published, collected⟩
  cases step with
  | prepare r free first same fresh =>
    constructor
    · simp
    · intro ts ok
      obtain ⟨q, issued, _⟩ := committed ts ok
      simp [first] at issued
    · simp
    · intro old
      have done := collected old
      simp [Settled, free] at done
  | finish r v ts empty genuine ok =>
    obtain ⟨same, _, _, _, _, newer, _, _, floor⟩ := ok
    constructor
    · simp
    · intro c e
      simp only [Option.some.injEq, Decision.commit.injEq] at e
      subst c
      exact ⟨r, genuine, same, newer, floor, .inl (pending r empty genuine)⟩
    · simp [pending r empty genuine]
    · intro old
      have done := collected old
      simp [Settled, empty] at done
  | rollback empty =>
    constructor
    · simp
    · simp
    · intro ts installed
      have bad := published ts installed
      simp [empty] at bad
    · intro old
      have done := collected old
      simp [Settled, empty] at done
  | install r ts lock proof valid =>
    constructor
    · simp [proof]
    · intro c e
      obtain ⟨q, issued, same, newer, floor, _⟩ := committed c e
      simp [proof] at e
      exact ⟨q, issued, same, newer, floor, .inr (by simp [e])⟩
    · simp [proof]
    · exact fun _ => .inr ⟨ts, proof, rfl⟩
  | cancel proof =>
    constructor
    · simp [proof]
    · simp [proof]
    · simp
    · exact fun _ => .inl ⟨proof, rfl⟩
  | retire done =>
    exact ⟨pending, committed, published, fun _ => done⟩

theorem reachable (history : Trace a initial s) : Consistent a s := by
  induction history with
  | refl => exact initial_consistent a
  | next _ step ih => exact preserve ih step

theorem stable {d : Decision} (won : s.slot = some d) (history : Trace a s t) :
    t.slot = some d := by
  induction history with
  | refl => exact won
  | next _ step ih => cases step <;> simp_all

theorem rollback_wins (aborted : s.slot = some .abort) (history : Trace a s t) (ts : Nat) :
    lookup t ≠ some (.commit ts) := by
  simp [lookup, stable aborted history]

theorem retirement_fences (retired : s.retired = true) (history : Trace a s t) :
    t.retired = true ∧ lookup t = none := by
  have kept : t.retired = true := by
    induction history with
    | refl => exact retired
    | next _ step ih => cases step <;> simp_all
  simp [lookup, kept]

theorem ack_evidence (history : Trace a initial s) {ts : Nat}
    (ack : lookup s = some (.commit ts)) (later : Trace a s t) :
    t.slot = some (.commit ts) ∧ ∃ r, s.issued = some r ∧ r.attempt = a ∧
    a.start < ts ∧ r.minimum ≤ ts ∧ (s.secondary = .held r ∨ s.secondary = .installed ts) := by
  have won : s.slot = some (.commit ts) := by
    unfold lookup at ack
    split at ack <;> simp_all
  exact ⟨stable won later, (reachable history).committed ts won⟩

/-- The timestamp can be requested early. It only becomes usable after
checking the participant minimum and the *current* primary fences. -/
theorem rejects_stale {r : Receipt} {v : Validation} {ts : Nat}
    (bad : r.attempt ≠ a ∨ v.currentOwner ≠ true ∨ v.writable ≠ true ∨
      a.start ≤ v.phaseFloor ∨ a.start < v.latest ∨ ts ≤ a.start ∨
      ts ≤ v.readFence ∨ ts ≤ v.sourceFloor ∨ ts < r.minimum) :
    ¬ Permits a r v ts := by
  unfold Permits
  grind

theorem delayed_receipt {r : Receipt} (history : Trace a initial s)
    (sent : s.issued = some r) (empty : s.slot = none) :
    s.secondary = .held r := (reachable history).pending r empty sent

/-- Before the CAS even a genuine durable prepare can still be rolled back.
Expiry is a right to propose this CAS, never a local abort verdict. -/
theorem prepared_is_not_ack {r : Receipt} (sent : s.issued = some r)
    (empty : s.slot = none) :
    lookup s = none ∧ ∃ t, Step a s t ∧ t.slot = some .abort ∧ t.issued = some r := by
  exact ⟨by simp [lookup, empty], _, .rollback s empty, rfl, sent⟩

theorem recover_terminal (history : Trace a initial s) (won : s.slot ≠ none) :
    Settled s ∨ ∃ t, Step a s t ∧ Settled t := by
  cases eq : s.slot with
  | none => exact (won eq).elim
  | some d =>
    cases d with
    | abort => exact .inr ⟨_, .cancel s eq, .inl ⟨eq, rfl⟩⟩
    | commit ts =>
      obtain ⟨r, _, _, _, bound, active | done⟩ := (reachable history).committed ts eq
      · exact .inr ⟨_, .install s r ts active eq bound, .inr ⟨ts, eq, rfl⟩⟩
      · exact .inl (.inr ⟨ts, eq, done⟩)

/-- The value at a strong read point here is the version contributed by this
attempt. 'none' as the outer option denotes waiting or returning an error. -/
def primaryVersion (s : State) : Option Nat :=
  match s.slot with
  | some (.commit ts) => some ts
  | _ => none

def secondaryRead (s : State) : Option (Option Nat) :=
  match s.secondary with
  | .installed ts => some (some ts)
  | .held _ => if s.slot = none then none else some (primaryVersion s)
  | _ => some none

theorem no_partial_result (history : Trace a initial s) {observed : Option Nat}
    (returned : secondaryRead s = some observed) : observed = primaryVersion s := by
  have valid := reachable history
  cases e : s.secondary with
  | held r =>
    by_cases waiting : s.slot = none
    · simp [secondaryRead, e, waiting] at returned
    · simp [secondaryRead, e, waiting] at returned
      exact returned.symm
  | installed ts =>
    simp [secondaryRead, e] at returned
    simp [primaryVersion, valid.published ts e, ← returned]
  | absent | cancelled =>
    simp [secondaryRead, e] at returned
    cases verdict : s.slot with
    | none => simp [primaryVersion, verdict, ← returned]
    | some d =>
      cases d with
      | abort => simp [primaryVersion, verdict, ← returned]
      | commit ts =>
        obtain ⟨_, _, _, _, _, visible⟩ := valid.committed ts verdict
        simp [e] at visible

/-- A successful two-participant execution uses a secondary reservation
and a single ordered primary command. Secondary installation is subsequent. -/
theorem two_commands {r : Receipt} {v : Validation} {ts : Nat}
    (ok : Permits a r v ts) (fresh : a.start < r.minimum) :
    ∃ s t, Step a initial s ∧ Step a s t ∧ lookup t = some (.commit ts) ∧
      t.secondary = .held r := by
  exact ⟨_, _, .prepare initial r rfl rfl ok.1 fresh, .finish _ r v ts rfl rfl ok, rfl, rfl⟩

end Hitch.AtomicCommit
