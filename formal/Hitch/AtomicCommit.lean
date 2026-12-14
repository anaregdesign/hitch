import Hitch.KV

/-!
Issue #123. Lift the KV coordinator and participant operations to durable
traces. The prepared list is the coordinator's knowledge of durable
prewrites, including the primary. The primary alone cannot inspect it.
After the decision we keep this list and the winning slot as proof history.
-/
namespace Hitch.AtomicCommit

structure Attempt where
  request : KV.Request
  id : KV.Attempt
  start : Nat

structure State where
  prepared : List KV.PreparedKey := []
  slot : Option KV.Terminal := none
  settled : Bool := false
  retired : Bool := false

def initial : State := {}

def lookup (s : State) := if s.retired then none else s.slot

/-- The decision input, reconstructed from a fixed manifest and the
prepares observed on this attempt. Only a vacant slot can accept it. -/
def pending (a : Attempt) (s : State) : KV.TwoPhaseState :=
  ⟨a.request, a.id, a.start, s.prepared, none⟩

def authorized (a : Attempt) (s : State) (ts : Nat) : Prop :=
  ((pending a s).coordinatorCommit a.id.coordinator ts).decision = some (.committed ts)

/-- Model accepted commands. No-effect retries stutter. Resolution
summarizes completion at every owner. Retirement assumes all other
floors and retention obligations also permit collection. -/
inductive Step (a : Attempt) : State → State → Prop where
  | prepare (s : State) (db : KV.Database) (group : List KV.PrepareInput)
      (blocked : KV.Key → Bool) (primary : Bool) (items : List KV.PreparedKey)
      (free : s.slot = none) (nonempty : group ≠ [])
      (durable : (pending a s).prewriteGroup db group blocked primary =
        some (pending a {s with prepared := items})) :
      Step a s {s with prepared := items}
  | finish (s : State) (ts : Nat) (free : s.slot = none) (ok : authorized a s ts) :
      Step a s {s with slot := some (.committed ts)}
  | rollback (s : State) (reason : KV.RollbackReason) (free : s.slot = none) :
      Step a s {s with slot := some (.rolledBack reason)}
  | resolve (s : State) (won : s.slot ≠ none) :
      Step a s {s with settled := true}
  | retire (s : State) (done : s.settled = true) :
      Step a s {s with retired := true}

inductive Trace (a : Attempt) : State → State → Prop where
  | refl (s) : Trace a s s
  | next {s t u} : Trace a s t → Step a t u → Trace a s u

structure Consistent (a : Attempt) (s : State) : Prop where
  committed : ∀ ts, s.slot = some (.committed ts) → authorized a s ts
  resolved : s.settled = true → s.slot ≠ none
  collected : s.retired = true → s.settled = true

variable {a : Attempt} {s t : State}

theorem initial_consistent (a : Attempt) : Consistent a initial := by
  constructor <;> simp [initial]

theorem preserve (h : Consistent a s) (step : Step a s t) : Consistent a t := by
  cases step with
  | prepare _ _ _ _ _ free _ _ => exact ⟨by simp [free], h.resolved, h.collected⟩
  | finish ts _ ok =>
    constructor
    · intro c same
      simp only [Option.some.injEq, KV.Terminal.committed.injEq] at same
      subst c
      exact ok
    · simp
    · exact h.collected
  | rollback _ _ => exact ⟨by simp, by simp, h.collected⟩
  | resolve won => exact ⟨h.committed, fun _ => won, fun _ => rfl⟩
  | retire done => exact ⟨h.committed, h.resolved, fun _ => done⟩

theorem reachable (history : Trace a initial s) : Consistent a s := by
  induction history with
  | refl => exact initial_consistent a
  | next _ step ih => exact preserve ih step

theorem stable {d : KV.Terminal} (won : s.slot = some d) (history : Trace a s t) :
    t.slot = some d ∧ t.prepared = s.prepared := by
  induction history with
  | refl => exact ⟨won, rfl⟩
  | next _ step ih => cases step <;> simp_all

theorem replay_rollback_reason {reason : KV.RollbackReason}
    (aborted : s.slot = some (.rolledBack reason)) (history : Trace a s t)
    (retained : t.retired = false) :
    lookup t = some (.rolledBack reason) := by
  simp [lookup, retained, (stable aborted history).1]

theorem rollback_wins {reason : KV.RollbackReason}
    (aborted : s.slot = some (.rolledBack reason)) (history : Trace a s t) (ts : Nat) :
    lookup t ≠ some (.committed ts) := by
  simp [lookup, (stable aborted history).1]

theorem retirement_fences (retired : s.retired = true) (history : Trace a s t) :
    t.retired = true ∧ lookup t = none := by
  have kept : t.retired = true := by
    induction history with
    | refl => exact retired
    | next _ step ih => cases step <;> simp_all
  simp [lookup, kept]

theorem primary_required (history : Trace a initial s) {ts : Nat}
    (won : s.slot = some (.committed ts)) :
    ∃ item ∈ s.prepared, item.key = a.id.primary ∧ item.onPrimaryShard = true := by
  have ok := (reachable history).committed ts won
  cases found : (s.prepared.any fun item => item.key == a.id.primary && item.onPrimaryShard) with
  | true => simpa [List.any_eq_true] using found
  | false =>
    simp [authorized, pending, KV.TwoPhaseState.coordinatorCommit, KV.TwoPhaseState.finish,
      KV.TwoPhaseState.primaryReady, found] at ok

theorem ack_evidence (history : Trace a initial s) {ts : Nat}
    (ack : lookup s = some (.committed ts)) (later : Trace a s t) :
    t.slot = some (.committed ts) ∧ a.start < ts ∧
    (∀ key ∈ a.request.keys, ∃ item ∈ s.prepared, item.key = key) ∧
    ∀ item ∈ s.prepared, item.lowerBound ≤ ts := by
  have won : s.slot = some (.committed ts) := by
    unfold lookup at ack
    split at ack <;> simp_all
  obtain ⟨newer, _, coverage, bounds⟩ := KV.phase_commit_requires_every_participant
    (pending a s) a.id.coordinator ts rfl ((reachable history).committed ts won)
  exact ⟨(stable won later).1, newer, coverage, bounds⟩

/-- Even a complete set of durable prewrites may lose to an authorized
rollback before a primary decision. -/
theorem prepared_is_not_ack (a : Attempt) (free : s.slot = none) :
    lookup s = none ∧ ∃ t, Step a s t ∧ t.slot = some (.rolledBack .unspecified) := by
  exact ⟨by simp [lookup, free], _, .rollback s .unspecified free, rfl⟩

theorem no_early_retirement (history : Trace a initial s) (retired : s.retired = true) :
    s.settled = true ∧ s.slot ≠ none := by
  have h := reachable history
  exact ⟨h.collected retired, h.resolved (h.collected retired)⟩

theorem no_partial_result (history : Trace a initial s) {ts : Nat}
    (won : s.slot = some (.committed ts)) (db : KV.Database) (readTime : Nat)
    (afterCommit : ts ≤ readTime) (key : KV.PhysicalKey) :
    KV.visibleIntent (db key) a.id.incarnation a.start readTime
      ((pending a s).provisional key) (.terminal (.committed ts)) =
      .ok (KV.applyAll db a.request ⟨a.id.incarnation, ts⟩ key) :=
  KV.committed_transaction_reads_as_atomic_write_set (pending a s) db
    a.id.coordinator ts readTime rfl ((reachable history).committed ts won) afterCommit key

end Hitch.AtomicCommit
