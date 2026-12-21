import Hitch.KV

/-! #190 and #191. The input groups contain distinct logical keys, sorted
    and partitioned by the SDK. Delivery and the current owners can change
    after Prewrite. Each delivered resolution uses the certified decision
    of the same attempt, as in KV.resolveSecondaryPushOrPull. -/

set_option autoImplicit false
namespace Hitch.Batch
open KV

/-- The first key anchors FinishPrimary. A group boundary never removes a key. -/
def targets (decision : Option Terminal) (first : List Key) (others : List (List Key)) :=
  if decision.isSome then first.drop 1 ++ others.flatten else []

theorem secondary_coverage (d : Terminal) (primary k : Key) (peers : List Key)
    (others : List (List Key)) (unique : primary ∉ peers ++ others.flatten) :
    k ∈ targets (some d) (primary :: peers) others ↔
      k ∈ (primary :: peers) ++ others.flatten ∧ k ≠ primary := by
  by_cases same : k = primary
  · subst k
    simpa [targets] using unique
  · simp [targets, same]

theorem unknown_no_push (first : List Key) (others : List (List Key)) :
    targets none first others = [] := by rfl

theorem primary_batch_witness :
    targets (some (.committed 20)) [[1],[2]] [[[3]]] = [[2],[3]] ∧
    targets (some (.rolledBack .unspecified)) [[1],[2]] [] = [[2]] := by decide

/-- A successful push or recovery clears its keys. A lost request has an
    empty delivery list. This tracks outstanding work for one fixed attempt. -/
def remaining (todo delivered : List Key) := todo.filter (· ∉ delivered)

theorem recovery_after_partial_delivery (todo sent recovered : List Key) :
    remaining (remaining todo sent) recovered = remaining todo (sent ++ recovered) := by
  simp [remaining, List.filter_filter, Bool.and_comm]

theorem complete_recovery (todo sent : List Key) :
    remaining (remaining todo sent) todo = [] := by
  rw [recovery_after_partial_delivery]
  simp [remaining, List.filter_eq_nil_iff]
  exact fun _ present _ => present

inductive Action where
  | read | split | validate | rejectView
  deriving DecidableEq

/-- The single-shard hint can change a cross-shard success into a rejection,
    but never permits an inconsistent result from a successful BatchGet RPC. -/
def dispatch (cross hinted hasView : Bool) : Action :=
  if !cross then .read
  else if hasView then .rejectView
  else if hinted then .split else .validate

theorem validate_iff (cross hinted hasView : Bool) :
    dispatch cross hinted hasView = .validate ↔
      cross = true ∧ hinted = false ∧ hasView = false := by
  cases cross <;> cases hinted <;> cases hasView <;> decide

theorem independent_split : dispatch true true false = .split := by rfl

theorem view_preserved (hinted : Bool) : dispatch true hinted true = .rejectView := by rfl

/-- Each retry strictly reduces the chunk size. Results concatenate in
    the same order regardless of the observations made by either half. -/
theorem split_progress (keys : List Key) (many : 2 ≤ keys.length) :
    let mid := (keys.length + 1) / 2
    (keys.take mid).length < keys.length ∧ (keys.drop mid).length < keys.length ∧
      keys.take mid ++ keys.drop mid = keys := by
  simp only [List.length_take, List.length_drop, List.take_append_drop, and_true]
  omega

end Hitch.Batch
