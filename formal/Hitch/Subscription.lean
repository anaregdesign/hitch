import Hitch.MessageProgress

/-!
# Subscription policy and progress (#139, #140)

Positions are exclusive offsets on one Topic partition. A number used as
an identity denotes its entire authenticated scope, including incarnation.
Tokens distinguish assignments, and equality of committed state denotes an
exact preimage check. Arithmetic requires rejection before machine overflow.
We assume the same complete quorum prefix and immutable event identities as
MessageProgress. These proofs do not establish the Go implementation, wall
clock accuracy, client honesty or a bound on recovery time.
-/
namespace Hitch.Messaging.Subscription

open Hitch.Messaging.Progress

/-! The configured set includes protected subscriptions with no durable
position yet. Replay history can extend the retained suffix, but expiry and
byte pressure cannot cross a protection pin. -/
structure Position where
  protect : Bool
  cursor : Option Nat
  quarantine : Option Nat
  deriving DecidableEq

def Position.pin (p : Position) : Option Nat :=
  if p.protect then some (p.cursor.getD 0) else none

def floor (candidate : Nat) (groups : List Position) :=
  Protected.floor candidate (groups.filterMap Position.pin ++ groups.filterMap Position.quarantine)

theorem reclaim_iff (candidate n : Nat) (groups : List Position) :
    n ≤ floor candidate groups ↔ n ≤ candidate ∧
      (∀ g ∈ groups, g.protect = true → n ≤ g.cursor.getD 0) ∧
      (∀ g ∈ groups, ∀ q, g.quarantine = some q → n ≤ q) := by
  rw [floor, Protected.reclaim_iff]
  constructor
  · rintro ⟨bound, pins⟩
    refine ⟨bound, fun g mem h => ?_, fun g mem q h => ?_⟩
    · exact pins _ (List.mem_append_left _ (List.mem_filterMap.mpr ⟨g, mem, by simp [Position.pin, h]⟩))
    · exact pins _ (List.mem_append_right _ (List.mem_filterMap.mpr ⟨g, mem, h⟩))
  · rintro ⟨bound, pins, held⟩
    refine ⟨bound, fun _ mem => ?_⟩
    rcases List.mem_append.mp mem with mem | mem
    · obtain ⟨g, inSet, pin⟩ := List.mem_filterMap.mp mem
      by_cases h : g.protect = true
      · simp [Position.pin, h] at pin
        exact pin ▸ pins g inSet h
      · simp [Position.pin, h] at pin
    · obtain ⟨g, inSet, pin⟩ := List.mem_filterMap.mp mem
      exact held g inSet _ pin

theorem missing_pins_zero (candidate : Nat) (groups : List Position)
    (missing : ⟨true, none, none⟩ ∈ groups) : floor candidate groups = 0 := by
  have h := ((reclaim_iff candidate _ groups).mp (Nat.le_refl _)).2.1 _ missing rfl
  exact Nat.eq_zero_of_le_zero h

theorem replay_is_not_a_pin (candidate : Nat) (groups : List Position) (next : Option Nat) :
    floor candidate (⟨false, next, none⟩ :: groups) = floor candidate groups := by
  simp [floor, Position.pin]

theorem expiry_alone_loses_protected_data :
    let groups : List Position := [⟨false, some 2, none⟩, ⟨true, some 1, none⟩]
    floor 2 groups = 1 ∧ floor 2 groups < 2 := by decide

-- Even a complete payload sweep must retain the source handoff proof.
theorem mixed_trim_preserves_handoff {s : State} (inv : Sound s)
    (d candidate : Nat) (groups : List Position) :
    let t := trimmed s d (floor candidate groups)
    Sound t ∧ (t.dst d).receipt = (s.dst d).receipt ∧
    ∀ g ∈ groups, g.protect = true → (t.dst d).low ≤ g.cursor.getD 0 := by
  refine ⟨trimmed_sound inv _ _, by simp [trimmed, put, Log.receipt], ?_⟩
  simpa [trimmed, put] using
    ((reclaim_iff candidate _ groups).mp (Nat.le_refl _)).2.1

theorem quarantine_floor (candidate q : Nat) (groups : List Position) (g : Position)
    (member : g ∈ groups) (held : g.quarantine = some q) :
    floor candidate groups ≤ q :=
  ((reclaim_iff candidate _ groups).mp (Nat.le_refl _)).2.2 g member q held

theorem cursor_alone_loses_quarantine :
    floor 3 [⟨true, some 3, some 1⟩] = 1 ∧
    floor 3 [⟨true, some 3, none⟩] = 3 := by decide

-- Costs measure canonical encoded bytes. A full partition cannot trade
-- a protected event for an incoming row, even with spare Outbox budget.
def admit (cap pinned incoming : Nat) : Option Nat :=
  if pinned + incoming ≤ cap then some (pinned + incoming) else none

theorem outage_bound (cap pinned rate duration : Nat) :
    admit cap pinned (rate * duration) = none ↔ cap < pinned + rate * duration := by
  simp [admit]

theorem catchup_requires_surplus (backlog incoming processed : Nat)
    (lag : 0 < backlog) :
    backlog + incoming - processed < backlog ↔ incoming < processed := by omega

/-! Both time seek and filtering need a contiguous prefix. Counting all
eligible skips would jump over pending work. -/
private theorem firstStop {α : Type} (skip : α → Bool) (xs : List α) :
    (∀ x ∈ xs.takeWhile skip, skip x = true) ∧
    (∀ x rest, xs.dropWhile skip = x :: rest → skip x = false) := by
  induction xs with
  | nil => simp
  | cons x xs ih =>
    by_cases h : skip x = true
    · rw [List.takeWhile_cons_of_pos h, List.dropWhile_cons_of_pos h]
      exact ⟨fun y mem => (List.mem_cons.mp mem).elim (fun eq => eq.symm ▸ h) (ih.1 y), ih.2⟩
    · simp [List.takeWhile_cons_of_neg h, List.dropWhile_cons_of_neg h, h]

inductive SeekResult where
  | expired | pastTail | found (offset : Nat)
  deriving DecidableEq

def seek (low tail offset : Nat) : SeekResult :=
  if offset < low then .expired
  else if tail < offset then .pastTail
  else .found offset

theorem exact_seek (low tail offset n : Nat) :
    seek low tail offset = .found n ↔ low ≤ offset ∧ offset ≤ tail ∧ n = offset := by
  unfold seek
  split <;> try split
  all_goals simp_all <;> omega

theorem expired_seek (low tail offset : Nat) :
    seek low tail offset = .expired ↔ offset < low := by
  unfold seek
  split <;> try split
  all_goals simp_all

-- A certified time boundary requires all reclaimed rows to precede the
-- requested time. The retained timestamps are in acceptance order.
def timeIndex (low target : Nat) (retained : List Nat) :=
  low + (retained.takeWhile (fun t => decide (t < target))).length

theorem first_at_time (low target : Nat) (retained : List Nat) :
    ∃ before after, retained = before ++ after ∧
      timeIndex low target retained = low + before.length ∧
      (∀ t ∈ before, t < target) ∧
      (∀ t rest, after = t :: rest → target ≤ t) := by
  have h := firstStop (fun t => decide (t < target)) retained
  refine ⟨_, _, List.takeWhile_append_dropWhile.symm, rfl, ?_, ?_⟩
  · simpa using h.1
  · simpa using h.2

theorem reclaimed_time_safe (removed kept : List Nat) (target : Nat)
    (past : ∀ t ∈ removed, t < target) :
    timeIndex removed.length target kept = timeIndex 0 target (removed ++ kept) := by
  induction removed with
  | nil => rfl
  | cons x xs ih =>
    have h : x < target := past x (by simp)
    have rest := ih (fun t mem => past t (List.mem_cons_of_mem _ mem))
    simp [timeIndex, h] at rest ⊢
    omega

theorem boundary_tie_ambiguous :
    timeIndex 0 10 [10, 10] = 0 ∧ timeIndex 1 10 [10] = 1 := by decide

-- Excluding a record is a subscription-local predicate on immutable fields.
inductive Kind where
  | publication | changePut | changeDelete
  deriving DecidableEq

structure Fields where
  key : List UInt8
  kind : Kind
  deriving DecidableEq

structure Selector where
  keyPrefix : List UInt8
  kind : Option Kind
  deriving DecidableEq

def matchesEvent (p : Selector) (x : Fields) : Bool :=
  decide (x.key.take p.keyPrefix.length = p.keyPrefix) &&
    (p.kind.isNone || decide (p.kind = some x.kind))

theorem matches_iff (p : Selector) (x : Fields) :
    matchesEvent p x = true ↔ x.key.take p.keyPrefix.length = p.keyPrefix ∧
      (p.kind = none ∨ p.kind = some x.kind) := by
  simp [matchesEvent]

def excluded (p : Selector) (x : Fields) := !(matchesEvent p x)

def skipPrefix (p : Selector) (g : Window) (remaining : List Fields) :=
  if g.ranges.isEmpty then
    {g with next := g.next + (remaining.takeWhile (excluded p)).length}
  else g

theorem outstanding_blocks_filter (p : Selector) (g : Window) (xs : List Fields)
    (pending : g.ranges ≠ []) : skipPrefix p g xs = g := by
  simp [skipPrefix, pending]

theorem filter_prefix (p : Selector) (g : Window) (xs : List Fields)
    (idle : g.ranges = []) :
    ∃ skipped rest, xs = skipped ++ rest ∧
      (∀ x ∈ skipped, matchesEvent p x = false) ∧
      (∀ x more, rest = x :: more → matchesEvent p x = true) ∧
      (skipPrefix p g xs).next = g.next + skipped.length ∧
      xs.filter (matchesEvent p) = rest.filter (matchesEvent p) := by
  have h := firstStop (excluded p) xs
  have none : ∀ x ∈ xs.takeWhile (excluded p), matchesEvent p x = false := by
    simpa [excluded] using h.1
  refine ⟨_, _, List.takeWhile_append_dropWhile.symm, none, ?_, ?_, ?_⟩
  · simpa [excluded] using h.2
  · simp [skipPrefix, idle]
  · have eq : (xs.takeWhile (excluded p)).filter (matchesEvent p) = [] :=
      List.filter_eq_nil_iff.mpr (by simpa using none)
    calc
      _ = ((xs.takeWhile (excluded p)) ++ xs.dropWhile (excluded p)).filter (matchesEvent p) :=
        by rw [List.takeWhile_append_dropWhile]
      _ = _ := by rw [List.filter_append, eq, List.nil_append]

theorem count_nonmatches_can_skip_a_match :
    let xs : List Bool := [true, false]
    (xs.takeWhile (!·)).length = 0 ∧ (xs.filter (!·)).length = 1 ∧ xs.head? = some true := by decide

def seekTime (low target : Nat) (kept : List Nat) : SeekResult :=
  if low > 0 ∧ kept.head?.all (fun first => decide (target ≤ first)) then .expired
  else .found (timeIndex low target kept)

theorem trimmed_time_ambiguous (low target : Nat) (kept : List Nat) (trimmedPrefix : low > 0) :
    seekTime low target kept = .expired ↔
      kept = [] ∨ ∃ t ts, kept = t :: ts ∧ target ≤ t := by
  cases kept <;> simp [seekTime, trimmedPrefix]

-- The partition acceptance clock is monotonic. In particular every pruned
-- time is no newer than the first retained timestamp.
theorem accepted_time_is_global (removed kept : List Nat) (target n : Nat)
    (ordered : ∀ t ∈ removed, ∀ x ∈ kept, t ≤ x)
    (ok : seekTime removed.length target kept = .found n) :
    n = timeIndex 0 target (removed ++ kept) ∧
    removed.length ≤ n ∧ n ≤ removed.length + kept.length := by
  unfold seekTime at ok
  split at ok
  · contradiction
  · rename_i guard
    have past : ∀ t ∈ removed, t < target := by
      intro t ht
      have nonempty := List.length_pos_of_mem ht
      cases kept with
      | nil => simp [nonempty] at guard
      | cons x xs =>
        have h := ordered t ht x (by simp)
        simp [nonempty] at guard
        omega
    cases ok
    refine ⟨reclaimed_time_safe _ _ _ past, Nat.le_add_right .., Nat.add_le_add_left ?_ _⟩
    have size := congrArg List.length
      (List.takeWhile_append_dropWhile (p := fun t => decide (t < target)) (l := kept))
    rw [List.length_append] at size
    exact Nat.le.intro size

/-! An immutable route is the unit of key order. Rehashing a live source
can bypass the unique previous destination receipt, even when all subscriber
cursors at the old destination have caught up. -/
structure Cut where
  stopped : Bool
  prepared : Nat
  pending : Nat
  unsettled : Nat
  lag : Nat
  quarantined : Nat
  deriving DecidableEq

def migrate (before after : Nat) (cut : Cut) : Bool :=
  decide (before ≠ after) && cut.stopped &&
    decide (cut.prepared + cut.pending + cut.unsettled + cut.lag + cut.quarantined = 0)

theorem migration_requires_drain (before after : Nat) (cut : Cut) :
    migrate before after cut = true ↔ before ≠ after ∧ cut.stopped = true ∧
      cut.prepared = 0 ∧ cut.pending = 0 ∧ cut.unsettled = 0 ∧ cut.lag = 0 ∧
      cut.quarantined = 0 := by
  simp [migrate, and_assoc]

def duplicateOnRehash (hash oldCount newCount : Nat) :=
  let old := hash % oldCount
  let dest := hash % newCount
  -- Lost success reply. Only the old destination has the receipt.
  let accepted := fun d => if d = old then 1 else 0
  accepted old + if accepted dest = 0 then 1 else 0

theorem rehash_before_retirement_duplicates :
    duplicateOnRehash 5 2 2 = 1 ∧ duplicateOnRehash 5 2 3 = 2 ∧
      migrate 0 1 ⟨true, 0, 1, 1, 0, 0⟩ = false := by decide

/-! A3. The controller scores the authenticated worker identity (principal,
consumer) with the partition. Score order here includes a stable tie break.
The discovery roster is an input. This model does not detect process failure. -/
structure Worker where
  principal : Nat
  consumer : Nat
  deriving DecidableEq

abbrev Score := Worker → Nat

def pick (score : Score) (worker : Worker) : Option Worker → Option Worker
  | none => some worker
  | some w => if score worker < score w then some w else some worker

def winner (score : Score) (workers : List Worker) :=
  workers.foldr (pick score) none

theorem parks_iff (score : Score) (workers : List Worker) :
    winner score workers = none ↔ workers = [] := by
  cases workers with
  | nil => simp [winner]
  | cons w ws =>
    change pick score w (winner score ws) = none ↔ _
    cases winner score ws <;> simp [pick]
    split <;> simp

theorem assigned_maximum {score : Score} {workers : List Worker} {w : Worker}
    (assigned : winner score workers = some w) :
    w ∈ workers ∧ ∀ x ∈ workers, score x ≤ score w := by
  induction workers generalizing w with
  | nil => contradiction
  | cons x xs ih =>
    change pick score x (winner score xs) = some w at assigned
    cases h : winner score xs with
    | none =>
      rw [h] at assigned
      cases assigned
      rw [(parks_iff ..).mp h]
      simp
    | some y =>
      obtain ⟨mem, best⟩ := ih h
      rw [h, pick] at assigned
      split at assigned
      · rename_i lt
        cases assigned
        refine ⟨List.mem_cons_of_mem _ mem, fun _ hz => ?_⟩
        rcases List.mem_cons.mp hz with rfl | hz
        · exact Nat.le_of_lt lt
        · exact best _ hz
      · rename_i ge
        cases assigned
        refine ⟨by simp, fun _ hz => ?_⟩
        rcases List.mem_cons.mp hz with rfl | hz
        · exact Nat.le_refl _
        · exact Nat.le_trans (best _ hz) (Nat.le_of_not_lt ge)

theorem discovery_order_irrelevant {score : Score} {xs ys : List Worker}
    (distinct : ∀ a b, score a = score b → a = b)
    (same : ∀ w, w ∈ xs ↔ w ∈ ys) :
    winner score xs = winner score ys := by
  cases hx : winner score xs <;> cases hy : winner score ys
  · rfl
  · rename_i y
    have mem := (same y).mpr (assigned_maximum hy).1
    simp [(parks_iff ..).mp hx] at mem
  · rename_i x
    have mem := (same x).mp (assigned_maximum hx).1
    simp [(parks_iff ..).mp hy] at mem
  · rename_i x y
    obtain ⟨mx, bx⟩ := assigned_maximum hx
    obtain ⟨my, by'⟩ := assigned_maximum hy
    exact congrArg some (distinct x y (Nat.le_antisymm (by' x ((same x).mp mx)) (bx y ((same y).mpr my))))

/-! A2/A3/A4. The key of a Row is fixed to one cluster, Topic, partition
and Group. Admin is a canonical request, including actor, reason and any
additional immutable fields summarized by extra. A controller is trusted
to provide the discovery order and winner. Requests are well formed,
with valid policy, grants and slot budget. Resolve sought times and the
effective replay interval against the same preimage. Creation uses the
new policy's horizon. Promotion checks the previous reader's horizon. -/
inductive Assignment where
  | unmanaged | managed (worker : Option Worker)
  deriving DecidableEq

inductive Action where
  | create (offset : Nat) (protect : Bool) (selector : Selector)
  | edit (protect : Bool) (selector : Selector)
  | remove
  | reset (offset : Nat)
  | assign (membership : Nat) (worker : Option Worker)
  | release (event : Nat)
  deriving DecidableEq

structure Admin where
  actor : Nat
  reason : Nat
  extra : Nat
  incarnation : Nat
  revision : Nat
  expectedNext : Option Nat
  releaseProtection : Bool
  action : Action
  deriving DecidableEq

structure Audit where
  request : Admin
  before : Nat
  after : Nat
  deriving DecidableEq

structure Row where
  incarnation : Nat
  revision : Nat
  generation : Nat
  membership : Nat
  assignment : Assignment
  active : Bool
  protect : Bool
  selector : Selector
  window : Window
  -- The offset and exact event identity of a quarantined row.
  held : Option (Nat × Nat)
  audit : Option Audit
  deriving DecidableEq

def grant (s : Row) (q : Admin) :=
  q.releaseProtection && decide (q.expectedNext = some s.window.next)

def cursorCheck (s : Row) (q : Admin) :=
  (q.expectedNext.isNone && !q.releaseProtection) || decide (q.expectedNext = some s.window.next)

def allowed (s : Row) (q : Admin) (low tail : Nat) : Bool :=
  match q.action with
  | .create offset _ _ => !s.active && s.held.isNone && decide (low ≤ offset ∧ offset ≤ tail)
  | .edit protect selector =>
    s.active && s.held.isNone && decide (selector = s.selector) &&
      (!protect || decide (low ≤ s.window.next)) &&
      (!s.protect || protect || grant s q)
  | .remove => s.active && s.held.isNone && (!s.protect || grant s q)
  | .reset offset =>
    s.active && s.held.isNone && decide (q.expectedNext = some s.window.next) &&
      decide (low ≤ offset ∧ offset ≤ tail) &&
      (!s.protect || decide (offset ≤ s.window.next) || grant s q)
  | .assign rev _ => s.active && decide (s.membership < rev)
  | .release id => s.active && s.held.any (fun h => decide (h.2 = id)) && grant s q

def invalidate (s : Row) (offset : Nat) : Row :=
  {s with generation := s.generation + 1, window := {fence s.window 0 0 with next := offset}}

def modify (s : Row) (action : Action) : Row :=
  match action with
  | .create offset protect selector =>
      {invalidate s offset with
        active := true, protect, selector, membership := 0, assignment := .unmanaged}
  | .edit protect _ => {invalidate s s.window.next with protect}
  | .remove =>
      {invalidate s s.window.next with
        active := false, protect := false, membership := 0, assignment := .unmanaged}
  | .reset offset => invalidate s offset
  | .assign rev worker =>
      let target := Assignment.managed worker
      let updated := if s.assignment = target then s else invalidate s s.window.next
      {updated with membership := rev, assignment := target}
  | .release _ => {s with held := none}

def applyAdmin (s : Row) (q : Admin) : Row :=
  let t := modify s q.action
  {t with revision := s.revision + 1, audit := some ⟨q, s.window.next, t.window.next⟩}

def control (s : Row) (q : Admin) (operator : Bool) (low tail : Nat) : Option Row :=
  if operator ∧ q.incarnation = s.incarnation then
    if s.audit.map Audit.request = some q then some s
    else if q.revision = s.revision ∧ cursorCheck s q ∧ allowed s q low tail then some (applyAdmin s q)
    else none
  else none

theorem control_authority {s t : Row} {q : Admin} {operator : Bool} {low tail : Nat}
    (ok : control s q operator low tail = some t) :
    operator = true ∧ q.incarnation = s.incarnation ∧
    ((s.audit.map Audit.request = some q ∧ t = s) ∨
      (q.revision = s.revision ∧ cursorCheck s q = true ∧ allowed s q low tail = true ∧
        t = applyAdmin s q ∧ t.revision = s.revision + 1 ∧
        t.audit = some ⟨q, s.window.next, t.window.next⟩)) := by
  unfold control at ok
  split at ok
  · rename_i authorised
    refine ⟨authorised.1, authorised.2, ?_⟩
    split at ok
    · rename_i same
      cases ok
      exact .inl ⟨same, rfl⟩
    · split at ok
      · rename_i check
        cases ok
        exact .inr ⟨check.1, check.2.1, check.2.2, rfl, rfl, rfl⟩
      · contradiction
  · contradiction

private theorem incarnation_unchanged (s : Row) (q : Admin) :
    (applyAdmin s q).incarnation = s.incarnation := by
  change (modify s q.action).incarnation = _
  cases q.action <;> simp [modify, invalidate]
  split <;> rfl

theorem control_lost_reply (s : Row) (q : Admin) (low tail : Nat)
    (current : q.incarnation = s.incarnation) :
    control (applyAdmin s q) q true low tail = some (applyAdmin s q) := by
  unfold control
  rw [incarnation_unchanged]
  simp [current, applyAdmin]

theorem competing_control_fenced (s : Row) (q delayed : Admin) (low tail : Nat)
    (stale : delayed.revision ≤ s.revision) (different : delayed ≠ q) :
    control (applyAdmin s q) delayed true low tail = none := by
  have neq : delayed.revision ≠ s.revision + 1 := by omega
  simp [control, applyAdmin, Ne.symm different, neq]

theorem restore_fences_even_exact_retry (s : Row) (q : Admin) (low tail : Nat)
    (old : q.incarnation ≠ s.incarnation) :
    control s q true low tail = none := by simp [control, old]

theorem protected_release_requires_cursor (s : Row) (q : Admin) (low tail : Nat)
    (pin : s.protect = true)
    (loss : q.action = .remove ∨ (∃ f, q.action = .edit false f) ∨
      (∃ n, q.action = .reset n ∧ s.window.next < n))
    (ok : allowed s q low tail = true) :
    q.releaseProtection = true ∧ q.expectedNext = some s.window.next ∧ s.held = none := by
  rcases loss with h | ⟨f, h⟩ | ⟨n, h, forward⟩
  · simp [allowed, h, pin, grant] at ok
    exact ⟨ok.2.1, ok.2.2, ok.1.2⟩
  · simp [allowed, h, pin, grant] at ok
    exact ⟨ok.2.1, ok.2.2, ok.1.1.2⟩
  · simp [allowed, h, pin, grant, Nat.not_le_of_lt forward] at ok
    exact ⟨ok.2.1, ok.2.2, ok.1.1.1.2⟩

theorem seek_requires_current_position (s : Row) (q : Admin) (low tail n : Nat)
    (act : q.action = .reset n) (ok : allowed s q low tail = true) :
    q.expectedNext = some s.window.next ∧ low ≤ n ∧ n ≤ tail ∧
    (applyAdmin s q).window.next = n ∧ (applyAdmin s q).window.ranges = [] ∧
    (applyAdmin s q).generation = s.generation + 1 := by
  simp [allowed, act] at ok
  simp [applyAdmin, act, modify, invalidate, fence, ok.1.1.2, ok.1.2]

theorem selector_change_rejected (s : Row) (q : Admin) (low tail : Nat)
    (protect : Bool) (f : Selector) (act : q.action = .edit protect f)
    (changed : f ≠ s.selector) : allowed s q low tail = false := by
  simp [allowed, act, changed]

theorem held_blocks_redefinition (s : Row) (q : Admin) (low tail : Nat)
    (held : s.held ≠ none) (ok : allowed s q low tail = true) :
    (∃ rev w, q.action = .assign rev w) ∨
      (∃ id offset, q.action = .release id ∧ s.held = some (offset, id) ∧
        q.releaseProtection = true ∧ q.expectedNext = some s.window.next) := by
  obtain ⟨⟨offset, id⟩, eq⟩ := Option.ne_none_iff_exists'.mp held
  cases h : q.action <;> simp [allowed, h, eq, grant] at ok ⊢
  exact ⟨ok.1.2, ok.2⟩

theorem membership_monotone (s : Row) (q : Admin) (low tail rev : Nat)
    (worker : Option Worker) (act : q.action = .assign rev worker)
    (ok : allowed s q low tail = true) :
    s.membership < rev ∧ (applyAdmin s q).membership = rev ∧
      (applyAdmin s q).held = s.held ∧ (applyAdmin s q).window.next = s.window.next := by
  simp [allowed, act] at ok
  simp [applyAdmin, act, modify, ok.2]
  split <;> simp [invalidate]

theorem same_winner_keeps_tokens (s : Row) (q : Admin) (rev : Nat)
    (worker : Option Worker) (act : q.action = .assign rev worker)
    (same : s.assignment = .managed worker) :
    (applyAdmin s q).window = s.window ∧
    (applyAdmin s q).generation = s.generation := by
  simp [applyAdmin, act, modify, same]

theorem takeover_fences_tokens (s : Row) (q : Admin) (rev now : Nat)
    (worker : Option Worker) (act : q.action = .assign rev worker)
    (changed : s.assignment ≠ .managed worker) (r : Request) (old : r.epoch ≤ s.window.epoch) :
    (applyAdmin s q).generation = s.generation + 1 ∧
    acknowledge (applyAdmin s q).window r now = none ∧
    (applyAdmin s q).window.next = s.window.next := by
  simpa [applyAdmin, act, modify, changed, invalidate, fence] using
    (stale_token s.window r now 0 0 old).1

theorem reuse_fences_generation (s : Row) (drop create : Admin) (offset : Nat)
    (protect : Bool) (selector : Selector) :
    let retired := applyAdmin s {drop with action := .remove}
    let newGroup := applyAdmin retired {create with action := .create offset protect selector}
    retired.active = false ∧ newGroup.active = true ∧
      retired.assignment = .unmanaged ∧ newGroup.assignment = .unmanaged ∧
      newGroup.membership = 0 ∧ newGroup.generation = s.generation + 2 ∧
      newGroup.window.epoch = s.window.epoch + 2 ∧ newGroup.revision = s.revision + 2 := by
  simp [applyAdmin, modify, invalidate, fence]

-- A high roster revision from a former incarnation of the name cannot
-- replace an unmanaged subscription, even after the roster resets to zero.
theorem roster_cannot_cross_reuse (s : Row) (drop create old : Admin) (offset low tail rev : Nat)
    (protect : Bool) (selector : Selector) (w : Option Worker)
    (assignment : old.action = .assign rev w) (stale : old.revision ≤ s.revision) :
    let retired := applyAdmin s {drop with action := .remove}
    let newGroup := applyAdmin retired {create with action := .create offset protect selector}
    control newGroup old true low tail = none := by
  apply competing_control_fenced
  · exact Nat.le.step stale
  · intro same
    simp [same] at assignment

theorem promotion_requires_visible_cursor (s : Row) (q : Admin) (low tail : Nat) (f : Selector)
    (act : q.action = .edit true f) (ok : allowed s q low tail = true) :
    low ≤ s.window.next := by
  simp [allowed, act] at ok
  exact ok.2

theorem release_preserves_assignment (s : Row) (q : Admin) (id : Nat)
    (release : q.action = .release id) :
    let t := applyAdmin s q
    t.held = none ∧ t.revision = s.revision + 1 ∧ t.window = s.window ∧
      t.generation = s.generation ∧ t.assignment = s.assignment := by
  simp [applyAdmin, modify, release]

-- An independent command on partition A cannot instantaneously change B.
theorem controls_are_partition_local (a b : Row) (q : Admin) (d e : Nat)
    (different : e ≠ d) (same : a.generation = b.generation)
    (delete : q.action = .remove) :
    let changed := put (fun _ => b) d (applyAdmin a q)
    (changed d).generation ≠ (changed e).generation := by
  simp [put, different, applyAdmin, delete, modify, invalidate, same]


/-! A disconnected stream must recheck generation even if the same
principal and consumer win again. The authorization list is checked first. -/
def canSubscribe (s : Row) (worker : Worker) (generation : Nat) :=
  s.active && decide (generation = s.generation) &&
    decide (s.assignment = .unmanaged ∨ s.assignment = .managed (some worker))

theorem strict_designation (s : Row) (worker : Worker) (generation : Nat)
    (target : Option Worker) (managed : s.assignment = .managed target) :
    canSubscribe s worker generation = true ↔
      s.active = true ∧ generation = s.generation ∧ target = some worker := by
  simp [canSubscribe, managed, and_assoc]

theorem return_requires_resubscribe (s : Row) (a b : Worker) (i j : Nat)
    (old : s.assignment = .managed (some a)) (different : a ≠ b) :
    let departed := modify s (.assign i (some b))
    let returned := modify departed (.assign j (some a))
    canSubscribe returned a s.generation = false := by
  simp [canSubscribe, modify, old, different, Ne.symm different, invalidate]
  omega

/-! B1. A Nack names a whole, single-event head. The Store obtains
event identity from the immutable log at the current cursor. Its receipt
binds the caller, scope, epoch, token and reason. Exact retries can return
that receipt after the lease has been revoked. -/
structure Negative where
  incarnation : Nat
  worker : Worker
  scope : Nat
  epoch : Nat
  token : Nat
  reason : Nat
  deriving DecidableEq

def Negative.ack (r : Negative) : Request := ⟨r.scope, r.epoch, [r.token]⟩

structure Delivery where
  row : Row
  attempts : Nat
  last : Option Negative
  deriving DecidableEq

def atHead (g : Window) (token : Nat) : Bool :=
  g.ranges.head?.any (fun x => decide (x.token = token) && !x.done)

def nackable (s : Delivery) (r : Negative) (now limit : Nat) : Bool :=
  let g := s.row.window
  s.row.active && s.row.protect && decide (0 < limit) &&
    decide (authorized g r.ack now) && atHead g r.token &&
    g.ranges.head?.any (fun x => decide (x.events = 1))

def rejectHead (s : Delivery) (r : Negative) (limit event : Nat) : Option Delivery :=
  let w := fence s.row.window 0 0
  if s.attempts + 1 < limit then
    some ⟨{s.row with window := w}, s.attempts + 1, some r⟩
  else if s.row.held.isSome then none
  else
    some ⟨{s.row with window := {w with next := w.next + 1}, held := some (w.next, event)},
      0, some r⟩

def nack (s : Delivery) (r : Negative) (now limit event : Nat) : Option Delivery :=
  if r.incarnation ≠ s.row.incarnation then none
  else if s.last = some r then some s
  else if nackable s r now limit then rejectHead s r limit event
  else none

theorem nack_authority {s t : Delivery} {r : Negative} {now limit event : Nat}
    (ok : nack s r now limit event = some t) :
    r.incarnation = s.row.incarnation ∧
     ((s.last = some r ∧ t = s) ∨
       (s.row.active = true ∧ s.row.protect = true ∧ 0 < limit ∧
        authorized s.row.window r.ack now ∧ atHead s.row.window r.token = true ∧
        s.row.window.ranges.head?.any (fun x => decide (x.events = 1)) = true ∧
        rejectHead s r limit event = some t)) := by
  unfold nack at ok
  split at ok
  · contradiction
  · rename_i current
    refine ⟨by simpa using current, ?_⟩
    split at ok
    · rename_i dup
      cases ok
      exact .inl ⟨dup, rfl⟩
    · split at ok
      · rename_i valid
        simp [nackable, and_assoc] at valid
        exact .inr (by simp [valid, ok])
      · contradiction

theorem retry_revokes_window (s : Delivery) (r : Negative) (limit event : Nat)
    (below : s.attempts + 1 < limit) :
    ∃ t, rejectHead s r limit event = some t ∧
      t.row.window.next = s.row.window.next ∧ t.row.window.ranges = [] ∧
      t.row.window.epoch = s.row.window.epoch + 1 ∧
      t.attempts = s.attempts + 1 ∧ t.row.held = s.row.held := by
  simp [rejectHead, below, fence]

def Row.position (s : Row) : Position :=
  ⟨s.protect, some s.window.next, s.held.map Prod.fst⟩

theorem threshold_quarantines_atomically (s : Delivery) (r : Negative) (limit event : Nat)
    (reached : limit ≤ s.attempts + 1) (free : s.row.held = none) :
    ∃ t, rejectHead s r limit event = some t ∧
      t.row.window.next = s.row.window.next + 1 ∧ t.row.window.ranges = [] ∧
      t.row.window.epoch = s.row.window.epoch + 1 ∧ t.attempts = 0 ∧
      t.row.held = some (s.row.window.next, event) ∧
      ∀ candidate groups, t.row.position ∈ groups →
        floor candidate groups ≤ s.row.window.next := by
  unfold rejectHead
  simp only [Nat.not_lt_of_ge reached, free, Option.isSome_none, Bool.false_eq_true, ↓reduceIte]
  exact ⟨_, rfl, rfl, rfl, rfl, rfl, rfl,
    fun _ _ mem => quarantine_floor _ _ _ _ mem rfl⟩

theorem quarantine_full_blocks (s : Delivery) (r : Negative) (limit event : Nat)
    (reached : limit ≤ s.attempts + 1) (occupied : s.row.held ≠ none) :
    rejectHead s r limit event = none := by
  simp [rejectHead, Nat.not_lt_of_ge reached, occupied]

theorem nack_lost_reply {s t : Delivery} {r : Negative} {limit event : Nat}
    (current : r.incarnation = s.row.incarnation)
    (ok : rejectHead s r limit event = some t) (now any : Nat) :
    nack t r now limit any = some t := by
  unfold rejectHead at ok
  dsimp at ok
  split at ok
  · cases ok
    simp [nack, current]
  · split at ok
    · contradiction
    · cases ok
      simp [nack, current]


/-! B2. The ordered apply sees one data-shard image containing both KV
and Group state. A KV image and canonical conditional command are represented
by opaque identities. Evaluation returns none for errors, including failed
conditions and conflicts. The shard list covers every read and write.
An effect retry must match the exact token and effect payload. -/
structure Effect where
  scope : Nat
  epoch : Nat
  token : Nat
  command : Nat
  shards : List Nat
  deriving DecidableEq

def Effect.ack (r : Effect) : Request := ⟨r.scope, r.epoch, [r.token]⟩

structure Image where
  window : Window
  kv : Nat
  receipt : Option Effect
  deriving DecidableEq

abbrev Evaluate := Nat → Nat → Option Nat

def withEffect (s : Image) (r : Effect) (now shard : Nat) (evaluate : Evaluate) : Option Image :=
  if authorized s.window r.ack now ∧ (∀ d ∈ r.shards, d = shard) then
    if s.window.last = some [r.token] then
      if s.receipt = some r then some s else none
    else if atHead s.window r.token then
      (evaluate s.kv r.command).map (fun kv => ⟨advance s.window [r.token], kv, some r⟩)
    else none
  else none

theorem effect_atomic {s t : Image} {r : Effect} {now shard : Nat} {evaluate : Evaluate}
    (ok : withEffect s r now shard evaluate = some t) :
    authorized s.window r.ack now ∧ (∀ d ∈ r.shards, d = shard) ∧
    t.window.last = some [r.token] ∧ t.receipt = some r ∧
    ((s.window.last = some [r.token] ∧ s.receipt = some r ∧ t = s) ∨
      (s.window.last ≠ some [r.token] ∧ atHead s.window r.token = true ∧
       evaluate s.kv r.command = some t.kv ∧ t.window = advance s.window [r.token])) := by
  unfold withEffect at ok
  split at ok
  · rename_i check
    refine ⟨check.1, check.2, ?_⟩
    split at ok
    · rename_i duplicate
      split at ok
      · rename_i exactMatch
        cases ok
        exact ⟨duplicate, exactMatch, .inl ⟨duplicate, exactMatch, rfl⟩⟩
      · contradiction
    · rename_i fresh
      split at ok
      · rename_i head
        obtain ⟨kv, applied, eq⟩ := Option.map_eq_some_iff.mp ok
        cases eq
        exact ⟨rfl, rfl, .inr ⟨fresh, head, applied, rfl⟩⟩
      · contradiction
  · contradiction

theorem effect_closes_prefix {s t : Image} {r : Effect} {now shard : Nat} {evaluate : Evaluate}
    (ok : withEffect s r now shard evaluate = some t) (fresh : s.window.last ≠ some [r.token])
    (valid : layout s.window.next s.window.ranges) :
    s.window.next < t.window.next ∧
    ∃ closed rest, s.window.ranges = closed ++ rest ∧
      (∀ x ∈ closed, x.done = true ∨ x.token = r.token) ∧
      t.window.next = s.window.next + units closed := by
  rcases (effect_atomic ok).2.2.2.2 with dup | commit
  · exact absurd dup.1 fresh
  rw [commit.2.2.2]
  obtain ⟨a, b, parts, completedOnly, _, progress, _⟩ := prefix_only s.window [r.token]
  refine ⟨?_, a, b, parts, by simpa using completedOnly, progress⟩
  have head := commit.2.1
  cases h : s.window.ranges with
  | nil => simp [atHead, h] at head
  | cons x xs =>
    simp [atHead, h] at head
    rw [h, layout] at valid
    have first : completed [r.token] x = true := by simp [completed, head.1]
    simp [advance, h, List.takeWhile_cons_of_pos first, units]
    have pos := valid.1
    omega

theorem effect_lost_reply {s t : Image} {r : Effect} {now shard : Nat} {evaluate : Evaluate}
    (ok : withEffect s r now shard evaluate = some t) (again : Nat)
    (current : authorized t.window r.ack again) (any : Evaluate) :
    withEffect t r again shard any = some t := by
  obtain ⟨_, sameShard, token, receipt, _⟩ := effect_atomic ok
  simp [withEffect, current, token, receipt]
  exact sameShard

theorem effect_rebinding_rejected {s t : Image} {r : Effect} {now shard : Nat} {evaluate : Evaluate}
    (ok : withEffect s r now shard evaluate = some t) (other : Effect)
    (same : other.token = r.token) (different : other ≠ r) (again : Nat) :
    withEffect t other again shard evaluate = none := by
  obtain ⟨_, _, token, receipt, _⟩ := effect_atomic ok
  simp [withEffect, same, token, receipt, Ne.symm different]

theorem effect_rejects_remote (s : Image) (r : Effect) (now shard : Nat) (evaluate : Evaluate)
    (remote : ∃ d ∈ r.shards, d ≠ shard) :
    withEffect s r now shard evaluate = none := by
  have denied : ¬ (∀ d ∈ r.shards, d = shard) := by
    obtain ⟨d, mem, diff⟩ := remote
    exact fun h => diff (h d mem)
  simp [withEffect, denied]

theorem failed_condition_no_ack (s : Image) (r : Effect) (now shard : Nat) (evaluate : Evaluate)
    (fresh : s.window.last ≠ some [r.token]) (failed : evaluate s.kv r.command = none) :
    withEffect s r now shard evaluate = none := by
  simp [withEffect, fresh, failed]

-- An independent shard can crash after either first write. With a
-- non-idempotent effect, retry after the opposite order applies it twice.
def splitUpdate (offset value : Nat) (ackFirst : Bool) :=
  let crash := if ackFirst then (offset + 1, value) else (offset, value + 1)
  if crash.1 = offset then (offset + 1, crash.2 + 1) else crash

theorem split_writes_lose_or_duplicate :
    splitUpdate 0 0 true = (1, 0) ∧ splitUpdate 0 0 false = (1, 2) := by decide

end Hitch.Messaging.Subscription
