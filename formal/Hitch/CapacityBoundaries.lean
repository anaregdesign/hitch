import Hitch.StoreWALBoundaries
import Hitch.Topology

/-!
# Capacity and placement boundaries (#113)

Costs are integer ticks per *same successful work*, or work units per
interval, as indicated. All quantities are nonnegative and unbounded.
Each comparison is conditional on its model. The results do not supply
measurements, independence of hardware, or liveness of a Raft deployment.
-/

namespace Hitch.CapacityBoundaries

set_option autoImplicit false

open Topology

/-! ## Splitting one serial lane into two independent lanes

The old lane handles left and right work serially. Shared work overlaps
both lanes. Additional, non-overlapping cost (including any new 2PC work)
is charged once per batch. Allow a change in shared work after the split.
-/

def serialTime (left right shared : Nat) := max shared (left + right)

def splitTime (left right shared extra : Nat) :=
  max shared (max left right) + extra

theorem split_improves_iff (l r oldShared newShared e : Nat) :
    splitTime l r newShared e < serialTime l r oldShared ↔
    newShared + e < serialTime l r oldShared ∧
    l + e < serialTime l r oldShared ∧ r + e < serialTime l r oldShared := by
  unfold splitTime
  omega

/-- The two bounds are tight. A hot key alone or a saturated shared
    resource rules out any strict gain with unchanged shared work. -/
theorem fixed_shared_split_iff (l r shared e : Nat) :
    splitTime l r shared e < serialTime l r shared ↔
      e < min l r ∧ shared + e < l + r := by
  unfold splitTime serialTime
  omega

theorem split_break_even_iff (l r shared e : Nat) :
    splitTime l r shared e = serialTime l r shared ↔
      e = min (min l r) (l + r - shared) := by
  unfold splitTime serialTime
  omega

/-- A supplied capacity improvement cannot increase completions if
    offered work already fits. Counts have the same observation horizon. -/
theorem completions_improve_iff (demand oldCapacity newCapacity : Nat) :
    min demand oldCapacity < min demand newCapacity ↔
      oldCapacity < demand ∧ oldCapacity < newCapacity := by omega

/-! ## Amortization of a split or move

Compare two plans for the same n future batches. Charge setup (copy,
catch-up, fences and lost work, expressed in the same cost units) once.
-/

def worthwhile (oldCost newCost setup n : Nat) :=
  setup + n * newCost < n * oldCost

theorem payback_iff (oldCost newCost setup n : Nat) :
    worthwhile oldCost newCost setup n ↔ setup < n * (oldCost - newCost) := by
  unfold worthwhile
  rw [Nat.mul_sub]
  omega

theorem payback_horizon_iff (oldCost newCost setup n : Nat) :
    worthwhile oldCost newCost setup n ↔
      newCost < oldCost ∧ setup / (oldCost - newCost) < n := by
  rw [payback_iff]
  by_cases gain : newCost < oldCost
  · rw [Nat.div_lt_iff_lt_mul (by omega : 0 < oldCost - newCost)]
    simp [gain]
  · simp [Nat.sub_eq_zero_of_le (Nat.le_of_not_gt gain), gain]

theorem eventual_payback_iff (oldCost newCost setup : Nat) :
    (∃ n, worthwhile oldCost newCost setup n) ↔ newCost < oldCost := by
  constructor
  · rintro ⟨n, h⟩
    exact ((payback_horizon_iff ..).mp h).1
  · intro gain
    exact ⟨setup / (oldCost - newCost) + 1, (payback_horizon_iff ..).mpr ⟨gain, by omega⟩⟩

theorem finite_split_gain_iff (l r shared e setup n : Nat) :
    worthwhile (serialTime l r shared) (splitTime l r shared e) setup n ↔
    e < min l r ∧ shared + e < l + r ∧
      setup / (serialTime l r shared - splitTime l r shared e) < n := by
  rw [payback_horizon_iff, fixed_shared_split_iff, and_assoc]

/-- Local voter count is a proxy, not throughput. At planning time the child
    will add one voter on the source. At admission that voter already counts. -/
theorem move_reduces_peak_iff (source destination : Nat) :
    max (source - 1) (destination + 1) < max source destination ↔
      destination + 1 < source := by omega

theorem before_child_reduces_peak_iff (source destination : Nat) :
    max source (destination + 1) < max (source + 1) destination ↔
      destination < source := by omega

theorem unit_gap_only_swaps_counts (d : Nat) :
    (d + 1 - 1, d + 1) = (d, d + 1) ∧
    max (d + 1 - 1) (d + 1) = max (d + 1) d := by simp

/-- A promoted voter already appears in the current route. Count it
    exactly once through both the learner and promotion phases. -/
def projectedDestination (published : Nat) (promoted : Bool) : Nat :=
  if promoted then published else published + 1

theorem projection_stable_across_promotion (prior : Nat) :
    projectedDestination prior false = projectedDestination (prior + 1) true ∧
    projectedDestination (prior + 1) true < (prior + 1) + 1 := by
  simp [projectedDestination]

/-! ## Replication lag and compaction debt

A work-conserving server handles old debt and the interval's arrivals
before the next observation. No negative backlog or banked idle capacity.
-/

structure Interval where
  arrivals : Nat
  service : Nat
  deriving Repr

def step (debt : Nat) (w : Interval) := debt + w.arrivals - w.service

def backlog (debt : Nat) (trace : List Interval) := trace.foldl step debt

def incoming (trace : List Interval) := (trace.map Interval.arrivals).sum
def available (trace : List Interval) := (trace.map Interval.service).sum

/-- Every suffix matters, even if early idle service makes the total look
    sufficient. The bound covers the terminal observation only. -/
theorem backlog_bounded_iff (trace : List Interval) (debt limit : Nat) :
    backlog debt trace ≤ limit ↔
    debt + incoming trace ≤ available trace + limit ∧
    ∀ pre post, trace = pre ++ post → incoming post ≤ available post + limit := by
  induction trace generalizing debt with
  | nil =>
    simp [backlog, incoming, available]
  | cons w rest ih =>
    change backlog (step debt w) rest ≤ limit ↔ _
    rw [ih]
    have ha : incoming (w :: rest) = w.arrivals + incoming rest := by simp [incoming]
    have hs : available (w :: rest) = w.service + available rest := by simp [available]
    unfold step
    constructor
    · rintro ⟨bound, suffix⟩
      refine ⟨by omega, ?_⟩
      intro pre post eq
      cases pre with
      | nil =>
        simp only [List.nil_append] at eq
        subst post
        omega
      | cons a pre =>
        exact suffix pre post (List.cons.inj eq).2
    · rintro ⟨bound, suffix⟩
      have restBound := suffix [w] rest rfl
      refine ⟨by omega, ?_⟩
      intro pre post eq
      exact suffix (w :: pre) post (by simp [eq])

theorem idle_service_cannot_be_saved :
    let trace : List Interval := [⟨0, 4⟩, ⟨3, 0⟩]
    incoming trace < available trace ∧ backlog 0 trace = 3 := by decide

def steady (debt arrivals service : Nat) : Nat → Nat
  | 0 => debt
  | n + 1 => step (steady debt arrivals service n) ⟨arrivals, service⟩

theorem steady_closed_form (debt arrivals service n : Nat) :
    steady debt arrivals service n = debt + n * arrivals - n * service := by
  induction n with
  | zero => simp [steady]
  | succ n ih =>
    simp only [steady, step, ih, Nat.succ_mul]
    by_cases h : arrivals ≤ service
    · omega
    · have := Nat.mul_le_mul_left n (Nat.le_of_not_ge h)
      omega

theorem drains_by_iff (debt arrivals service n : Nat) :
    steady debt arrivals service n = 0 ↔ debt + n * arrivals ≤ n * service := by
  rw [steady_closed_form, Nat.sub_eq_zero_iff_le]

theorem positive_lag_drains_iff (debt arrivals service n : Nat) (lag : 0 < debt) :
    steady debt arrivals service n = 0 ↔ debt ≤ n * (service - arrivals) := by
  rw [drains_by_iff, Nat.mul_sub]
  omega

theorem catches_up_iff (debt arrivals service : Nat) (lag : 0 < debt) :
    (∃ n, steady debt arrivals service n = 0) ↔ arrivals < service := by
  constructor
  · rintro ⟨n, h⟩
    rw [positive_lag_drains_iff _ _ _ _ lag] at h
    by_cases bad : service ≤ arrivals
    · simp [Nat.sub_eq_zero_of_le bad] at h
      omega
    · omega
  · intro h
    refine ⟨debt, (positive_lag_drains_iff _ _ _ _ lag).mpr ?_⟩
    simpa using Nat.mul_le_mul_left debt (by omega : 1 ≤ service - arrivals)

theorem keeps_pace_iff (debt arrivals service : Nat) :
    (∀ n, steady debt arrivals service n ≤ debt) ↔ arrivals ≤ service := by
  constructor
  · intro h
    have first := h 1
    simp [steady, step] at first
    omega
  · intro h n
    rw [steady_closed_form]
    have := Nat.mul_le_mul_left n h
    omega

/-- Constant positive lag is stable but never catches up at equal rates. -/
theorem equality_preserves_lag (debt rate n : Nat) :
    steady debt rate rate n = debt := by
  rw [steady_closed_form]
  omega

theorem insufficient_service_unbounded (debt arrivals service : Nat)
    (overload : service < arrivals) (limit : Nat) :
    ∃ n, limit < steady debt arrivals service n := by
  refine ⟨limit + 1, ?_⟩
  rw [steady_closed_form]
  have h := Nat.mul_le_mul_left (limit + 1) overload
  rw [Nat.mul_succ] at h
  omega

/-- A successful catch-up observation needs a complete inspection, a nonempty unchanged group
    list and an eligible target for every group, in addition to both gauges.
    Metrics and leader progress are sampled separately under live writes. -/
def caughtUpSample (complete : Bool) (expected observed : List Nat) (eligible : Nat → Bool)
    (applyLag leaderless : Option Nat) : Bool :=
  complete && applyLag == some 0 && leaderless == some 0 && !expected.isEmpty &&
  observed == expected && observed.all eligible

theorem sample_iff (complete : Bool) (expected observed : List Nat) (eligible : Nat → Bool)
    (applyLag leaderless : Option Nat) :
    caughtUpSample complete expected observed eligible applyLag leaderless = true ↔
    complete = true ∧ applyLag = some 0 ∧ leaderless = some 0 ∧ expected ≠ [] ∧
    observed = expected ∧ ∀ group ∈ expected, eligible group = true := by
  simp [caughtUpSample, List.all_eq_true, and_assoc]
  grind

theorem small_lag_is_not_caught_up (n : Nat) :
    caughtUpSample true [1] [1] (fun _ => true) (some (n+1)) (some 0) = false ∧
    caughtUpSample true [1] [1] (fun _ => true) none (some 0) = false := by
  simp [caughtUpSample]

/-- No service during installation. Existing lag is the tail beyond the
    checkpoint, not the bytes contained in the checkpoint itself. -/
theorem catch_up_within_budget_iff (tail writes capacity install budget : Nat)
    (fits : install ≤ budget) :
    steady (tail + install * writes) writes capacity (budget - install) = 0 ↔
      tail + budget * writes ≤ (budget - install) * capacity := by
  rw [drains_by_iff, Nat.add_assoc, ← Nat.add_mul, Nat.add_sub_of_le fits]

/-- For positive lag after installation, meeting the deadline at some
    earlier instant and being caught up at the deadline are equivalent. -/
theorem catch_up_by_deadline_iff (tail writes capacity install budget : Nat)
    (fits : install ≤ budget) (lag : 0 < tail + install * writes) :
    (∃ n ≤ budget - install, steady (tail + install * writes) writes capacity n = 0) ↔
      tail + budget * writes ≤ (budget - install) * capacity := by
  rw [← catch_up_within_budget_iff _ _ _ _ _ fits]
  constructor
  · rintro ⟨n, before, clear⟩
    rw [positive_lag_drains_iff _ _ _ _ lag] at clear ⊢
    exact Nat.le_trans clear (Nat.mul_le_mul_right _ before)
  · exact fun h => ⟨_, Nat.le_refl _, h⟩

/-- Every term in the capacity budget must use the same physical work
    units. The write multiplier includes compaction work only. -/
def compactDebt (initial writes amplification total foreground n : Nat) :=
  steady initial (writes * amplification) (total - foreground) n

theorem compaction_keeps_pace_iff (initial writes amplification total foreground : Nat)
    (feasible : foreground ≤ total) :
    (∀ n, compactDebt initial writes amplification total foreground n ≤ initial) ↔
    foreground + writes * amplification ≤ total := by
  unfold compactDebt
  rw [keeps_pace_iff]
  omega

theorem compaction_bounded_iff (initial writes amplification total foreground : Nat)
    (feasible : foreground ≤ total) :
    (∃ bound, ∀ n, compactDebt initial writes amplification total foreground n ≤ bound) ↔
    foreground + writes * amplification ≤ total := by
  constructor
  · rintro ⟨bound, h⟩
    apply Classical.byContradiction
    intro bad
    obtain ⟨n, larger⟩ := insufficient_service_unbounded initial (writes * amplification)
      (total - foreground) (by omega) bound
    exact (Nat.not_lt_of_ge (h n)) larger
  · exact fun h => ⟨initial, (compaction_keeps_pace_iff _ _ _ _ _ feasible).mpr h⟩

theorem compaction_clears_iff (initial writes amplification total foreground : Nat)
    (dirty : 0 < initial) :
    (∃ n, compactDebt initial writes amplification total foreground n = 0) ↔
    foreground + writes * amplification < total := by
  unfold compactDebt
  rw [catches_up_iff _ _ _ dirty]
  omega

/-- Check counter bounds before adding the two disjoint categories.
    Other pressure, space and checkpoint gates remain mandatory. -/
def foregroundCompact (threshold old tombstones selected live : Nat) : Bool :=
  decide (live ≤ selected ∧ old ≤ selected - live ∧
    tombstones ≤ selected - live - old ∧ threshold ≤ old + tombstones)

theorem compact_trigger_iff (threshold old tombstones selected live : Nat) :
    foregroundCompact threshold old tombstones selected live = true ↔
    live + old + tombstones ≤ selected ∧ threshold ≤ old + tombstones := by
  simp [foregroundCompact]
  omega

/-- The former half-dead-byte condition follows from accounting and
    positive threshold. It cannot distinguish two coherent Tarp snapshots
    that both meet the threshold. -/
theorem coherent_trigger_equivalent (threshold old tombstones selected live : Nat)
    (positive : 0 < threshold) (coherent : live + old + tombstones ≤ selected) :
    foregroundCompact threshold old tombstones selected live = true ↔
      threshold ≤ old + tombstones ∧ live + (old + tombstones) / 2 < selected := by
  rw [compact_trigger_iff]
  omega

theorem compact_trigger_is_not_capacity :
    foregroundCompact 16 15 1 32 15 = true ∧
    compactDebt 16 4 2 10 3 1 > 16 ∧
    foregroundCompact 16 15 1 30 15 = false := by decide

/-! ## Size hysteresis on one logical extent

Record the decision samples for a split and its inverse (an adjacent
merge covering exactly that range). Ages are measured since the previous
transition. The traffic and safety gates can rule out additional events.
-/

/-- Model a single range's volatile age. Only a reconciliation advances
    the clock. Loss of the previous observation or a new Catalog term
    starts a new clock. The Go counter saturates at MaxUint64. -/
def ageAtTick (previous : Option Nat) (sameTerm : Bool) (cap : Nat) : Nat :=
  match previous with
  | some n => if sameTerm then min cap (n + 1) else 0
  | none => 0

theorem cooldown_reached_iff (previous : Option Nat) (sameTerm : Bool) (cap age : Nat)
    (positive : 0 < age) (fits : age ≤ cap) :
    age ≤ ageAtTick previous sameTerm cap ↔
      sameTerm = true ∧ ∃ n, previous = some n ∧ age ≤ n + 1 := by
  cases previous <;> cases sameTerm <;> simp [ageAtTick] <;> omega

def sizeGate (p : SizeHysteresisPolicy) (split : Bool) (bytes age : Nat) : Prop :=
  p.valid = true ∧ p.mode = .execute ∧ p.minTransitionCooldownAge ≤ age ∧
    (if split then p.splitBytesThreshold ≤ bytes else bytes ≤ p.mergeBytesThreshold)

theorem split_size_gate (p : SizeHysteresisPolicy) (obs : ShardAutoTelemetry) :
    mayAutoSplit p obs = true ↔ sizeGate p true obs.estimatedBytes obs.ageSinceLastTransition := by
  simp [mayAutoSplit, sizeGate]

theorem merge_size_gate (p : SizeHysteresisPolicy) (l r : ShardAutoTelemetry) :
    mayAutoMergePair p l r = true ↔
      sizeGate p false (l.estimatedBytes + r.estimatedBytes)
        (min l.ageSinceLastTransition r.ageSinceLastTransition) ∧
      l.trafficRising = false ∧ r.trafficRising = false := by
  simp [mayAutoMergePair, sizeGate]
  grind

def distance (a b : Nat) := (a - b) + (b - a)

theorem reversal_requires_gap (p : SizeHysteresisPolicy) (first : Bool)
    (a b ageA ageB : Nat) (left : sizeGate p first a ageA)
    (right : sizeGate p (!first) b ageB) :
    3 * p.mergeBytesThreshold ≤ p.splitBytesThreshold - p.mergeBytesThreshold ∧
    p.splitBytesThreshold - p.mergeBytesThreshold ≤ distance a b := by
  have valid := left.1
  simp [SizeHysteresisPolicy.valid] at valid
  unfold distance
  cases first <;> simp [sizeGate] at left right <;> omega

/-- A trace of alternating accepted size decisions. Indices describe the
    final decision, its byte estimate, reversal count, cumulative change
    at decision times and elapsed ticks since the first decision. -/
inductive Alternating (p : SizeHysteresisPolicy) : Bool → Nat → Nat → Nat → Nat → Prop
  | start {kind bytes age} (ok : sizeGate p kind bytes age) :
      Alternating p kind bytes 0 0 0
  | reverse {kind a b count variation ticks elapsed}
      (prior : Alternating p kind a count variation ticks)
      (ok : sizeGate p (!kind) b elapsed) :
      Alternating p (!kind) b (count + 1) (variation + distance a b) (ticks + elapsed)

theorem reversal_budget (p : SizeHysteresisPolicy) (kind : Bool)
    (bytes count variation ticks : Nat)
    (history : Alternating p kind bytes count variation ticks) :
    (∃ age, sizeGate p kind bytes age) ∧
    count * (p.splitBytesThreshold - p.mergeBytesThreshold) ≤ variation ∧
    count * p.minTransitionCooldownAge ≤ ticks := by
  induction history with
  | start ok => exact ⟨⟨_, ok⟩, by simp⟩
  | reverse prior ok ih =>
    obtain ⟨⟨_, prev⟩, changes, elapsed⟩ := ih
    have gap := (reversal_requires_gap _ _ _ _ _ _ prev ok).2
    have waited := ok.2.2.1
    refine ⟨⟨_, ok⟩, ?_, ?_⟩ <;> rw [Nat.succ_mul] <;> omega

theorem no_reversal_under_gap (p : SizeHysteresisPolicy) (kind : Bool)
    (bytes count variation ticks : Nat)
    (history : Alternating p kind bytes count variation ticks)
    (small : variation < p.splitBytesThreshold - p.mergeBytesThreshold ∨
      ticks < p.minTransitionCooldownAge) : count = 0 := by
  obtain ⟨_, change, time⟩ := reversal_budget _ _ _ _ _ _ history
  cases count with
  | zero => rfl
  | succ n =>
    rw [Nat.succ_mul] at change time
    omega

/-- Thresholds and cooldown alone cannot exclude arbitrarily many
    reversals. A 4/1 workload can alternate at exactly the required age. -/
theorem cycles_possible (n : Nat) :
    Alternating ⟨.execute, 4, 1, 1⟩ true 4 (n*2) (n*6) (n*2) := by
  induction n with
  | zero => exact .start (age := 1) (by simp [sizeGate, SizeHysteresisPolicy.valid])
  | succ n ih =>
    have merge : sizeGate ⟨.execute, 4, 1, 1⟩ false 1 1 := by
      simp [sizeGate, SizeHysteresisPolicy.valid]
    have split : sizeGate ⟨.execute, 4, 1, 1⟩ true 4 1 := by
      simp [sizeGate, SizeHysteresisPolicy.valid]
    simp only [Nat.succ_mul]
    exact .reverse (.reverse ih merge) split


/-! ## Voters and correlated faults

Each entry is the failure-domain ID of a voter, including any shared
storage risk for the event being analyzed. Multiple voters can share a
domain. Check host and storage loss separately when their partitions
differ. Learners never contribute to quorum.
-/

def survives (placement : List Nat) (lost : Nat) : Prop :=
  placement.length / 2 + 1 ≤ placement.length - placement.count lost

def toleratesOne (placement : List Nat) : Prop := ∀ lost, survives placement lost

theorem domain_bound_iff (placement : List Nat) :
    toleratesOne placement ↔ ∀ d, 2 * placement.count d < placement.length := by
  simp only [toleratesOne, survives, StoreWALBoundaries.majority_available_iff]

private theorem unique_domains_iff (xs : List Nat) :
    xs.Nodup ↔ ∀ d, xs.count d ≤ 1 := by
  induction xs with
  | nil => simp
  | cons a xs ih =>
    rw [List.nodup_cons, ih]
    constructor
    · rintro ⟨fresh, count⟩ d
      by_cases eq : a = d
      · subst d
        simp [List.count_eq_zero.mpr fresh]
      · simpa [List.count_cons, eq] using count d
    · intro count
      have head := count a
      rw [List.count_cons_self] at head
      exact ⟨List.count_eq_zero.mp (by omega),
        fun d => Nat.le_trans List.count_le_count_cons (count d)⟩

theorem three_or_four_voters_iff (p : List Nat)
    (size : p.length = 3 ∨ p.length = 4) :
    toleratesOne p ↔ p.Nodup := by
  rw [domain_bound_iff, unique_domains_iff]
  constructor <;> intro h d <;> have := h d <;> omega

/-- Two retained voters, an outgoing voter and an incoming replacement.
    Adding the learner leaves the initial voter set unchanged. Transfer
    changes only leadership within the four-voter configuration. -/
def safeMove (a b outgoing incoming : Nat) : Prop :=
  toleratesOne [a,b,outgoing] ∧ toleratesOne [a,b,outgoing,incoming] ∧
  toleratesOne [a,b,incoming]

theorem move_survives_one_domain_iff (a b outgoing incoming : Nat) :
    safeMove a b outgoing incoming ↔ [a,b,outgoing,incoming].Nodup := by
  unfold safeMove
  rw [three_or_four_voters_iff _ (Or.inl rfl), three_or_four_voters_iff _ (Or.inr rfl),
      three_or_four_voters_iff _ (Or.inl rfl)]
  simp
  grind

/-- Independent endpoints are insufficient during a replacement on the
    outgoing host. Either endpoint can survive losing it, the middle cannot. -/
theorem endpoints_alone_insufficient :
    toleratesOne [0,1,2] ∧ ¬ survives [0,1,2,2] 2 := by
  rw [three_or_four_voters_iff _ (Or.inl rfl)]
  unfold survives
  decide

/-- A delayed ADD_LEARNER must not turn a promoted voter back into a
    learner. An already enrolled learner needs no new membership proposal. -/
def proposeLearner (currentTarget voter learner : Bool) :=
  !learner && !voter && currentTarget

theorem fresh_learner_proposal_iff (currentTarget voter learner : Bool) :
    proposeLearner currentTarget voter learner = true ↔
    currentTarget = true ∧ voter = false ∧ learner = false := by
  cases currentTarget <;> cases voter <;> cases learner <;> decide

/-- The promotion check uses the leader's replicated Match watermark for
    the ADD_LEARNER step. It is neither zero apply lag nor a tail equality. -/
def readyToPromote (required : Nat) (progress : Option Nat) : Bool :=
  match progress with
  | none => false
  | some replicated => decide (0 < required ∧ required ≤ replicated)

theorem promotion_iff (required : Nat) (progress : Option Nat) :
    readyToPromote required progress = true ↔
      ∃ m, progress = some m ∧ 0 < required ∧ required ≤ m := by
  cases progress <;> simp [readyToPromote]

theorem promotion_does_not_require_tail (i tail : Nat) (positive : 0 < i) (behind : i < tail) :
    moveStep .learner (.promote (readyToPromote i (some i))) = .promoted ∧
    readyToPromote tail (some i) = false := by
  simp [moveStep, readyToPromote, positive]
  omega

end Hitch.CapacityBoundaries
