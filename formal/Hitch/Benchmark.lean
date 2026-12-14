import Hitch.Documentation.Evidence
import Hitch.KV

/-! Issue #122. An independent workload is a new shape, even when there are
many possible seeds for an old shape. Evidence concerns the fixed-rate tail
check only. Other release gates and actual speed require runtime evidence. -/
namespace Hitch.Benchmark

open Documentation.Evidence

/-- Canonical workload arguments with the display name and seed removed.
We abstract encoding and digest comparison by equality of strings. -/
abbrev Shape := String

structure History where
  exposed : List Shape
  seeds : List Nat
  deriving DecidableEq

/-- A sampler supplies the ordered proposals. Screening removes shapes
used during development, regression or any previous holdout. -/
def select (history : History) (proposals : List Shape) (count : Nat) :=
  ((proposals.filter fun s => decide (s ∉ history.exposed)).eraseDups).take count

theorem selectionFresh {h : History} {xs : List Shape} {n : Nat} {s : Shape}
    (chosen : s ∈ select h xs n) : s ∈ xs ∧ s ∉ h.exposed := by
  have p := List.mem_eraseDups.mp (List.mem_of_mem_take chosen)
  simpa using p

/-- Refuse a short draw, a repeated batch seed, or a vacuous holdout. -/
def reserve (h : History) (xs : List Shape) (n seed : Nat) : Option History :=
  let picked := select h xs n
  if n > 0 ∧ xs.length = n ∧ picked.length = n ∧ seed ∉ h.seeds then
    some ⟨picked ++ h.exposed, seed :: h.seeds⟩
  else none

theorem exposureRetires {h next : History} {xs : List Shape} {n seed : Nat}
    (saved : reserve h xs n seed = some next) (ys : List Shape) (m : Nat) :
    reserve next ys m seed = none ∧
    (∀ s ∈ select next ys m, s ∉ select h xs n ∧ s ∉ h.exposed) := by
  unfold reserve at saved
  dsimp only at saved
  split at saved
  · cases saved
    constructor
    · simp [reserve]
    · intro s member
      simpa using (selectionFresh member).2
  · contradiction

theorem noRepackaging :
    reserve ⟨["two puts"], [7]⟩ ["two puts"] 1 8 = none ∧
    reserve ⟨[], []⟩ ["two puts", "two puts"] 2 8 = none ∧
    reserve ⟨["two puts"], [7]⟩ ["checked"] 1 8 =
      some ⟨["checked", "two puts"], [8, 7]⟩ := by decide

/-- One required pair of axis/value coordinates in the feasible domain. -/
abbrev Contrast := (Nat × String) × (Nat × String)

def remaining (needed : List Contrast) : List (List Contrast) → List Contrast
  | [] => needed
  | row :: more => remaining (needed.filter fun pair => decide (pair ∉ row)) more

/-- Greedy tie breaking does not change the stopping criterion. -/
theorem pairCoverage (needed : List Contrast) (rows : List (List Contrast)) (p : Contrast) :
    p ∈ remaining needed rows ↔ p ∈ needed ∧ ∀ row ∈ rows, p ∉ row := by
  induction rows generalizing needed with
  | nil => simp [remaining]
  | cons row more ih => simp [remaining, ih, and_assoc]

theorem completeCoverage {needed : List Contrast} {rows : List (List Contrast)}
    (done : remaining needed rows = []) {p : Contrast} (required : p ∈ needed) :
    ∃ row ∈ rows, p ∈ row := by
  have missing := pairCoverage needed rows p
  simp [done, required] at missing
  exact missing

/-- The Go driver retains the CRUD prefixes for two groups. For four
and eight groups it chooses the midpoint of each equal-width range. -/
def band (groups shard : Nat) : Nat :=
  if groups = 2 then (if shard % 2 = 0 then 0x24 else 0xa4)
  else (2 * shard + 1) * 128 / groups

/-- The Python fixture splits at multiples of 256/groups. All keys with
this first byte remain in the intended interval, including scan bounds. -/
theorem bandInRange {groups shard : Nat} (supported : groups = 2 ∨ groups = 4 ∨ groups = 8)
    (inside : shard < groups) :
    shard * (256 / groups) < band groups shard ∧
    band groups shard + 1 < (shard + 1) * (256 / groups) ∧ band groups shard + 1 < 256 := by
  rcases supported with rfl | rfl | rfl
  · simp [band]
    split <;> omega
  · simp [band]
    omega
  · simp [band]
    omega

/-- Logical (shard, record) before byte encoding in the data groups.
The same construction is used for every starting target, including the
common hot key. There is no worker-specific partition. -/
def target (groups shard index fanout records i : Nat) : Nat × Nat :=
  ((shard + i % fanout) % groups, (index + i / fanout) % records)

private theorem rotate {origin a b n : Nat} (start : origin < n)
    (x : a < n) (y : b < n) (same : (origin + a) % n = (origin + b) % n) :
    a = b := by
  have shifted := congrArg (fun k => (n - origin + k) % n) same
  rwa [Nat.add_mod_mod, Nat.add_mod_mod, ← Nat.add_assoc, ← Nat.add_assoc,
    Nat.sub_add_cancel (Nat.le_of_lt start), Nat.add_mod_left, Nat.add_mod_left,
    Nat.mod_eq_of_lt x, Nat.mod_eq_of_lt y] at shifted

theorem distinctKeys {groups shard index fanout records keys i j : Nat}
    (origin : shard < groups) (start : index < records)
    (pos : 0 < fanout) (bound : fanout ≤ groups) (fits : keys ≤ records)
    (x : i < keys) (y : j < keys)
    (same : target groups shard index fanout records i = target groups shard index fanout records j) :
    i = j := by
  have lanes := rotate origin (Nat.lt_of_lt_of_le (Nat.mod_lt i pos) bound)
    (Nat.lt_of_lt_of_le (Nat.mod_lt j pos) bound) (congrArg Prod.fst same)
  have rows := rotate start (show i / fanout < records by
      exact Nat.lt_of_le_of_lt (Nat.div_le_self ..) (Nat.lt_of_lt_of_le x fits))
    (show j / fanout < records by
      exact Nat.lt_of_le_of_lt (Nat.div_le_self ..) (Nat.lt_of_lt_of_le y fits))
    (congrArg Prod.snd same)
  calc
    i = i % fanout + fanout * (i / fanout) := (Nat.mod_add_div ..).symm
    _ = j := by rw [lanes, rows, Nat.mod_add_div]

/-- Two target shards coincide exactly when their lane offsets coincide.
In particular the first fanout positions all reach distinct groups. -/
theorem sameParticipant {groups shard fanout : Nat} (index records i j : Nat)
    (origin : shard < groups) (pos : 0 < fanout) (bound : fanout ≤ groups) :
    (target groups shard index fanout records i).1 =
      (target groups shard index fanout records j).1 ↔ i % fanout = j % fanout := by
  constructor
  · exact rotate origin (Nat.lt_of_lt_of_le (Nat.mod_lt i pos) bound)
      (Nat.lt_of_lt_of_le (Nat.mod_lt j pos) bound)
  · intro eq
    simp only [target, eq]

/-- The image of mutation indices is exactly the requested lane set. -/
theorem participantSet {fanout keys : Nat} (groups shard index records g : Nat)
    (pos : 0 < fanout) (enough : fanout ≤ keys) :
    (∃ i < keys, (target groups shard index fanout records i).1 = g) ↔
      ∃ d < fanout, (shard + d) % groups = g := by
  constructor
  · rintro ⟨i, _, hit⟩
    exact ⟨i % fanout, Nat.mod_lt i pos, hit⟩
  · rintro ⟨d, lt, hit⟩
    exact ⟨d, Nat.lt_of_lt_of_le lt enough, by simpa [target, Nat.mod_eq_of_lt lt]⟩

theorem twoParticipants {groups shard : Nat} (index records : Nat)
    (origin : shard < groups) (bound : 2 ≤ groups) :
    (target groups shard index 2 records 0).1 ≠ (target groups shard index 2 records 1).1 :=
  fun eq => absurd ((sameParticipant index records 0 1 origin (by decide) bound).mp eq) (by decide)

theorem oneParticipant (groups shard index records i : Nat) :
    (target groups shard index 1 records i).1 = shard % groups := by
  have h : i % 1 = 0 := by omega
  simp [target, h]

/-- Both arms must carry the original campaign identity including matrix,
fixture, scheduled interval, concrete seed and repetition. -/
structure Slot where
  matrix : String
  shape : Shape
  seed : Nat
  repetition : Nat
  duration : Nat
  fixture : Qualification.Fixture
  scheduled : Nat
  deriving DecidableEq

/-- Skipped offers never reached a worker. Unexpected outcomes include
unknowns. Expected rejections are distinct from successful writes. Internal
RPC retries are counted separately outside these terminal totals. -/
structure Counts where
  scheduled : Nat
  skippedBusy : Nat
  skippedLate : Nat
  attempted : Nat
  successes : Nat
  expectedRejections : Nat
  unexpected : Nat

def Counts.valid (c : Counts) : Bool :=
  c.scheduled == c.attempted + c.skippedBusy + c.skippedLate &&
    c.attempted == c.successes + c.expectedRejections + c.unexpected

theorem conservation {c : Counts} (valid : c.valid = true) :
    c.scheduled = c.successes + c.expectedRejections + c.unexpected +
      c.skippedBusy + c.skippedLate := by
  simp [Counts.valid] at valid
  omega

structure Sample where
  slot : Slot
  observation : WindowObservation
  counts : Counts
  p99 : Nat

/-- Zero-success profiles (e.g., an always-failing guard) need separate
outcome checks. They cannot yield an ACK latency comparison. -/
def Sample.valid (s : Sample) : Bool :=
  s.slot.duration > 0 && s.slot.fixture.offeredRate > 0 &&
    s.observation.fixture == s.slot.fixture && s.counts.scheduled == s.slot.scheduled &&
    s.counts.valid && s.counts.unexpected == 0 && s.counts.successes > 0 && s.p99 > 0

inductive Finding
  | unmatched | investigate | skipped | clear
  deriving DecidableEq

/-- Quantiles use a common integer unit. Exactly 5% is inside the margin. -/
def assess (b c : Sample) : Finding :=
  if !(b.valid && c.valid && b.slot == c.slot &&
       matchedRevisionComparison b.observation c.observation &&
       b.counts.attempted == c.counts.attempted) then .unmatched
  else if 100 * c.p99 > 105 * b.p99 then .investigate
  else if b.counts.attempted < b.slot.scheduled then .skipped
  else .clear

theorem matched {b c : Sample} (h : assess b c ≠ .unmatched) :
    b.valid = true ∧ c.valid = true ∧ b.slot = c.slot ∧
    matchedRevisionComparison b.observation c.observation = true ∧
    b.counts.attempted = c.counts.attempted := by
  unfold assess at h
  split at h
  · contradiction
  · rename_i guard
    simpa [and_assoc] using guard

theorem tailReview {b c : Sample} (h : assess b c ≠ .unmatched) :
    assess b c = .investigate ↔ 100 * c.p99 > 105 * b.p99 := by
  unfold assess at *
  split
  · simp_all
  · split
    · simp_all
    · split <;> simp_all

theorem cleanHasNoLoss {b c : Sample} (h : assess b c = .clear) :
    b.counts.skippedBusy + b.counts.skippedLate = 0 ∧
    c.counts.skippedBusy + c.counts.skippedLate = 0 ∧
    100 * c.p99 ≤ 105 * b.p99 := by
  obtain ⟨vb, vc, slot, _, attempts⟩ := matched (b := b) (c := c) (by simp [h])
  simp only [Sample.valid, Counts.valid, Bool.and_eq_true, beq_iff_eq] at vb vc
  unfold assess at h
  split at h
  · contradiction
  split at h
  · contradiction
  split at h
  · contradiction
  have := congrArg Slot.scheduled slot
  omega

/-- Each complete arm must enumerate the entire predeclared plan exactly
once in canonical order. Zipping alone can silently discard failed runs. -/
def clearPlan (plan : List Slot) (base candidate : List Sample) : Bool :=
  !plan.isEmpty && decide plan.Nodup &&
    base.map Sample.slot == plan && candidate.map Sample.slot == plan &&
    (base.zip candidate).all fun pair => assess pair.1 pair.2 == .clear

theorem pairedEvidence {plan : List Slot} {base candidate : List Sample}
    (ok : clearPlan plan base candidate = true) {slot : Slot} (required : slot ∈ plan) :
    ∃ b ∈ base, ∃ c ∈ candidate, b.slot = slot ∧ c.slot = slot ∧ assess b c = .clear := by
  simp [clearPlan, List.all_eq_true, and_assoc] at ok
  obtain ⟨_, _, left, right, checked⟩ := ok
  have len : base.length = candidate.length := by
    simpa using congrArg List.length (left.trans right.symm)
  have fst := List.map_fst_zip (l₁ := base) (l₂ := candidate) (by omega)
  have snd := List.map_snd_zip (l₁ := base) (l₂ := candidate) (by omega)
  rw [← left, ← fst] at required
  obtain ⟨b, inLeft, eq⟩ := List.mem_map.mp required
  obtain ⟨⟨x, c⟩, member, rfl⟩ := List.mem_map.mp inLeft
  have clear := checked x c member
  change assess x c = .clear at clear
  have same := (matched (b := x) (c := c) (by simp [clear])).2.2.1
  refine ⟨x, ?_, c, ?_, eq, same.symm.trans eq, clear⟩
  · rw [← fst]
    exact List.mem_map.mpr ⟨(x, c), member, rfl⟩
  · rw [← snd]
    exact List.mem_map.mpr ⟨(x, c), member, rfl⟩

theorem missingArm (plan : List Slot) (samples : List Sample) :
    clearPlan plan [] samples = false ∧ clearPlan plan samples [] = false := by
  cases plan <;> simp [clearPlan]

/-- A concrete, healthy pair is accepted at exactly the 5% boundary.
The numbers illustrate the comparison rule, not a measured deployment. -/
private def probe (tail : Nat) : Sample :=
  let fixture : Qualification.Fixture := ⟨.writeHeavy, [1, 2], 3, 0, "uniform", 100, "paced"⟩
  let layout : LeaderPlacement := ⟨3, [(1, 1), (2, 2)]⟩
  ⟨⟨"matrix", "checked", 17, 1, 1, fixture, 100⟩,
    ⟨fixture, "fresh", "vm", some layout, some layout, 0, true⟩,
    ⟨100, 0, 0, 100, 100, 0, 0⟩, tail⟩

theorem boundary :
    clearPlan [(probe 100).slot] [probe 100] [probe 105] = true ∧
    assess (probe 100) (probe 106) = .investigate := by decide

theorem fasterSurvivors :
    let fast := {probe 50 with counts := ⟨100, 1, 0, 99, 99, 0, 0⟩}
    let slow := {probe 100 with counts := ⟨100, 0, 1, 99, 99, 0, 0⟩}
    assess (probe 100) fast = .unmatched ∧ assess slow fast = .skipped := by decide

theorem shorterArm :
    let b := probe 100
    let c := probe 99
    let later := {b with slot := {b.slot with repetition := 2}}
    ([b, later].zip [c]).all (fun p => assess p.1 p.2 == .clear) = true ∧
    clearPlan [b.slot, later.slot] [b, later] [c] = false := by decide

/-! A proposed control for conditional 1PC. The hint may be arbitrarily
stale. Its only effect is whether the caller requests the existing
quorum-confirmed precheck. None delegates to the ordinary protocol.
The hint has no authority over the cut, authenticated request or result. -/
open Hitch.KV

def hintedPrecheck (eligible hint : Bool) (s : OnePhaseState)
    (owner : PhysicalKey → Nat) (shard : Nat) (attempt : Attempt) (request : Request)
    (confirmed applied floor : Nat) :=
  if eligible && hint then
    leaderPrecheck s owner shard attempt request true confirmed applied floor
  else none

theorem hintAuthority {eligible hint : Bool} {s after : OnePhaseState}
    {owner : PhysicalKey → Nat} {shard : Nat} {attempt : Attempt} {request : Request}
    {confirmed applied floor : Nat} {reply : ApplyResult}
    (early : hintedPrecheck eligible hint s owner shard attempt request confirmed applied floor =
      some (reply, after)) :
    eligible = true ∧ hint = true ∧ confirmed ≤ applied ∧ after = s ∧
      (reply = .applied none ∨ ∃ index check, reply = .failed index ∧
        request.checks[index]? = some check ∧ checksKey request s.records check = false) := by
  unfold hintedPrecheck at early
  split at early
  · rename_i selected
    obtain ⟨he, hh⟩ := Bool.and_eq_true _ _ |>.mp selected
    refine ⟨he, hh, ?_, leader_precheck_never_changes_state s after owner shard attempt
      request true confirmed applied floor reply early⟩
    by_cases behind : applied < confirmed
    · simp [leaderPrecheck, behind] at early
    · exact Nat.le_of_not_gt behind
  · contradiction

/-- On the same eligible trace, add service costs in a common unit.
An unselected opportunity still pays for the ordinary proposal. -/
structure PrecheckTrace where
  hits : Nat       -- selected and short-circuited
  misses : Nat     -- bypassed but could have short-circuited
  extra : Nat      -- selected but still proposed
  ordinary : Nat   -- bypassed and required a proposal

theorem precheckBreakEven (t : PrecheckTrace) (hint barrier proposal : Nat) :
    let lookup := (t.hits + t.misses + t.extra + t.ordinary) * hint
    let chosen := (t.hits + t.extra) * barrier
    let skipped := (t.misses + t.ordinary) * barrier
    let necessary := (t.extra + t.ordinary) * proposal
    let adaptive := lookup + chosen + t.misses * proposal + necessary
    let never := (t.hits + t.misses) * proposal + necessary
    let always := chosen + skipped + necessary
    (adaptive < never ∧ adaptive < always) ↔
      (lookup + chosen < t.hits * proposal ∧ lookup + t.misses * proposal < skipped) := by
  dsimp
  rw [Nat.add_mul t.hits t.misses proposal]
  omega

end Hitch.Benchmark
