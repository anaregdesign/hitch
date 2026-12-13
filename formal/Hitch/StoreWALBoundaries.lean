import Hitch.StoreWALMitigation

/-!
Decision boundaries for the shared Store journal (#102, #110).

The guards reuse the journal model. Times below are nonnegative ticks on one
clock. Cost comparisons are conditional on the stated arrivals and service
times, not predictions about a scheduler, an fsync distribution or an SLO.
-/
namespace Hitch.StoreWALBoundaries

open StoreWALMitigation

/-! ## Writer admission and bounded work -/

/-- Count streaming observations up to the sampled number of open groups.
    The production loop also stops counting as soon as the target saturates. -/
def scanTarget (groups streaming : Nat) : Nat :=
  max 1 (min (min groups 24) streaming)

theorem capped_scan_preserves_target (groups streaming : Nat) :
    scanTarget groups streaming = coalesceTarget 24 (min groups streaming) := by
  unfold scanTarget coalesceTarget
  omega

/-- Age in monotonic nanoseconds at the initial drain. An observed
    multi-request drain counts immediately. None denotes a cold writer. -/
def overlap (count : Nat) (age : Option Nat) : Bool :=
  decide (1 < count) || match age with
    | none => false
    | some ns => decide (ns ≤ 25000000)

/-- A single timer miss expires the observation. Work already waiting at
    sync completion is new evidence even after such a timeout. Only the
    initial drain can refresh the age before persistence. -/
def afterSync (age : Option Nat) (initial final elapsed : Nat)
    (timeout queued : Bool) : Option Nat :=
  if queued then some 0
  else if timeout && final = 1 then none
  else if 1 < initial then some elapsed
  else age.map (· + elapsed)

theorem timer_alone_cannot_refresh (age : Option Nat) (final elapsed : Nat)
    (joined : 1 < final) (timeout : Bool) :
    afterSync age 1 final elapsed timeout false = age.map (· + elapsed) := by
  have h : final ≠ 1 := by omega
  simp [afterSync, h]

theorem single_miss_resets (age : Option Nat) (elapsed : Nat) :
    overlap 1 (afterSync age 1 1 elapsed true false) = false ∧
    overlap 1 (afterSync age 1 1 elapsed true true) = true := by
  simp [afterSync, overlap]

/-- After the initial drain, before selecting on the queue, read wake
    and timer. One group count sample is used for the check and the scan. -/
def armTimer (groups streaming count : Nat) (urgent carry : Bool)
    (age : Option Nat) : Bool :=
  !urgent && !carry && overlap count age && decide (0 < groups) &&
    decide (count < scanTarget groups streaming)

theorem timer_iff (groups streaming count : Nat) (urgent carry : Bool)
    (age : Option Nat) (nonempty : 0 < count) :
    armTimer groups streaming count urgent carry age = true ↔
      urgent = false ∧ carry = false ∧
      (1 < count ∨ ∃ ns, age = some ns ∧ ns ≤ 25000000) ∧
      count < groups ∧ count < 24 ∧ count < streaming := by
  cases age <;> cases urgent <;> cases carry <;>
    simp [armTimer, overlap, scanTarget] <;> omega

theorem cold_sequential_bypasses_timer (groups streaming : Nat) :
    armTimer groups streaming 1 false false none = false := by
  simp [armTimer, overlap]

/-- Use the startup fallback for a zero (uninitialized) observation.
    Nonnegative nanoseconds, assuming the Go duration arithmetic fits. -/
def effectiveEMA (raw : Nat) := if raw = 0 then 500000 else raw

def waitWindow (raw : Nat) := adaptiveCoalesceWindow 250000 2500000 (effectiveEMA raw)

theorem timer_limits_iff (raw : Nat) :
    250000 ≤ waitWindow raw ∧ waitWindow raw ≤ 2500000 ∧
    (waitWindow raw = 250000 ↔ 0 < raw ∧ raw ≤ 250000) ∧
    (waitWindow raw = 2500000 ↔ 2500000 ≤ raw) ∧
    (raw = 0 → waitWindow raw = 500000) := by
  unfold waitWindow adaptiveCoalesceWindow effectiveEMA
  split <;> omega

/-- Positive EMA or the startup fallback, in nanoseconds. -/
def streamLimit (ema : Nat) := adaptiveCoalesceWindow 4000000 15000000 (6 * ema)

theorem streaming_iff (now lastAt gap ema : Nat) :
    isStreamingSlot 25000000 (streamLimit ema) now lastAt gap = true ↔
      0 < lastAt ∧ now ≤ lastAt + 25000000 ∧ 0 < gap ∧
      gap ≤ 15000000 ∧ (gap ≤ 4000000 ∨ gap ≤ 6 * ema) := by
  simp [isStreamingSlot]
  unfold streamLimit adaptiveCoalesceWindow
  omega

theorem read_wake_iff (first waiting pending : Nat) :
    readsNeedAppend first waiting pending = true ↔
      0 < first ∨ (0 < waiting ∧ 0 < pending) := by
  simp [readsNeedAppend]

/-- The writer has selected a queued request during a wait. A failed fit
    creates a carry. A fitting urgent write ends the wait by admission alone. -/
def continueWait (count target : Nat) (fits batchable : Bool) : Bool :=
  fits && batchable && decide (count + 1 < target)

theorem admitted_urgent_ends_wait (count target : Nat) :
    continueWait count target true false = false := by
  rfl

/-- Condition on a queued write being selected and the wake token not
    being consumed separately. The wake channel has capacity one. -/
def wakeLeft (readWake duplicate batchable : Bool) :=
  readWake || (duplicate && !batchable)

theorem redundant_wake_iff (readWake batchable : Bool) :
    wakeLeft readWake false batchable = readWake ∧
    (wakeLeft readWake true batchable ≠ wakeLeft readWake false batchable ↔
      readWake = false ∧ batchable = false) := by
  cases readWake <;> cases batchable <;> decide

/-- Sample slots exposed to a callback, excluding fixed local bookkeeping.
    Neither allocator rounding nor Go allocation counts are modeled. -/
theorem observer_slots_saved_iff (tracked : Bool) (count : Nat) (fits : count ≤ 128) :
    (if tracked then count else 0) ≤ (if tracked then 128 else 0) ∧
    ((if tracked then count else 0) < (if tracked then 128 else 0) ↔
      tracked = true ∧ count < 128) := by
  cases tracked <;> simp <;> omega

/-! ## Cost under explicit workload assumptions -/

/-- Two fitting requests at 0 and d, idle writer, one service time s for
    each sync (including a joint one). Latency sums compare means exactly. -/
def separateLatency (s d : Nat) := s + (max s d + s - d)
def jointLatency (s d : Nat) := (d + s) + s

/-- When a joint sync costs j instead of s, the initial request also
    pays that different service time. -/
theorem variable_cost_iff (s j d : Nat) :
    jointLatency j d < separateLatency s d ↔ 2*d + 2*j < 2*s + max s d := by
  unfold jointLatency separateLatency
  omega

/-- Assume the second request actually joins and immediately triggers sync.
    No assumption about which event wins a simultaneous timeout is needed. -/
theorem joint_latency_trichotomy (s d : Nat) (positive : 0 < s) :
    (jointLatency s d < separateLatency s d ↔ 2*d < s) ∧
    (jointLatency s d = separateLatency s d ↔ 2*d = s) ∧
    (jointLatency s d > separateLatency s d ↔ 2*d > s) := by
  unfold separateLatency jointLatency
  omega

theorem last_completion_improves_iff (s d : Nat) :
    d + s < max s d + s ↔ d < s := by omega

/-- A faster last completion can still make mean latency worse. -/
theorem faster_finish_worse_mean :
    3 + 4 < max 4 3 + 4 ∧ jointLatency 4 3 > separateLatency 4 3 := by decide

theorem solo_wait_penalty (s window : Nat) :
    window + s > s ↔ 0 < window := by omega

/-- Ideal timer and target two. If timeout wins and the next request
    arrives at or after expiry, the first starts late and the second cannot
    benefit. At d = window either this or the joint outcome is possible. -/
theorem timeout_cost (s d window : Nat) (positive : 0 < window) (later : window ≤ d) :
    separateLatency s d < window + s + (max (window + s) d + s - d) ∧
    (max s d + s < max (window + s) d + s ↔ d < window + s) ∧
    (window + s - d ≤ s) := by
  unfold separateLatency
  omega

/-- Independent trials from idle. A hit admits two requests at gap d ≤ s.
    A miss has just one request and times out. Both policies serve 2h+m
    requests. A positive pair saving may fail to pay for the misses. -/
theorem mixed_mean_improves_iff (s d window hits misses : Nat) (overlap : d ≤ s) :
    hits * jointLatency s d + misses * (window + s) <
      hits * separateLatency s d + misses * s ↔
    hits * (2*d) + misses * window < hits * s := by
  have balance : jointLatency s d + s = separateLatency s d + 2*d := by
    unfold jointLatency separateLatency
    omega
  have scaled := congrArg (hits * ·) balance
  rw [Nat.mul_add, Nat.mul_add] at scaled
  rw [Nat.mul_add misses]
  omega

/-- For a normal committed batch with equal service and common ready time
    (including prior apply work and any same-Ready append enqueue),
    bypassing a local append barrier helps exactly when it was critical. -/
def applyFinish (direct : Bool) (ready barrier service : Nat) : Nat :=
  (if direct then ready else max ready barrier) + service

theorem bypass_faster_iff (sharedRecoverable : Bool)
    (pending last durable ready barrier service : Nat) :
    applyFinish (canDirectApply sharedRecoverable pending last durable) ready barrier service <
      applyFinish false ready barrier service ↔
    sharedRecoverable = true ∧ pending = 0 ∧ last ≤ durable ∧ ready < barrier := by
  simp [applyFinish, canDirectApply]
  split
  · rename_i h
    simp [h.1, h.2.1, h.2.2]
    omega
  · rename_i h
    exact iff_of_false (Nat.lt_irrefl _) (fun k => h ⟨k.1, k.2.1, k.2.2.1⟩)

/-- Time at which two out of three acknowledgements have arrived. Assumes
    a fixed configuration, sorted other arrivals a ≤ b and a common origin. -/
def quorumAt (a b x : Nat) := min b (max a x)

theorem quorum_reached_iff (a b x t : Nat) (sorted : a ≤ b) :
    quorumAt a b x ≤ t ↔ (a ≤ t ∧ b ≤ t) ∨ (a ≤ t ∧ x ≤ t) ∨ (b ≤ t ∧ x ≤ t) := by
  unfold quorumAt
  omega

theorem voter_delay_matters_iff (a b x y : Nat) :
    quorumAt a b x < quorumAt a b y ↔ a < b ∧ x < y ∧ x < b ∧ a < y := by
  unfold quorumAt
  omega

/-- Additional dependencies such as a local durability floor or prior apply
    can hide even a decisive acknowledgement delay. -/
theorem critical_delay_iff (a b x y floor : Nat) :
    max floor (quorumAt a b x) < max floor (quorumAt a b y) ↔
      a < b ∧ x < y ∧ x < b ∧ a < y ∧ floor < min b y := by
  unfold quorumAt
  omega

/-- With one fixed membership and f unavailable voters, the survivors
    can form a strict majority precisely below the half-failure boundary. -/
theorem majority_available_iff (voters failed : Nat) :
    voters / 2 + 1 ≤ voters - failed ↔ 2 * failed < voters := by omega

/-- Partition the electorate into exclusive, common and absent voters.
    Two sets with a strict majority cannot be disjoint. -/
theorem majorities_intersect (left right common absent : Nat)
    (first : (left + right + common + absent) / 2 + 1 ≤ left + common)
    (second : (left + right + common + absent) / 2 + 1 ≤ right + common) :
    0 < common := by omega

/-- Queue delay at the next arrival on a FIFO writer. -/
def nextDelay (backlog service gap : Nat) := backlog + service - gap

theorem backlog_grows_iff (backlog service gap : Nat) :
    backlog < nextDelay backlog service gap ↔ gap < service := by
  unfold nextDelay
  omega

/-- Isolating an independent queue can cost extra service on a shared device. -/
theorem isolation_pays_iff (backlog service gap extra : Nat) :
    extra + service < nextDelay backlog service gap + service ↔
      gap + extra < backlog + service := by
  unfold nextDelay
  omega


/-- Aggregate before dividing. For a window let R count logical requests,
    D skipped syncs (deferral), M saved syncs (merging) and E extra barriers.
    S + M + D = R + E is an accounting hypothesis, not an assertion that every
    request costs one sync. Cross products use unbounded integers. -/
structure Window where
  proposals : Nat
  syncs : Nat
  requests : Nat
  deferred : Nat
  merged : Nat
  extra : Nat
  positive : 0 < proposals
  balance : syncs + (merged + deferred) = requests + extra

def rateLower (a b : Window) : Prop := b.syncs * a.proposals < a.syncs * b.proposals

theorem rate_lower_iff (a b : Window) :
    rateLower a b ↔
      (b.requests + b.extra) * a.proposals + (a.merged + a.deferred) * b.proposals <
      (a.requests + a.extra) * b.proposals + (b.merged + b.deferred) * a.proposals := by
  rw [← a.balance, ← b.balance, Nat.add_mul b.syncs, Nat.add_mul a.syncs]
  unfold rateLower
  omega

theorem matched_load_iff (a b : Window)
    (matched : a.proposals = b.proposals) (same : a.requests = b.requests) :
    rateLower a b ↔
      a.merged + a.deferred + b.extra < b.merged + b.deferred + a.extra := by
  have ha := a.balance
  have hb := b.balance
  unfold rateLower
  rw [matched, Nat.mul_lt_mul_right b.positive]
  omega

/-! ## Persistence and recovery -/

/-- A validated merged append, including the last nonempty HardState.
    Check bounds separately for each component append before merging. -/
theorem deferral_iff (rt : JournalRuntime) (b : AppendBatch) (h : HardState)
    (present : b.hard = some h) :
    canDeferCommitOnly rt b = true ↔
      rt.shared = true ∧ rt.hasRecoverApplied = true ∧
      b.hasEntries = false ∧ b.hasSnapshot = false ∧ b.hasConfChange = false ∧
      b.hasResponses = false ∧ rt.disk.hard.term = h.term ∧ rt.disk.hard.vote = h.vote ∧
      rt.pendingCommit ≤ h.commit ∧ h.commit ≤ rt.disk.lastIndex := by
  simp [canDeferCommitOnly, requiresSync, mustSyncHardState, present, and_assoc]

/-- Eligibility concerns scheduling only. Equality at the last durable
    index is allowed even when bypass gives no timing advantage. -/
theorem direct_dispatch_iff (recoverableShared : Bool) (pending last durable : Nat) :
    canDirectApply recoverableShared pending last durable = true ↔
      recoverableShared = true ∧ pending = 0 ∧ last ≤ durable := by
  simp [canDirectApply]

/-- For a response-only append (no entries or new HardState), distinguish
    a persistence barrier from an extra physical write. -/
def responseWrite (diskCommit pending : Nat) : Bool :=
  max diskCommit pending != diskCommit

theorem response_write_iff (diskCommit pending : Nat) :
    responseWrite diskCommit pending = true ↔ diskCommit < pending := by
  simp [responseWrite]
  omega

/-- Admission for the first index of a nonempty contiguous append against
    the simulated prefix so far, before validating any accompanying HardState. -/
theorem suffix_admitted_iff (rt : JournalRuntime) (first last : Nat) :
    validSuffix rt first last ∧ first ≤ rt.disk.lastIndex + 1 ↔
      rt.disk.hard.commit < first ∧ rt.pendingCommit < first ∧
      first ≤ last ∧ first ≤ rt.disk.lastIndex + 1 := by
  unfold validSuffix
  omega

/-- Numeric checks of foldMetadata, before encoding and I/O. An exact
    Applied update cannot regress. A sampled update may lag. -/
def foldOK (a target snap durable pending explicit tail : Nat) (exactUpdate : Bool) : Bool :=
  decide (target ≤ tail) && decide (a ≤ tail) &&
    !(exactUpdate && decide (target < a)) &&
    decide (max explicit (max pending (max durable (max snap (max a target)))) ≤ tail)

theorem metadata_accepted_iff (a target snap durable pending explicit tail : Nat)
    (exactUpdate : Bool) :
    foldOK a target snap durable pending explicit tail exactUpdate = true ↔
      (exactUpdate = true → a ≤ target) ∧ a ≤ tail ∧ target ≤ tail ∧
      snap ≤ tail ∧ durable ≤ tail ∧ pending ≤ tail ∧ explicit ≤ tail := by
  cases exactUpdate <;> simp [foldOK] <;> omega

/-- On accepted writes the abstract fold's upper clamps never truncate
    Applied or Commit. Use zero for an absent explicit commit. -/
theorem accepted_fold_preserves_floors (rt : JournalRuntime)
    (target snap tail term vote : Nat) (explicit : Option Nat) (exactUpdate : Bool)
    (ok : foldOK rt.disk.applied target snap rt.disk.hard.commit rt.pendingCommit
      (explicit.getD 0) tail exactUpdate = true) :
    let out := foldJournalWrite rt snap tail term vote explicit target
    out.disk.applied = max rt.disk.applied target ∧
    out.disk.hard.commit = max (explicit.getD 0)
      (max rt.pendingCommit (max rt.disk.hard.commit (max snap out.disk.applied))) ∧
    DiskWellFormed out.disk := by
  rw [metadata_accepted_iff] at ok
  cases explicit <;> simp only [foldJournalWrite, DiskWellFormed, Option.getD] at * <;> omega

/-- Marker verification with RecoverApplied present. The shared projection
    checks tail and installation order. Dedicated journals additionally need
    a durable decision covering the application marker. -/
def checkMarker (d : JournalDiskState) (shared : Bool) (r : Nat) : Option JournalDiskState :=
  if !shared && decide (d.hard.commit < r) then none else reopenReconcile d r

theorem marker_accepted_iff (d : JournalDiskState) (shared : Bool) (r : Nat) :
    (checkMarker d shared r).isSome = true ↔
      r ≤ d.lastIndex ∧ (shared = true ∨ r ≤ d.hard.commit) ∧
      (if d.applied < d.snapshotIndex then r ≤ d.snapshotIndex else d.applied ≤ r) := by
  cases shared <;> simp [checkMarker, reopenReconcile, apply_ite Option.isSome] <;>
    (repeat' split) <;> (try simp) <;> omega

/-- The install completes at S before any suffix can be applied. The
    installation itself persists membership and Applied = S. -/
theorem interrupted_install_has_no_replay_gap (d : JournalDiskState)
    (shared : Bool) (r : Nat) (conf : Option Nat)
    (ok : (checkMarker d shared r).isSome = true) (pending : d.applied < d.snapshotIndex) :
    replayCursor d.snapshotIndex r conf = d.snapshotIndex := by
  rw [marker_accepted_iff, ite_eq_left pending] at ok
  cases conf <;> simp only [replayCursor] <;> omega

theorem replay_stops_at_first_missing_membership (a r i : Nat) (afterA : a < i)
    (covered : i ≤ r) : replayCursor a r (some i) + 1 = i := by
  simp only [replayCursor]
  omega

/-- flushApplied compares against the actual persisted state. -/
def needsFlush (a durable observed pending : Nat) : Bool :=
  let effective := max pending durable
  !(decide (min observed effective ≤ a) && decide (effective ≤ durable))

theorem flush_iff (a durable observed pending : Nat) :
    needsFlush a durable observed pending = true ↔
      durable < pending ∨ (a < observed ∧ a < durable) := by
  simp [needsFlush]
  omega

/-- No new append, normal recovered prefix, no pending snapshot. The old
    comparison against the replay cursor masks a dirty Applied precisely
    when the pending decision is already durable. -/
theorem cursor_alias_hides_progress_iff (a durable r : Nat) :
    (needsFlush a durable (replayCursor a r none) (max durable r) = true ∧
     needsFlush (replayCursor a r none) durable (replayCursor a r none)
       (max durable r) = false) ↔ a < r ∧ r ≤ durable := by
  rw [flush_iff, ← Bool.not_eq_true, flush_iff]
  simp only [replayCursor]
  omega

/-- Clean close after installation with no intervening append or membership
    replay, assuming successful I/O. This checks only index equality. InspectCut
    additionally checks a nonzero index, term, membership and snapshot data. -/
def closedIndices (a durable r : Nat) (conf : Option Nat) : Nat × Nat :=
  let observed := replayCursor a r conf
  let pending := max durable r
  if needsFlush a durable observed pending then
    (max a (min observed pending), pending)
  else (a, durable)

theorem clean_cut_iff (a durable r tail : Nat) (conf : Option Nat)
    (ordered : a ≤ durable) (logged : durable ≤ tail)
    (validGap : ∀ i, conf = some i → a < i ∧ i ≤ r) :
    closedIndices a durable r conf = (tail, tail) ↔ max a r = tail ∧ conf = none := by
  have pair : closedIndices a durable r conf =
      (replayCursor a r conf, max durable r) := by
    unfold closedIndices
    by_cases h : needsFlush a durable (replayCursor a r conf) (max durable r) = true
    · simp [h]
      cases conf <;> simp only [replayCursor] <;> omega
    · simp [h]
      rw [flush_iff] at h
      cases conf <;> simp only [replayCursor] at * <;> omega
  rw [pair]
  cases conf with
  | none => simp [replayCursor]; omega
  | some i =>
    have hi := validGap i rfl
    simp [replayCursor]
    omega

/-- An incoming snapshot advances beyond prior committed effects. A crash
    before publication leaves the old application marker. A crash after
    publication can leave the new marker but old journal membership. -/
theorem install_crash_windows (d : JournalDiskState) (shared published : Bool)
    (before : Nat) (wf : DiskWellFormed d) (pending : d.applied < d.snapshotIndex)
    (old : before < d.snapshotIndex) :
    let r := if published then d.snapshotIndex else before
    (checkMarker d shared r).isSome = true ∧
    closedIndices d.snapshotIndex d.hard.commit r none = (d.snapshotIndex, d.hard.commit) := by
  have hs := wf.1
  have ht := wf.2.2
  have h : ∀ r, r ≤ d.snapshotIndex → needsFlush d.snapshotIndex d.hard.commit
      (replayCursor d.snapshotIndex r none) (max d.hard.commit r) = false := by
    intro r hr
    rw [← Bool.not_eq_true, flush_iff]
    simp only [replayCursor]
    omega
  let r := if published then d.snapshotIndex else before
  have bound : r ≤ d.snapshotIndex := by unfold r; split <;> omega
  constructor
  · rw [marker_accepted_iff, ite_eq_left pending]
    exact ⟨Nat.le_trans (Nat.le_trans bound hs) ht, Or.inr (Nat.le_trans bound hs), bound⟩
  · change closedIndices d.snapshotIndex d.hard.commit r none = _
    simp [closedIndices, h r bound]

/-- Read at most one byte beyond the canonical manifest. Even a valid
    prefix followed by arbitrary garbage must be rejected. -/
theorem bounded_manifest_iff (body expected : List UInt8) :
    body.take (expected.length + 1) = expected ↔ body = expected := by
  constructor
  · intro h
    have size := congrArg List.length h
    rw [List.length_take] at size
    rw [List.take_of_length_le (by omega)] at h
    exact h
  · rintro rfl
    exact List.take_of_length_le (by omega)

end Hitch.StoreWALBoundaries
